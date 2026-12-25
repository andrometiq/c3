package adaptercore

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
)

// The tools here take the broker connection from their caller: an adapter may
// have to settle the session's identity first, and must then use the connection
// that settled it. A nil connection is one that is not usable yet.

// ToolError is ErrorResult with the session's ErrorPrefix.
func (s *Session) ToolError(msg string) *mcp.CallToolResult {
	return ErrorResult(s.ErrorPrefix + msg)
}

// CallTool runs one of the broker's tools and waits for its result.
func (s *Session) CallTool(ctx context.Context, conn *ipc.Conn, name string, args map[string]any) *mcp.CallToolResult {
	if conn == nil {
		return s.ToolError("broker reconnecting — retry " + name + " in a moment")
	}
	id := strconv.FormatUint(s.NextID.Add(1), 10)
	ch := s.expect(id)
	defer s.AbandonPending(id, ch)
	if err := conn.WriteJSON(ipc.ToolCallReq{Op: ipc.OpToolCall, ID: id, Name: name, Args: args}); err != nil {
		return s.ToolError("broker write: " + err.Error())
	}
	select {
	case <-ctx.Done():
		return s.noAnswer("canceled")
	case <-time.After(callTimeout):
		return s.noAnswer(name + " timeout")
	case res := <-ch:
		if res.Error != nil && (res.ID == "" || res.Error.Code == ipc.CodeNoAnswer) { // without an id it isn't the broker's: WakePendingWithErr
			return s.noAnswer(res.Error.Message)
		}
		if res.Error != nil {
			return s.ToolError(res.Error.Message)
		}
		return resultFromMap(res.Result)
	}
}

// Retranscribe has the broker transcribe a voice note again, and returns the new words. They go to the caller only.
func (s *Session) Retranscribe(ctx context.Context, conn *ipc.Conn, fileID string) *mcp.CallToolResult {
	if fileID == "" {
		return s.ToolError("retranscribe: file_id is required")
	}
	if conn == nil {
		return s.ToolError("broker reconnecting — retry retranscribe in a moment")
	}
	id, ch := strconv.FormatUint(s.NextID.Add(1), 10), make(chan ipc.RetranscribeResp, 1)
	s.RetranscribeMu.Lock()
	s.Retranscribes[id] = ch
	s.RetranscribeMu.Unlock()
	defer func() { s.RetranscribeMu.Lock(); delete(s.Retranscribes, id); s.RetranscribeMu.Unlock() }()
	if err := conn.WriteJSON(ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: id, FileID: fileID}); err != nil {
		return s.ToolError("broker write: " + err.Error())
	}
	select {
	case <-ctx.Done():
		return s.noAnswer("canceled")
	case <-time.After(callTimeout):
		return s.noAnswer("retranscribe timeout")
	case resp := <-ch:
		if resp.Err != "" {
			return s.ToolError(resp.Err)
		}
		return TextResult(resp.Text)
	}
}

// callTimeout bounds the wait for the broker's answer to a tool, an attach included.
const callTimeout = 120 * time.Second

// Attach sends req and waits for the answer: the attached frame, which may
// itself refuse, or the result of a call that got none. remember stores the attach
// to replay after a successful one, under RouteMu and even when the caller has left;
// a nil remember stores what ResolvedAttachReq picks.
func (s *Session) Attach(ctx context.Context, conn *ipc.Conn, req ipc.AttachReq, remember func(ipc.AttachedMsg)) (ipc.AttachedMsg, *mcp.CallToolResult) {
	if conn == nil {
		return ipc.AttachedMsg{}, s.ToolError("broker reconnecting — retry attach in a moment")
	}
	if remember == nil {
		remember = func(attached ipc.AttachedMsg) { s.RememberAttachLocked(ResolvedAttachReq(req, attached)) }
	}
	s.RouteMu.Lock()
	ch := s.expect("attached")
	err := writeUnderRouteMu(conn, req)
	if err == nil {
		s.attachesOlder = len(s.attaches)
		s.attaches = append(s.attaches, remember)
	}
	s.RouteMu.Unlock()
	if err != nil {
		s.AbandonPending("attached", ch)
		return ipc.AttachedMsg{}, s.ToolError("broker write: " + err.Error())
	}
	// A caller that leaves keeps its entry: the broker may still attach the
	// session, and that late answer is one that was asked for.
	select {
	case <-ctx.Done():
		return ipc.AttachedMsg{}, s.noAnswer("canceled")
	case <-time.After(callTimeout):
		return ipc.AttachedMsg{}, s.noAnswer("attach timeout")
	case res := <-ch:
		if res.Error != nil { // never the broker's, which refuses in the frame
			return ipc.AttachedMsg{}, s.noAnswer("attach: " + res.Error.Message)
		}
		attached, _ := res.Result["_attached"].(ipc.AttachedMsg)
		return attached, nil
	}
}

// AttachText is what the agent reads after an attach. note is the host's own
// word on a successful one, and backlog names the messages that wait. A channel
// other than told, the one the session's instructions describe, brings its own
// guidance: the manifest names it, for a board carries the output channel's.
func AttachText(attached ipc.AttachedMsg, note, backlog, told string) string {
	text := ipc.FormatAttached(&attached)
	if attached.OK {
		if note != "" {
			text += "\n\n" + note
		}
		text += capability.AttachGuidance(told, attached.Capabilities)
	}
	if backlog != "" {
		text += "\n\n" + backlog
	}
	return text
}

// Detach releases the held route that target names, or every route when target
// is empty: releaseAll then writes the release and forgets the routes, which
// each host does in its own way (ReleaseAll is the common part).
func (s *Session) Detach(ctx context.Context, conn *ipc.Conn, brokerProtocol int, target string, releaseAll func() error) *mcp.CallToolResult {
	if conn == nil {
		return s.ToolError("broker reconnecting — retry detach in a moment")
	}
	if !ipc.ProtocolStateChangesCompatible(brokerProtocol) {
		return s.ToolError("detach refused: broker protocol is outside the state-change compatibility window; restart the CLI")
	}
	if target != "" {
		return s.releaseRoute(ctx, conn, target)
	}
	if err := releaseAll(); err != nil {
		return s.ToolError("broker write: " + err.Error())
	}
	return TextResult("detached successfully")
}

// ReleaseAll releases every route at the broker, which does not answer that, and
// forgets them, with the attach to replay: a reconnect must not claim back a
// route released on purpose. RouteMu is held across the write, so that no replay
// or answer can bring one back; an answer still to come is void, and its caller is
// told. alsoLocked forgets, before the routes go, what a host keeps with them; it
// may be nil.
func (s *Session) ReleaseAll(conn *ipc.Conn, alsoLocked func()) error {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	if err := writeUnderRouteMu(conn, ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		return err
	}
	s.attachesOlder, s.attachesVoid = 0, len(s.attaches)
	for _, asked := range s.recoveries {
		asked.void = true
	}
	for _, key := range []string{"attached", "release_result", "set_output_route_result"} {
		if ch, ok := s.takePending(key); ok {
			ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: "every route was released before the answer came"}}
		}
	}
	if alsoLocked != nil {
		alsoLocked()
	}
	s.LastAttach = nil
	s.ClearRouteStateLocked()
	return nil
}

func (s *Session) releaseRoute(ctx context.Context, conn *ipc.Conn, target string) *mcp.CallToolResult {
	const key = "release_result"
	ch := s.expect(key)
	if err := conn.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease, Target: target}); err != nil {
		s.AbandonPending(key, ch)
		return s.ToolError("broker write: " + err.Error())
	}
	res, err := mcptools.WaitRouteResult(ctx, s.RouteResultTimeout, ch, func() bool {
		return s.AbandonPending(key, ch)
	})
	switch {
	case errors.Is(err, mcptools.ErrRouteResultTimeout):
		return s.ToolError(err.Error())
	case err != nil:
		return s.ToolError("canceled")
	case res.Error != nil:
		return s.ToolError(res.Error.Message)
	}
	resp, _ := res.Result["_release"].(ipc.ReleaseResp)
	if resp.Err != "" {
		return s.ToolError(resp.Err)
	}
	return TextResult(ipc.FormatRelease(target, resp))
}
