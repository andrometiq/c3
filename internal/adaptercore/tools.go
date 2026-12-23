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
	case <-time.After(120 * time.Second):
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

// Attach sends req and waits for the answer: the attached frame, which may
// itself refuse, or the result of a call that got none. A zero timeout waits as
// long as the caller does.
func (s *Session) Attach(ctx context.Context, conn *ipc.Conn, req ipc.AttachReq, timeout time.Duration) (ipc.AttachedMsg, *mcp.CallToolResult) {
	if conn == nil {
		return ipc.AttachedMsg{}, s.ToolError("broker reconnecting — retry attach in a moment")
	}
	s.RouteMu.Lock()
	ch := s.expect("attached")
	err := conn.WriteJSON(req)
	if err == nil {
		s.attachesOlder = s.attachesSent
		s.attachesSent++
	}
	s.RouteMu.Unlock()
	if err != nil {
		s.AbandonPending("attached", ch)
		return ipc.AttachedMsg{}, s.ToolError("broker write: " + err.Error())
	}
	var expired <-chan time.Time
	if timeout > 0 {
		expired = time.After(timeout)
	}
	// A caller that leaves keeps its entry: the broker may still attach the
	// session, and that late answer is one that was asked for.
	select {
	case <-ctx.Done():
		return ipc.AttachedMsg{}, s.noAnswer("canceled")
	case <-expired:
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
// route released on purpose. also forgets, under RouteMu and before the routes
// go, what a host keeps with them; it may be nil.
func (s *Session) ReleaseAll(conn *ipc.Conn, also func()) error {
	if err := conn.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		return err
	}
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	if also != nil {
		also()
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
