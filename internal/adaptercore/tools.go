package adaptercore

import (
	"context"
	"errors"
	"fmt"
	"log"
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

// Retranscribe has the broker transcribe a voice note again, and returns the new words. They also replace the text of the
// queued message messageID; with 0 they go to the caller only.
func (s *Session) Retranscribe(ctx context.Context, conn *ipc.Conn, fileID string, messageID int64) *mcp.CallToolResult {
	if fileID == "" {
		return s.ToolError("retranscribe: file_id is required")
	}
	if conn == nil {
		return s.ToolError("broker reconnecting — retry retranscribe in a moment")
	}
	id, ch := strconv.FormatUint(s.NextID.Add(1), 10), make(chan ipc.RetranscribeResp, 1)
	s.retranscribeMu.Lock()
	s.retranscribes[id] = ch
	s.retranscribeMu.Unlock()
	defer func() { s.retranscribeMu.Lock(); delete(s.retranscribes, id); s.retranscribeMu.Unlock() }()
	if err := conn.WriteJSON(ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: id, FileID: fileID, MessageID: messageID}); err != nil {
		return s.ToolError("broker write: " + err.Error())
	}
	select {
	case <-ctx.Done():
		return s.noAnswer("canceled")
	case <-time.After(retranscribeTimeout):
		return s.noAnswer("retranscribe timeout")
	case resp := <-ch:
		if resp.Err != "" {
			return s.ToolError(resp.Err)
		}
		return TextResult(s.TranscriptLead + resp.Text)
	}
}

// ErrMaybeTaken is in the error of a fetch that got no answer from a broker that
// takes messages from its queue before it answers.
var ErrMaybeTaken = errors.New("the running broker is older than this adapter and may have taken messages that never arrived; restart it")

// Fetch asks for queued messages. With Ack it then takes them from the queue,
// once they are here and their caller still is: until then they stay queued. Those
// that changed meanwhile, as a voice note that got its words, stay too.
func (s *Session) Fetch(ctx context.Context, conn *ipc.Conn, fq ipc.FetchQueueReq) (ipc.FetchQueueResp, error) {
	if !fq.Ack {
		resp, _, err := s.ask(ctx, conn, fq)
		return resp, err
	}
	turn := s.turn("fetch_queue")
	select {
	case turn <- struct{}{}:
		defer func() { <-turn }()
	case <-ctx.Done():
		return ipc.FetchQueueResp{}, errors.New("canceled")
	}
	look := fq
	look.Ack, look.Identities = false, true
	resp, answered, err := s.ask(ctx, conn, look)
	if err != nil {
		if !answered {
			err = fmt.Errorf("%w — nothing was taken from the queue", err)
		}
		return resp, err
	}
	isOlderBroker := len(resp.Members) != len(resp.Messages)
	if isOlderBroker {
		if resp, answered, err = s.ask(ctx, conn, fq); err != nil {
			if !answered {
				err = fmt.Errorf("%w — %w", err, ErrMaybeTaken)
			}
			return resp, err
		}
	} else if ctx.Err() != nil {
		return ipc.FetchQueueResp{}, errors.New("canceled — nothing was taken from the queue")
	}
	if s.OnTaken != nil {
		var ids []string
		for _, member := range resp.Members {
			ids = append(ids, member.RecordID)
		}
		for _, in := range resp.Messages {
			if in.ConsumedRecordID != "" { // from an older broker
				ids = append(ids, in.ConsumedRecordID)
			}
		}
		s.OnTaken(ids, resp.Remaining)
	}
	if err := s.Take(conn, resp.Members); err != nil {
		log.Printf("%s: %d fetched message(s) stay queued and come again: %v", s.Name, len(resp.Members), err)
	}
	return resp, nil
}

// Take takes exactly these messages from the queue, as they were when a fetch with
// Identities brought them. Nothing answers it.
func (s *Session) Take(conn *ipc.Conn, members []ipc.FetchReceiptMember) error {
	if len(members) == 0 {
		return nil
	}
	if conn == nil {
		return errors.New("broker reconnecting")
	}
	return conn.WriteJSON(ipc.FetchTakeMsg{Op: ipc.OpFetchTake, Members: members})
}

// ask sends one fetch and reports whether the broker answered it.
func (s *Session) ask(ctx context.Context, conn *ipc.Conn, fq ipc.FetchQueueReq) (resp ipc.FetchQueueResp, answered bool, err error) {
	if conn == nil {
		return resp, false, errors.New("broker reconnecting — retry fetch_queue in a moment")
	}
	fq.Op, fq.ID = ipc.OpFetchQueue, strconv.FormatUint(s.NextID.Add(1), 10)
	ch := make(chan ipc.FetchQueueResp, 1)
	s.FetchMu.Lock()
	s.Fetches[fq.ID] = ch
	s.FetchMu.Unlock()
	defer func() { s.FetchMu.Lock(); delete(s.Fetches, fq.ID); s.FetchMu.Unlock() }()
	// A canceled call must not wait for a broker that doesn't read.
	unsent := make(chan error, 1)
	go func() {
		if err := conn.WriteJSON(fq); err != nil {
			unsent <- err
		}
	}()
	select {
	case err := <-unsent:
		return resp, false, fmt.Errorf("broker write: %w", err)
	case <-ctx.Done():
		return resp, false, errors.New("canceled")
	case <-time.After(callTimeout):
		return resp, false, errors.New("fetch_queue timeout")
	case resp = <-ch:
		if resp.Err != "" {
			return ipc.FetchQueueResp{}, true, errors.New(resp.Err)
		}
		return resp, true, nil
	}
}

// Topics lists the topics.
func (s *Session) Topics(ctx context.Context, conn *ipc.Conn) *mcp.CallToolResult {
	if conn == nil {
		return s.ToolError("broker reconnecting — retry topics in a moment")
	}
	res, err := s.inTurn(ctx, conn, "topics_list", ipc.ListTopicsReq{Op: ipc.OpListTopics}, callTimeout, errors.New("topics timeout"))
	if err != nil {
		return s.ToolError(err.Error())
	}
	list, _ := res.Result["_topics_list"].(ipc.TopicsListMsg)
	return TextResult(ipc.FormatTopics(&list))
}

// SetOutput makes the held route that target names the one for replies.
func (s *Session) SetOutput(ctx context.Context, conn *ipc.Conn, target string) *mcp.CallToolResult {
	if conn == nil {
		return s.ToolError("broker reconnecting — retry output in a moment")
	}
	if !ipc.ProtocolStateChangesCompatible(int(s.BrokerVersion.Load())) {
		return s.ToolError("output refused: broker protocol is outside the state-change compatibility window; restart the CLI")
	}
	res, err := s.inTurn(ctx, conn, "set_output_route_result", ipc.SetOutputRouteReq{Op: ipc.OpSetOutputRoute, Target: target}, s.routeResultLimit(), mcptools.ErrRouteResultTimeout)
	if err != nil {
		return s.ToolError(err.Error())
	}
	resp, _ := res.Result["_set_output"].(ipc.SetOutputRouteResp)
	if resp.Err != "" {
		return s.ToolError(resp.Err)
	}
	return TextResult(ipc.FormatSetOutputRoute(resp))
}

// inTurn sends req once no other request waits for key, the op of an answer that
// names no request, and returns its answer. A caller that leaves, canceled or
// after limit, leaves its turn open until the answer has come or the connection
// is lost: the answer must not go to the next caller.
func (s *Session) inTurn(ctx context.Context, conn *ipc.Conn, key string, req any, limit time.Duration, late error) (ipc.ToolResultMsg, error) {
	turn, over := s.turn(key), time.After(limit)
	select {
	case turn <- struct{}{}:
	case <-ctx.Done():
		return ipc.ToolResultMsg{}, errors.New("canceled")
	case <-over:
		return ipc.ToolResultMsg{}, late
	}
	ch := s.expect(key)
	if err := conn.WriteJSON(req); err != nil {
		s.AbandonPending(key, ch)
		<-turn
		return ipc.ToolResultMsg{}, fmt.Errorf("broker write: %w", err)
	}
	answered := make(chan ipc.ToolResultMsg, 1)
	go func() {
		answered <- <-ch
		<-turn
	}()
	var msg ipc.ToolResultMsg
	select {
	case msg = <-answered:
	case <-ctx.Done():
		if s.waits(key, ch) {
			return msg, errors.New("canceled")
		}
		msg = <-answered
	case <-over:
		if s.waits(key, ch) {
			return msg, late
		}
		msg = <-answered
	}
	if msg.Error != nil {
		return msg, errors.New(msg.Error.Message)
	}
	return msg, nil
}

// waits reports whether the answer for key is not even on its way to ch.
func (s *Session) waits(key string, ch chan ipc.ToolResultMsg) bool {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	return s.Pending[key] == ch
}

func (s *Session) routeResultLimit() time.Duration {
	if s.RouteResultTimeout > 0 {
		return s.RouteResultTimeout
	}
	return mcptools.RouteResultTimeout
}

// turn returns what the requests for key take in turn.
func (s *Session) turn(key string) chan struct{} {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	if s.turns[key] == nil {
		s.turns[key] = make(chan struct{}, 1)
	}
	return s.turns[key]
}

// callTimeout bounds the wait for the broker's answer to a tool, an attach included.
const callTimeout = 120 * time.Second

// retranscribeTimeout bounds the wait for retranscribe: above the broker's 750 s
// transcription wait so slow chains finish, while a hanging broker still times out.
const retranscribeTimeout = 780 * time.Second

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
// is empty; alsoLocked is then that of ReleaseAll.
func (s *Session) Detach(ctx context.Context, conn *ipc.Conn, brokerProtocol int, target string, alsoLocked func()) *mcp.CallToolResult {
	if conn == nil {
		return s.ToolError("broker reconnecting — retry detach in a moment")
	}
	if !ipc.ProtocolStateChangesCompatible(brokerProtocol) {
		return s.ToolError("detach refused: broker protocol is outside the state-change compatibility window; restart the CLI")
	}
	if target != "" {
		return s.releaseRoute(ctx, conn, target)
	}
	if err := s.ReleaseAll(conn, alsoLocked); err != nil {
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
	released := ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: "every route was released before the answer came"}}
	if ch, ok := s.takePending("attached"); ok {
		ch <- released
	}
	for _, key := range []string{"release_result", "set_output_route_result"} {
		if ch, ok := s.voidPending(key); ok {
			ch <- released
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
	res, err := s.inTurn(ctx, conn, "release_result", ipc.ReleaseReq{Op: ipc.OpRelease, Target: target}, s.routeResultLimit(), mcptools.ErrRouteResultTimeout)
	if err != nil {
		return s.ToolError(err.Error())
	}
	resp, _ := res.Result["_release"].(ipc.ReleaseResp)
	if resp.Err != "" {
		return s.ToolError(resp.Err)
	}
	return TextResult(ipc.FormatRelease(target, resp))
}
