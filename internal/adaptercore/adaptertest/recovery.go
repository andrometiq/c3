package adaptertest

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// PipeBroker drains every frame an adapter writes onto its broker pipe so tests
// can assert both that a frame arrives and that none does.
type PipeBroker struct {
	Frames chan []byte
}

// NewPipeBroker wires s to a fresh net.Pipe and starts draining its frames.
func NewPipeBroker(t *testing.T, s *adaptercore.Session) *PipeBroker {
	t.Helper()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	s.ConnMu.Lock()
	s.Conn = ipc.NewConn(adapterSide)
	s.ConnMu.Unlock()
	return NewPipeBrokerPeer(ipc.NewConn(brokerSide))
}

// NewPipeBrokerPeer starts draining frames from an existing broker-side conn.
func NewPipeBrokerPeer(peer *ipc.Conn) *PipeBroker {
	b := &PipeBroker{Frames: make(chan []byte, 8)}
	go func() {
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			b.Frames <- raw
		}
	}()
	return b
}

// NextOp returns the op of the next frame, or ("", false) if none arrives in d.
func (b *PipeBroker) NextOp(t *testing.T, d time.Duration) (ipc.Op, bool) {
	t.Helper()
	select {
	case raw := <-b.Frames:
		op, err := ipc.PeekOp(raw)
		if err != nil {
			t.Fatalf("unparseable frame %s: %v", raw, err)
		}
		return op, true
	case <-time.After(d):
		return "", false
	}
}

// AttachDummyConn wires s to one end of a net.Pipe and drains the peer so
// broker writes do not block.
func AttachDummyConn(t *testing.T, s *adaptercore.Session) {
	t.Helper()
	pipeA, pipeB := net.Pipe()
	s.ConnMu.Lock()
	s.Conn = ipc.NewConn(pipeA)
	s.ConnMu.Unlock()
	t.Cleanup(func() {
		_ = pipeA.Close()
		_ = pipeB.Close()
	})
	go func() { _, _ = io.Copy(io.Discard, pipeB) }()
}

// AnswerRecover feeds a non-recovered RecoverSessionResp into s to unblock an
// in-flight recovery.
func AnswerRecover(t *testing.T, s *adaptercore.Session) {
	t.Helper()
	raw, err := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
	if err != nil {
		t.Fatalf("marshal recover resp: %v", err)
	}
	s.DispatchRecovered(raw)
}

// DrivePendingAttached polls until s registers a pending attach waiter and
// delivers msg via dispatch (or s.DispatchAttached when dispatch is nil).
func DrivePendingAttached(t *testing.T, s *adaptercore.Session, msg ipc.AttachedMsg, dispatch func([]byte)) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.PendingMu.Lock()
		_, ok := s.Pending["attached"]
		s.PendingMu.Unlock()
		if ok {
			raw, err := json.Marshal(msg)
			if err != nil {
				t.Fatalf("marshal attached response: %v", err)
			}
			if dispatch != nil {
				dispatch(raw)
			} else {
				s.DispatchAttached(raw, nil)
			}
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("pending['attached'] never registered")
}

// CallAttachSync runs attach in a goroutine, drives the pending attach waiter
// with resp, and returns the tool result.
func CallAttachSync(t *testing.T, s *adaptercore.Session, attach mcp.ToolHandler, args map[string]any, resp ipc.AttachedMsg, dispatch func([]byte)) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req := ToolRequest(t, "attach", args)
	done := make(chan *mcp.CallToolResult, 1)
	go func() {
		result, _ := attach(ctx, req)
		done <- result
	}()
	DrivePendingAttached(t, s, resp, dispatch)
	select {
	case result := <-done:
		return result
	case <-ctx.Done():
		t.Fatal("toolAttach did not return in time")
	}
	return nil
}

// ReadDeliveredAck reads one InboundDeliveredMsg off c within the deadline.
// A closed read or timeout reports ("", false).
func ReadDeliveredAck(t *testing.T, c *ipc.Conn, within time.Duration) (ipc.InboundDeliveredMsg, bool) {
	t.Helper()
	type res struct {
		raw []byte
		err error
	}
	ch := make(chan res, 1)
	go func() {
		raw, err := c.ReadFrame()
		ch <- res{raw, err}
	}()
	select {
	case r := <-ch:
		if r.err != nil {
			return ipc.InboundDeliveredMsg{}, false
		}
		var m ipc.InboundDeliveredMsg
		if err := json.Unmarshal(r.raw, &m); err != nil {
			t.Fatalf("unmarshal delivered ack: %v", err)
		}
		return m, true
	case <-time.After(within):
		return ipc.InboundDeliveredMsg{}, false
	}
}

func answerAllRecovers(t *testing.T, s *adaptercore.Session, resp ipc.RecoverSessionResp) {
	t.Helper()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	s.ConnMu.Lock()
	s.Conn = ipc.NewConn(adapterSide)
	s.ConnMu.Unlock()
	resp.Op = ipc.OpRecoverSessionResult
	answer, _ := json.Marshal(resp)
	go func() {
		peer := ipc.NewConn(brokerSide)
		for {
			raw, err := peer.ReadFrame()
			if err != nil {
				return
			}
			if op, _ := ipc.PeekOp(raw); op == ipc.OpRecoverSession {
				s.DispatchRecovered(answer)
			}
		}
	}()
}

// RunRecoveredBoardOutput checks that a recovered topic output is remembered by
// id for reconnect replay while a recovered board output is not, with both
// routes held.
func RunRecoveredBoardOutput(t *testing.T, setup func() (*adaptercore.Session, func(context.Context))) {
	t.Helper()
	board := ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "board:plan"}
	for _, test := range []struct {
		name         string
		output       ipc.RouteRef
		wantReplayed bool
	}{
		{name: "a topic output is remembered", output: topic, wantReplayed: true},
		{name: "a board output is not", output: board},
	} {
		t.Run(test.name, func(t *testing.T) {
			s, recover := setup()
			answerAllRecovers(t, s, ipc.RecoverSessionResp{
				Recovered: true, Channel: test.output.Channel, ChatID: test.output.ChatID, TopicID: test.output.TopicID,
				Name: test.output.Name, Group: test.output.Group,
				Routes: []ipc.RouteRef{topic, board}, Output: &test.output,
			})
			recover(context.Background())
			s.RouteMu.Lock()
			remembered, routes := s.LastAttach, len(s.Routes)
			s.RouteMu.Unlock()
			if isReplayed := remembered != nil; isReplayed != test.wantReplayed || routes != 2 {
				t.Fatalf("remembered=%+v routes=%d, want replayed=%v with both routes held", remembered, routes, test.wantReplayed)
			}
			if remembered != nil && (remembered.TopicID == nil || *remembered.TopicID != topicID) {
				t.Fatalf("remembered=%+v, want the topic by id", remembered)
			}
		})
	}
}

// RunAttachWaitsForIdentity checks that attach does not write OpAttach while an
// in-flight recovery is still unsettled, then proceeds once recovery settles.
func RunAttachWaitsForIdentity(t *testing.T, s *adaptercore.Session, broker *PipeBroker, startRecover func(context.Context), attach mcp.ToolHandler, dispatchAttached func([]byte)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	startRecover(ctx)
	if op, ok := broker.NextOp(t, 5*time.Second); !ok || op != ipc.OpRecoverSession {
		t.Fatalf("recovery never reached the broker (op=%q ok=%v), so this test cannot prove anything", op, ok)
	}

	attachReq := ToolRequest(t, "attach", map[string]any{"name": "some-topic"})
	attachDone := make(chan struct{})
	go func() {
		defer close(attachDone)
		_, _ = attach(ctx, attachReq)
	}()

	if op, ok := broker.NextOp(t, 500*time.Millisecond); ok {
		t.Fatalf("a %q frame reached the broker while the session recovery was still in flight: the attach was "+
			"answered before this session knew its identity", op)
	}

	AnswerRecover(t, s)
	op, ok := broker.NextOp(t, 5*time.Second)
	if !ok {
		t.Fatal("the attach never went out after identity settled — the identity gate is a deadlock, not an ordering")
	}
	if op != ipc.OpAttach {
		t.Fatalf("frame op = %q, want %q", op, ipc.OpAttach)
	}
	DrivePendingAttached(t, s, ipc.AttachedMsg{Op: ipc.OpAttached, OK: false, Err: "test"}, dispatchAttached)
	select {
	case <-attachDone:
	case <-time.After(5 * time.Second):
		t.Fatal("toolAttach never returned after its response arrived")
	}
}

// RunBareAttachTimeoutRefuses checks that a bare attach while identity is still
// unsettled refuses with a retryable error after s.RecoverTimeout without
// writing to the broker.
func RunBareAttachTimeoutRefuses(t *testing.T, s *adaptercore.Session, broker *PipeBroker, attach mcp.ToolHandler) {
	t.Helper()
	s.RecoverStarted.Store(true)
	s.CurrentEpoch().Asked.Store(true)
	s.RecoverTimeout = 16 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	result, err := attach(ctx, ToolRequest(t, "attach", map[string]any{}))
	if err != nil {
		t.Fatal(err)
	}
	if op, ok := broker.NextOp(t, 100*time.Millisecond); ok {
		t.Fatalf("a bare unsettled attach wrote a %q broker frame", op)
	}
	if !result.IsError || !strings.Contains(ResultText(t, result), "identity still resolving; retry attach") {
		t.Fatalf("bare unsettled attach did not return a retryable error: %+v", result)
	}
}
