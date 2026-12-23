package adaptercore

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// logged returns what run logs.
func logged(t *testing.T, run func()) string {
	t.Helper()
	var out bytes.Buffer
	before := log.Writer()
	log.SetOutput(&out)
	defer log.SetOutput(before)
	run()
	return out.String()
}

// greet sends a hello whose answer is ack, sent after meanwhile ran.
func greet(t *testing.T, s *Session, broker *ipc.Conn, ack ipc.HelloAckMsg, meanwhile func()) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.Hello(ipc.HelloMsg{CLI: s.Name}) }()
	var hello ipc.HelloMsg
	if read(t, broker, &hello); hello.Op != ipc.OpHello || hello.CLI != s.Name || hello.ProtocolVersion != ipc.ProtocolVersion {
		t.Errorf("hello=%+v, want one from %s with this build's protocol", hello, s.Name)
	}
	if meanwhile != nil {
		meanwhile()
	}
	if err := broker.WriteJSON(ack); err != nil {
		t.Fatal(err)
	}
	return <-done
}

func TestConnectionIsUsableOnlyAfterItsOwnHelloAnswer(t *testing.T) {
	for name, test := range map[string]struct {
		answer    ipc.Op
		isChanged bool
		want      string
	}{
		"another answer":      {ipc.OpError, false, `op "error"`},
		"a newer connection":  {ipc.OpHelloAck, true, "changed during hello"},
		"the answer to hello": {ipc.OpHelloAck, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			s.HelloAck.ConnID = 99
			conn, broker := brokerPipe(t)
			s.PublishConn(conn)
			epoch := s.CurrentEpoch()
			err := greet(t, &s, broker, ipc.HelloAckMsg{Op: test.answer, ConnID: 7, ProtocolVersion: ipc.ProtocolVersion}, func() {
				if s.CurrentConn() != nil || epoch.Ready.Load() {
					t.Error("tools had the connection before hello was answered")
				}
				if _, err := s.AwaitIdentity(context.Background(), false); !errors.Is(err, ErrIdentityUnsettled) {
					t.Errorf("attach before the answer: %v, want a refusal", err)
				}
				if test.isChanged {
					newer, _ := brokerPipe(t)
					s.PublishConn(newer)
				}
			})
			if test.want == "" {
				if err != nil || s.CurrentConn() != conn || !epoch.Ready.Load() || s.HelloAck.ConnID != 7 || s.BrokerVersion.Load() != int64(ipc.ProtocolVersion) {
					t.Fatalf("hello=%v ack=%+v, want a usable connection", err, s.HelloAck)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), test.want) || s.CurrentConn() != nil || s.HelloAck.ConnID != 99 || s.BrokerVersion.Load() != 0 {
				t.Fatalf("hello=%v ack=%+v, want %q and no connection", err, s.HelloAck, test.want)
			}
		})
	}
}

func TestBrokerOfAnotherVersionIsUsedWithAWarning(t *testing.T) {
	for name, test := range map[string]struct{ version, want int }{
		"newer":                 {ipc.ProtocolVersion + 1, ipc.ProtocolVersion + 1},
		"older than versioning": {0, ipc.PeerProtocolVersion(0)},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			conn, broker := brokerPipe(t)
			s.PublishConn(conn)
			out := logged(t, func() {
				if err := greet(t, &s, broker, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: test.version}, nil); err != nil {
					t.Fatal(err)
				}
			})
			if s.BrokerVersion.Load() != int64(test.want) {
				t.Errorf("broker version=%d, want %d", s.BrokerVersion.Load(), test.want)
			}
			if warning := ipc.AdapterProtocolWarning("test", test.version); !strings.Contains(out, warning) || (warning == "") != (out == "") {
				t.Errorf("logged %q, want %q", out, warning)
			}
		})
	}
}

func TestReplayGoesOutBeforeAToolCanUseTheConnection(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	s.PublishConn(conn)
	done := make(chan error, 1)
	go func() { done <- s.Hello(ipc.HelloMsg{}) }()
	read(t, broker, &ipc.HelloMsg{})
	if err := broker.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if s.CurrentConn() != nil {
			t.Fatal("a tool could overtake the replay")
		}
		var req ipc.AttachReq
		if read(t, broker, &req); req.Op != ipc.OpAttach || !req.Replay {
			t.Fatalf("request=%+v, want a replayed attach", req)
		}
	}
	if err := <-done; err != nil || s.CurrentConn() != conn {
		t.Fatalf("hello=%v, want a usable connection after the replay", err)
	}
}

// The reader keeps what an attach says about its channel while a tool reads it.
func TestAttachBringsTheCapabilitiesOfItsChannel(t *testing.T) {
	s := NewSession("test")
	answer := func(ok bool, capabilities *c3types.Capabilities) []byte {
		return frame(t, ipc.AttachedMsg{Op: ipc.OpAttached, OK: ok, Capabilities: capabilities})
	}
	telegram, web := &c3types.Capabilities{Channel: "telegram"}, &c3types.Capabilities{Channel: "web"}
	if got := s.Capabilities(); got.Channel != "" {
		t.Fatalf("capabilities=%+v before the broker named any", got)
	}
	s.HelloAck.Capabilities = telegram
	s.DispatchAttached(answer(false, web), nil)
	s.DispatchAttached(answer(true, nil), nil)
	if got := s.Capabilities().Channel; got != "telegram" {
		t.Fatalf("capabilities are of %q, want those of the hello", got)
	}
	answered := answer(true, web)
	kept := make(chan struct{})
	go func() {
		defer close(kept)
		for range 100 {
			s.DispatchAttached(answered, nil)
		}
	}()
	for range 100 {
		_ = s.Capabilities()
	}
	<-kept
	if got := s.Capabilities().Channel; got != "web" {
		t.Fatalf("capabilities are of %q, want web", got)
	}
}

func TestReaderHandsOverFramesUntilItsConnectionIsLost(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	s.PublishConn(conn)
	s.OpenConn(conn)
	answered := s.expect("topics_list")
	taken := make(chan ipc.Op, 4)
	reconnects := 0
	done := make(chan struct{})
	out := logged(t, func() {
		go func() {
			defer close(done)
			s.ReadBroker(context.Background(), func(from *ipc.Conn, op ipc.Op, _ []byte) bool {
				if op != ipc.OpInbound || from != conn {
					return false
				}
				taken <- op
				return true
			}, func(context.Context) bool { reconnects++; return false })
		}()
		for _, msg := range []any{
			map[string]any{"op": "op_from_a_newer_broker"},
			map[string]any{"no": "op"},
			ipc.InboundMsg{Op: ipc.OpInbound},
			ipc.TopicsListMsg{Op: ipc.OpTopicsList},
			ipc.ErrorMsg{Op: ipc.OpError, Err: "broker says no"},
		} {
			if err := broker.WriteJSON(msg); err != nil {
				t.Fatal(err)
			}
		}
		_ = broker.Close()
		<-done
	})
	requireAnswered(t, answered)
	if len(taken) != 1 || reconnects != 1 {
		t.Errorf("the host took %d frames and reconnected %d times, want one each", len(taken), reconnects)
	}
	for _, want := range []string{`unknown op "op_from_a_newer_broker"`, "broker says no"} {
		if !strings.Contains(out, want) {
			t.Errorf("the log lacks %q:\n%s", want, out)
		}
	}
}

func TestReconnectReplacesTheConnection(t *testing.T) {
	for name, helloErr := range map[string]error{"after a good hello": nil, "not after a failed one": errors.New("no hello")} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			lost, _ := brokerPipe(t)
			s.PublishConn(lost)
			s.OpenConn(lost)
			waiting := s.expect("topics_list")
			fresh, _ := brokerPipe(t)
			s.Dial = func() error {
				requireAnswered(t, waiting) // nobody waits for an answer that can't come
				if s.RawConn() != nil {
					t.Error("the lost connection was still in place")
				}
				s.PublishConn(fresh)
				return nil
			}
			err := s.Reconnect(func() error { s.OpenConn(fresh); return helloErr })
			if !errors.Is(err, helloErr) {
				t.Fatalf("reconnect=%v, want %v", err, helloErr)
			}
			if want := map[bool]*ipc.Conn{true: fresh}[helloErr == nil]; s.RawConn() != want {
				t.Fatalf("connection=%p, want %p", s.RawConn(), want)
			}
			if lost.WriteJSON(ipc.HelloMsg{}) == nil {
				t.Error("the lost connection was left open")
			}
		})
	}
}

func TestReconnectingWarnsOnceInALongOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSession("test")
		var warnings []string
		began := time.Now()
		outage := func(failures int) bool {
			return s.KeepReconnecting(t.Context(), func() error {
				if failures--; failures >= 0 {
					return errors.New("no broker")
				}
				return nil
			}, func(text string) { warnings = append(warnings, text) })
		}
		if !outage(5) || len(warnings) != 0 {
			t.Fatalf("a restart of 15 seconds warned: %q", warnings)
		}
		if waited := time.Since(began); waited != 15500*time.Millisecond {
			t.Errorf("five failures took %v, want half a second doubled each time", waited)
		}
		out := logged(t, func() { outage(9) })
		if len(warnings) != 1 || !strings.Contains(warnings[0], "after 6 attempts") {
			t.Fatalf("warnings=%q, want one", warnings)
		}
		if !strings.Contains(out, warnings[0]) {
			t.Errorf("the log lacks the warning, which the host may be unable to show:\n%s", out)
		}
		if !outage(6) || len(warnings) != 2 {
			t.Fatalf("warnings=%q, want one more for the next outage", warnings)
		}
	})
}

func TestReconnectingEndsWithTheAdapter(t *testing.T) {
	s := NewSession("test")
	ctx, cancel := context.WithCancel(context.Background())
	var attempts atomic.Int64
	if s.KeepReconnecting(ctx, func() error { attempts.Add(1); cancel(); return errors.New("no broker") }, nil) {
		t.Fatal("reconnecting reported success")
	}
	if s.KeepReconnecting(ctx, func() error { attempts.Add(1); return nil }, nil) || attempts.Load() != 1 {
		t.Fatalf("%d attempts, want none after the end", attempts.Load())
	}
}

func TestEndOfASessionLetsARunningCallFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, conn, broker := openSession(t)
		ctx, cancel := context.WithCancel(context.Background())
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			s.ReadBroker(ctx, func(*ipc.Conn, ipc.Op, []byte) bool { return false }, func(ctx context.Context) bool {
				return s.KeepReconnecting(ctx, func() error { t.Error("an ended session dialed"); return nil }, nil)
			})
		}()
		done := start(func() *mcp.CallToolResult { return s.CallTool(context.Background(), conn, "reply", nil) })
		synctest.Wait() // the reader waits for a frame, as in a session at rest
		cancel()
		synctest.Wait()
		var call ipc.ToolCallReq
		read(t, broker, &call)
		writeFrame(t, broker, ipc.ToolResultMsg{Op: ipc.OpToolResult, ID: call.ID, Result: map[string]any{"content": []any{map[string]any{"type": "text", "text": "sent"}}}})
		requireResult(t, done, false, "sent")
		s.DropConn()
		<-ended
	})
}

func TestSessionThatEndsDuringAReconnectLeavesNoConnection(t *testing.T) {
	s, _, broker := openSession(t)
	fresh, _ := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	s.Dial = func() error {
		cancel()
		s.DropConn() // the host ends the session here, before there is a connection to drop
		s.PublishConn(fresh)
		return nil
	}
	_ = broker.Close()
	s.ReadBroker(ctx, func(*ipc.Conn, ipc.Op, []byte) bool { return false }, func(context.Context) bool {
		return s.Reconnect(func() error { s.OpenConn(fresh); return nil }) == nil
	})
	if s.RawConn() != nil || fresh.WriteJSON(ipc.HelloMsg{}) == nil {
		t.Fatal("the session is over, but its new connection still holds the routes at the broker")
	}
}

// The answers as they come in a running adapter: through the reader's own switch to whoever waits.
func TestReaderHandsEveryAnswerToWhoeverWaits(t *testing.T) {
	s, conn, broker := openSession(t)
	go s.ReadBroker(t.Context(), func(*ipc.Conn, ipc.Op, []byte) bool { return false }, func(context.Context) bool { return false })
	fetched, transcript := make(chan ipc.FetchQueueResp, 1), make(chan ipc.RetranscribeResp, 1)
	s.Fetches["1"], s.Retranscribes["1"] = fetched, transcript
	question, registered, answered := s.expectAsk()
	for _, step := range []struct {
		frame any
		comes func() bool
	}{
		{ipc.ToolResultMsg{Op: ipc.OpToolResult, ID: "7"}, comesIn(s.expect("7"))},
		{ipc.AttachedMsg{Op: ipc.OpAttached}, comesIn(s.expect("attached"))},
		{ipc.ReleaseResp{Op: ipc.OpReleaseResult}, comesIn(s.expect("release_result"))},
		{ipc.SetOutputRouteResp{Op: ipc.OpSetOutputRouteResult}, comesIn(s.expect("set_output_route_result"))},
		{ipc.TopicsListMsg{Op: ipc.OpTopicsList}, comesIn(s.expect("topics_list"))},
		{ipc.FetchQueueResp{Op: ipc.OpFetchQueueResult, ID: "1"}, comesIn(fetched)},
		{ipc.RetranscribeResp{Op: ipc.OpRetranscribeResult, ID: "1"}, comesIn(transcript)},
		{ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: question, OK: true}, comesIn(registered)},
		{ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: question}, comesIn(answered)},
		{ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult}, comesIn(askRecovery(t, t.Context(), s, conn, broker, "conversation"))},
	} {
		writeFrame(t, broker, step.frame)
		if !step.comes() {
			t.Errorf("%T did not reach its caller", step.frame)
		}
	}
	refused := comesIn(s.expect("release_result"))
	writeFrame(t, broker, ipc.ErrorMsg{Op: ipc.OpError, Err: "unsupported op"})
	if !refused() {
		t.Error("a broker error did not reach the caller of a detach")
	}
}

func writeFrame(t *testing.T, broker *ipc.Conn, frame any) {
	t.Helper()
	if err := broker.WriteJSON(frame); err != nil {
		t.Fatal(err)
	}
}

func comesIn[T any](ch <-chan T) func() bool {
	return func() bool {
		select {
		case <-ch:
			return true
		case <-time.After(5 * time.Second):
			return false
		}
	}
}
