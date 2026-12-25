package adaptercore

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

func brokerPipe(t *testing.T) (conn, broker *ipc.Conn) {
	t.Helper()
	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	return ipc.NewConn(adapterSide), ipc.NewConn(brokerSide)
}

func read(t *testing.T, broker *ipc.Conn, into any) {
	t.Helper()
	raw, err := broker.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatal(err)
	}
}

// start runs a tool while the test plays the broker.
func start(tool func() *mcp.CallToolResult) <-chan *mcp.CallToolResult {
	done := make(chan *mcp.CallToolResult, 1)
	go func() { done <- tool() }()
	return done
}

func requireResult(t *testing.T, done <-chan *mcp.CallToolResult, failed bool, want string) {
	t.Helper()
	select {
	case result := <-done:
		if text := strings.Join(resultTexts(t, result), "\n"); result.IsError != failed || text != want {
			t.Fatalf("result=%q (error %v), want %q (error %v)", text, result.IsError, want, failed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the tool did not return")
	}
}

func TestParseAttachArgs(t *testing.T) {
	topicID := int64(7)
	got := ParseAttachArgs(map[string]any{
		"expr": "+web", "target": "c3", "name": "c3", "group": "main", "topic_id": float64(7),
		"create": true, "steal": true, "add": true, "policy_rejected": true,
	}, "/work")
	want := ipc.AttachReq{
		Op: ipc.OpAttach, CWD: "/work", Expr: "+web", Target: "c3", Name: "c3", Group: "main", TopicID: &topicID,
		Create: true, Steal: true, Add: true, PolicyRejected: true,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("request=%+v, want %+v", got, want)
	}
	if got := ParseAttachArgs(map[string]any{"name": 7, "topic_id": "7"}, "/work"); !IsBareAttachReq(got) {
		t.Fatalf("arguments of the wrong type reached the request: %+v", got)
	}
}

func TestToolsWithoutTheBrokerAskForARetry(t *testing.T) {
	s := NewSession("test")
	s.ErrorPrefix = "Error: "
	ctx := context.Background()
	for name, tool := range map[string]func() *mcp.CallToolResult{
		"reply":        func() *mcp.CallToolResult { return s.CallTool(ctx, nil, "reply", nil) },
		"retranscribe": func() *mcp.CallToolResult { return s.Retranscribe(ctx, nil, "voice") },
		"attach":       func() *mcp.CallToolResult { _, failed := s.Attach(ctx, nil, ipc.AttachReq{}, nil); return failed },
		"detach":       func() *mcp.CallToolResult { return s.Detach(ctx, nil, ipc.ProtocolVersion, "", nil) },
		"ask": func() *mcp.CallToolResult {
			return s.Ask(ctx, nil, map[string]any{"question": "Which?", "options": []any{"A"}}, time.Second, time.Second)
		},
	} {
		requireResult(t, start(tool), true, "Error: broker reconnecting — retry "+name+" in a moment")
	}
	if len(s.Pending) != 0 {
		t.Fatalf("callers left waiting: %v", s.Pending)
	}
}

func TestRetranscribe(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	requireResult(t, start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "") }), true, "retranscribe: file_id is required")
	for _, answer := range []struct {
		result ipc.RetranscribeResp
		failed bool
		want   string
	}{
		{ipc.RetranscribeResp{Text: "hello"}, false, "hello"},
		{ipc.RetranscribeResp{Err: "no STT plugin registered"}, true, "no STT plugin registered"},
	} {
		done := start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "voice") })
		var req ipc.RetranscribeReq
		if read(t, broker, &req); req.Op != ipc.OpRetranscribe || req.FileID != "voice" || req.MessageID != 0 {
			t.Fatalf("request=%+v", req)
		}
		answer.result.ID = req.ID
		s.DispatchRetranscribeResult(frame(t, answer.result))
		requireResult(t, done, answer.failed, answer.want)
	}
	if len(s.Retranscribes) != 0 {
		t.Errorf("callers left waiting: %v", s.Retranscribes)
	}
}

func TestCallTool(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	for _, answer := range []struct {
		result ipc.ToolResultMsg
		failed bool
		want   string
	}{
		{ipc.ToolResultMsg{Result: map[string]any{"content": []any{map[string]any{"type": "text", "text": "sent"}}}}, false, "sent"},
		{ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Message: "no route"}}, true, "no route"},
	} {
		done := start(func() *mcp.CallToolResult {
			return s.CallTool(context.Background(), conn, "reply", map[string]any{"text": "hello"})
		})
		var req ipc.ToolCallReq
		if read(t, broker, &req); req.Name != "reply" || req.Args["text"] != "hello" {
			t.Fatalf("request=%+v", req)
		}
		answer.result.ID = req.ID
		s.DispatchToolResult(frame(t, answer.result))
		requireResult(t, done, answer.failed, answer.want)
	}
}

func TestCanceledToolCallEndsAtOnce(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := start(func() *mcp.CallToolResult { return s.CallTool(ctx, conn, "reply", nil) })
	var req ipc.ToolCallReq
	read(t, broker, &req)
	cancel()
	requireResult(t, done, true, "canceled")
	if len(s.Pending) != 0 {
		t.Fatalf("the canceled call still waits: %v", s.Pending)
	}
}

// attach starts an attach by name and waits until it is at the broker.
func attach(t *testing.T, ctx context.Context, s *Session, conn, broker *ipc.Conn, name string) <-chan *mcp.CallToolResult {
	t.Helper()
	done := start(func() *mcp.CallToolResult {
		attached, failed := s.Attach(ctx, conn, ipc.AttachReq{Op: ipc.OpAttach, Name: name}, nil)
		if failed != nil {
			return failed
		}
		return TextResult(attached.Name)
	})
	var req ipc.AttachReq
	if read(t, broker, &req); req.Name != name {
		t.Fatalf("request=%+v, want %q", req, name)
	}
	return done
}

func TestAnswerToACanceledAttachIsNotTheNextOnes(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	first := attach(t, ctx, &s, conn, broker, "one")
	cancel()
	requireResult(t, first, true, "canceled")
	second := attach(t, context.Background(), &s, conn, broker, "two")
	for _, name := range []string{"one", "two"} {
		s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: name}), nil)
	}
	requireResult(t, second, false, "two")
	if s.CurrentTopicName() != "two" {
		t.Fatalf("held=%q, want the last attach", s.CurrentTopicName())
	}
}

func TestAnswersOfALostConnectionAreNotAwaited(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	first := attach(t, ctx, &s, conn, broker, "one")
	cancel()
	requireResult(t, first, true, "canceled")
	releaseAll(t, &s, conn, broker)
	s.WakePendingWithErr("broker reconnect")
	second := attach(t, context.Background(), &s, conn, broker, "two")
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "two"}), nil)
	requireResult(t, second, false, "two")
	if s.CurrentTopicName() != "two" {
		t.Fatalf("held=%q: the new connection's answer was taken for one that the release had overtaken", s.CurrentTopicName())
	}
}

func TestUnreadableAnswerEndsOnlyItsOwnCall(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	unreadable := []byte(`{"ok":true,"chat_id":"a string"}`)
	first := attach(t, context.Background(), &s, conn, broker, "one")
	s.DispatchAttached(unreadable, nil)
	requireResult(t, first, false, "") // attached to nothing
	second := attach(t, context.Background(), &s, conn, broker, "two")
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "two"}), nil)
	requireResult(t, second, false, "two")

	recovering := askRecovery(t, context.Background(), &s, conn, broker, "conversation")
	s.DispatchRecovered(unreadable)
	if got := <-recovering; got.err == nil {
		t.Fatal("an unreadable answer passed for a recovery")
	}
	recovering = askRecovery(t, context.Background(), &s, conn, broker, "conversation")
	s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{}))
	if got := <-recovering; got.err != nil {
		t.Fatalf("the next recovery got %v", got.err)
	}
}

func TestLateAttachIsReplayedToo(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	left := attach(t, ctx, &s, conn, broker, "c3")
	cancel()
	requireResult(t, left, true, "canceled")
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "c3", Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}), nil)
	if s.LastAttach == nil {
		t.Fatal("nothing to replay")
	}
	if got := replay(t, &s, conn, broker, 1); got[0].TopicID == nil || *got[0].TopicID != testTopicID {
		t.Fatalf("replay=%+v, want the topic that the late answer brought", got[0])
	}
}

// The reader needs RouteMu, and the broker may wait for the reader: a write under it must end by itself.
func TestRouteChangeThatCannotBeWrittenGivesUp(t *testing.T) {
	for name, write := range map[string]func(s *Session, conn *ipc.Conn) (failed bool){
		"attach": func(s *Session, conn *ipc.Conn) bool {
			_, failed := s.Attach(context.Background(), conn, ipc.AttachReq{Op: ipc.OpAttach, Name: "c3"}, nil)
			return failed != nil
		},
		"detach": func(s *Session, conn *ipc.Conn) bool { return s.ReleaseAll(conn, nil) != nil },
		"replay": func(s *Session, conn *ipc.Conn) bool {
			s.RouteMu.Lock()
			defer s.RouteMu.Unlock()
			return !s.ReplayAttachLocked(conn)
		},
		"recovery": func(s *Session, conn *ipc.Conn) bool {
			_, err := s.AskRecovery(context.Background(), conn, "conversation", "", nil)
			return errors.Is(err, ErrRecoverNotSent)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := attachedSession()
				conn, broker := brokerPipe(t)
				go func() { _ = conn.WriteJSON(ipc.ToolCallReq{ID: "long"}) }() // the broker doesn't read it yet
				synctest.Wait()
				start := time.Now()
				if failed := write(s, conn); !failed || time.Since(start) != 10*time.Second {
					t.Fatalf("failed=%v after %v, want an error after ten seconds", failed, time.Since(start))
				}
				var call ipc.ToolCallReq
				if read(t, broker, &call); call.ID != "long" {
					t.Fatalf("the broker read %+v, want the call that was under way", call)
				}
				if len(s.attaches) != 0 || len(s.recoveries) != 0 || len(s.Routes) != 2 {
					t.Fatalf("attaches=%d recoveries=%d routes=%d, want nothing awaited and both routes kept", len(s.attaches), len(s.recoveries), len(s.Routes))
				}
			})
		})
	}
}

func TestCallerReplacedByALaterOneIsTold(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	detach := func(target string) <-chan *mcp.CallToolResult {
		done := start(func() *mcp.CallToolResult {
			return s.Detach(context.Background(), conn, ipc.ProtocolVersion, target, nil)
		})
		read(t, broker, &ipc.ReleaseReq{})
		return done
	}
	first := detach("web")
	second := detach("c3")
	requireResult(t, first, true, "superseded by a later call")
	answer := ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}
	s.DispatchReleaseResult(frame(t, answer), nil)
	requireResult(t, second, false, ipc.FormatRelease("c3", answer))

	first = attach(t, context.Background(), s, conn, broker, "one")
	attach(t, context.Background(), s, conn, broker, "two")
	requireResult(t, first, true, "attach: superseded by a later call")
}

func TestAttachGivesUpAfterTwoMinutes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSession("test")
		conn, broker := brokerPipe(t)
		began := time.Now()
		done := attach(t, context.Background(), &s, conn, broker, "c3")
		result := <-done
		if text := strings.Join(resultTexts(t, result), "\n"); text != "attach timeout" || time.Since(began) != 2*time.Minute {
			t.Fatalf("result=%q after %v, want a timeout after two minutes", text, time.Since(began))
		}
	})
}

func TestAttachCutOffByAReconnectAsksForARetry(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	done := attach(t, context.Background(), &s, conn, broker, "c3")
	s.WakePendingWithErr("broker reconnect")
	requireResult(t, done, true, "attach: cut off by a broker reconnect before the answer came — call attach again")
}

func TestAttachText(t *testing.T) {
	web := &c3types.Capabilities{Channel: "web", RichText: true}
	telegram := &c3types.Capabilities{Channel: "telegram", RichText: true}
	ok := ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "c3", ChatID: -1, Capabilities: telegram}
	if got, want := AttachText(ok, "note", "held", "telegram"), "attached to \"c3\" (chat -1, DM)\n\nnote\n\nheld"; got != want {
		t.Fatalf("text=%q, want %q", got, want)
	}
	ok.Capabilities = web
	requireText(t, AttachText(ok, "", "", "telegram"), "CHANNEL CAPABILITIES (web):")
	refused := ipc.AttachedMsg{Err: "no such topic", Capabilities: web}
	if got := AttachText(refused, "note", "", "telegram"); !strings.Contains(got, "no such topic") || strings.Contains(got, "note") || strings.Contains(got, "CAPABILITIES") {
		t.Fatalf("refusal=%q, want only its reason", got)
	}
}

// The answer can come while the caller gives up; it is the answer all the same.
func TestDetachAnswerThatBeatsTheEndOfTheWaitCounts(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := start(func() *mcp.CallToolResult { return s.Detach(ctx, conn, ipc.ProtocolVersion, "web", nil) })
	read(t, broker, &ipc.ReleaseReq{})
	caller, _ := s.takePending("release_result") // the answer is on its way
	cancel()
	time.Sleep(10 * time.Millisecond)
	answer := ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}
	caller <- ipc.ToolResultMsg{Result: map[string]any{"_release": answer}}
	requireResult(t, done, false, ipc.FormatRelease("web", answer))
}

func TestBrokerErrorFailsADetach(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	done := start(func() *mcp.CallToolResult {
		return s.Detach(context.Background(), conn, ipc.ProtocolVersion, "web", nil)
	})
	read(t, broker, &ipc.ReleaseReq{})
	s.FailPendingRouteResults("unsupported op")
	requireResult(t, done, true, "unsupported op")
}

// attachedSession holds a topic and the web chat, and would replay the topic.
func attachedSession() *Session {
	s := NewSession("test")
	s.LastAttach = &ipc.AttachReq{Op: ipc.OpAttach, Name: "c3"}
	s.SetRouteState([]ipc.RouteRef{testTopic, testWeb}, &testWeb)
	return &s
}

func TestDetachReleasesOneRoute(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	for _, answer := range []struct {
		resp   ipc.ReleaseResp
		failed bool
		want   string
		held   int
	}{
		{ipc.ReleaseResp{Op: ipc.OpReleaseResult, Err: "not held"}, true, "not held", 2},
		{ipc.ReleaseResp{Op: ipc.OpReleaseResult, OK: true, Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}, false, "", 1},
	} {
		if !answer.failed {
			answer.want = ipc.FormatRelease("web", answer.resp)
		}
		done := start(func() *mcp.CallToolResult {
			return s.Detach(context.Background(), conn, ipc.ProtocolVersion, "web", nil)
		})
		var req ipc.ReleaseReq
		if read(t, broker, &req); req.Op != ipc.OpRelease || req.Target != "web" {
			t.Fatalf("request=%+v", req)
		}
		s.DispatchReleaseResult(frame(t, answer.resp), nil)
		requireResult(t, done, answer.failed, answer.want)
		if len(s.Routes) != answer.held {
			t.Fatalf("held routes=%+v, want %d", s.Routes, answer.held)
		}
	}
}

func TestDetachReleasesEveryRoute(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	done := start(func() *mcp.CallToolResult {
		return s.Detach(context.Background(), conn, ipc.ProtocolVersion, "", func() error { return s.ReleaseAll(conn, nil) })
	})
	var req ipc.ReleaseReq
	if read(t, broker, &req); req.Op != ipc.OpRelease || req.Target != "" {
		t.Fatalf("request=%+v", req)
	}
	requireResult(t, done, false, "detached successfully")
	if len(s.Routes) != 0 || s.OutputRoute != nil || s.LastAttach != nil {
		t.Fatalf("still held: routes=%+v output=%+v replay=%+v", s.Routes, s.OutputRoute, s.LastAttach)
	}
}

// The broker still holds the routes after either failure.
func TestFailedDetachKeepsTheRoutes(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	releaseAll := func() error { return s.ReleaseAll(conn, nil) }
	if result := s.Detach(context.Background(), conn, ipc.CompatibleProtocolMax+1, "", releaseAll); !result.IsError {
		t.Fatalf("result=%+v, want a refusal at an incompatible broker", result)
	}
	_ = broker.Close()
	if result := s.Detach(context.Background(), conn, ipc.ProtocolVersion, "", releaseAll); !result.IsError {
		t.Fatalf("result=%+v, want the write error", result)
	}
	if len(s.Routes) != 2 || s.LastAttach == nil {
		t.Fatalf("routes=%+v replay=%+v, want both kept", s.Routes, s.LastAttach)
	}
}
