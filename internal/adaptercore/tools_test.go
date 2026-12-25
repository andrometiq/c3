package adaptercore

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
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
		"retranscribe": func() *mcp.CallToolResult { return s.Retranscribe(ctx, nil, "voice", 0) },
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
	requireResult(t, start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "", 0) }), true, "retranscribe: file_id is required")
	for _, answer := range []struct {
		result ipc.RetranscribeResp
		failed bool
		want   string
	}{
		{ipc.RetranscribeResp{Text: "hello"}, false, "hello"},
		{ipc.RetranscribeResp{Err: "no STT plugin registered"}, true, "no STT plugin registered"},
	} {
		done := start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "voice", 0) })
		var req ipc.RetranscribeReq
		if read(t, broker, &req); req.Op != ipc.OpRetranscribe || req.FileID != "voice" || req.MessageID != 0 {
			t.Fatalf("request=%+v", req)
		}
		answer.result.ID = req.ID
		s.DispatchRetranscribeResult(frame(t, answer.result))
		requireResult(t, done, answer.failed, answer.want)
	}
	if len(s.retranscribes) != 0 {
		t.Errorf("callers left waiting: %v", s.retranscribes)
	}
}

func TestRetranscribeWaitsPastCallTimeoutAndBoundsHang(t *testing.T) {
	t.Run("slow transcription past 120s succeeds", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewSession("test")
			conn, broker := brokerPipe(t)
			done := start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "voice", 0) })
			var req ipc.RetranscribeReq
			read(t, broker, &req)
			time.Sleep(750 * time.Second)
			s.DispatchRetranscribeResult(frame(t, ipc.RetranscribeResp{ID: req.ID, Text: "late words"}))
			requireResult(t, done, false, "late words")
		})
	})
	t.Run("hanging broker still times out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := NewSession("test")
			conn, broker := brokerPipe(t)
			began := time.Now()
			done := start(func() *mcp.CallToolResult { return s.Retranscribe(context.Background(), conn, "voice", 0) })
			read(t, broker, &ipc.RetranscribeReq{})
			result := <-done
			if text := strings.Join(resultTexts(t, result), "\n"); text != "retranscribe timeout" || time.Since(began) != retranscribeTimeout {
				t.Fatalf("result=%q after %v, want retranscribe timeout after %v", text, time.Since(began), retranscribeTimeout)
			}
		})
	})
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
	first := attach(t, context.Background(), s, conn, broker, "one")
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

// An attach whose wait for the identity ends without one is not sent.
func TestAttachWithoutAnIdentityIsNotSent(t *testing.T) {
	s := NewSession("test")
	s.ErrorPrefix = "Error: "
	for err, want := range map[error]string{
		context.Canceled:         "Error: canceled",
		context.DeadlineExceeded: "Error: canceled",
		ErrIdentityUnsettled:     "Error: " + ErrIdentityUnsettled.Error(),
	} {
		settle := func(bool) (*ipc.Conn, error) { return nil, err }
		result, failed := s.AttachTool("/work", settle, nil)(context.Background(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}})
		if failed != nil {
			t.Fatal(failed)
		}
		if text := result.Content[0].(*mcp.TextContent).Text; !result.IsError || text != want {
			t.Errorf("%v: %q (error %v), want %q", err, text, result.IsError, want)
		}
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
		return s.Detach(context.Background(), conn, ipc.ProtocolVersion, "", nil)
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
	if result := s.Detach(context.Background(), conn, ipc.CompatibleProtocolMax+1, "", nil); !result.IsError {
		t.Fatalf("result=%+v, want a refusal at an incompatible broker", result)
	}
	_ = broker.Close()
	if result := s.Detach(context.Background(), conn, ipc.ProtocolVersion, "", nil); !result.IsError {
		t.Fatalf("result=%+v, want the write error", result)
	}
	if len(s.Routes) != 2 || s.LastAttach == nil {
		t.Fatalf("routes=%+v replay=%+v, want both kept", s.Routes, s.LastAttach)
	}
}

type fetched struct {
	resp ipc.FetchQueueResp
	err  error
}

// fetch starts a fetch and returns the request that the broker got.
func fetch(t *testing.T, ctx context.Context, s *Session, conn, broker *ipc.Conn, fq ipc.FetchQueueReq) (ipc.FetchQueueReq, <-chan fetched) {
	t.Helper()
	done := make(chan fetched, 1)
	go func() {
		resp, err := s.Fetch(ctx, conn, fq)
		done <- fetched{resp, err}
	}()
	var req ipc.FetchQueueReq
	read(t, broker, &req)
	return req, done
}

func requireFetched(t *testing.T, done <-chan fetched, remaining int, texts ...string) {
	t.Helper()
	got := <-done
	var have []string
	for _, in := range got.resp.Messages {
		have = append(have, in.Text)
	}
	if got.err != nil || !reflect.DeepEqual(have, texts) || got.resp.Remaining != remaining {
		t.Fatalf("fetched %q, %d remaining (%v), want %q and %d", have, got.resp.Remaining, got.err, texts, remaining)
	}
}

func queued(route ipc.RouteRef, text string) c3types.Inbound {
	return c3types.Inbound{Channel: route.Channel, ChatID: route.ChatID, TopicID: route.TopicID, Text: text}
}

// canceledUnseen is canceled, but a select took another case.
type canceledUnseen struct{ context.Context }

func (canceledUnseen) Err() error { return context.Canceled }

func TestFetchTakesWhatItsCallerGot(t *testing.T) {
	one, two := queued(testTopic, "one"), queued(testWeb, "two")
	members := []ipc.FetchReceiptMember{{RecordID: "1", Revision: "a"}, {RecordID: "2", Revision: "b"}}
	all, now := ipc.FetchQueueReq{Ack: true, All: true, Channel: "web"}, context.Background()
	setup := func(t *testing.T) (*Session, *ipc.Conn, *ipc.Conn, func(ipc.FetchQueueReq, ipc.FetchQueueResp)) {
		s := attachedSession()
		conn, broker := brokerPipe(t)
		return s, conn, broker, func(req ipc.FetchQueueReq, resp ipc.FetchQueueResp) {
			resp.ID = req.ID
			s.DispatchFetchQueueResult(frame(t, resp))
		}
	}

	t.Run("handed over", func(t *testing.T) {
		s, conn, broker, answer := setup(t)
		var ids []string
		s.OnTaken = func(recordIDs []string, remaining int) { ids = append(recordIDs, strconv.Itoa(remaining)) }
		req, done := fetch(t, now, s, conn, broker, all)
		if req.Ack || !req.Identities || !req.All || req.Channel != "web" {
			t.Fatalf("request = %+v, want a look with identities", req)
		}
		// A second call at once waits: until the take is sent it would get the same messages.
		second := make(chan fetched, 1)
		go func() {
			resp, err := s.Fetch(now, conn, all)
			second <- fetched{resp, err}
		}()
		time.Sleep(10 * time.Millisecond)
		answer(req, ipc.FetchQueueResp{Messages: []c3types.Inbound{one, two}, Members: members, Remaining: 3})
		var take ipc.FetchTakeMsg
		if read(t, broker, &take); take.Op != ipc.OpFetchTake || !slices.Equal(take.Members, members) {
			t.Fatalf("take = %+v, want exactly %+v", take, members)
		}
		requireFetched(t, done, 3, "one", "two")
		if !slices.Equal(ids, []string{"1", "2", "3"}) {
			t.Fatalf("told %v, want the taken ids and what remains", ids)
		}
		read(t, broker, &req)
		answer(req, ipc.FetchQueueResp{})
		requireFetched(t, second, 0)
	})

	for name, end := range map[string]string{"canceled": "canceled", "timed out": "fetch_queue timeout"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, conn, broker, answer := setup(t)
				ctx, cancel := context.WithCancel(now)
				defer cancel()
				left, done := fetch(t, ctx, s, conn, broker, all)
				if end == "canceled" {
					cancel()
				}
				if got := <-done; got.err == nil || got.err.Error() != end+" — nothing was taken from the queue" {
					t.Fatalf("err = %v, want %q and that nothing was taken", got.err, end)
				}
				answer(left, ipc.FetchQueueResp{Messages: []c3types.Inbound{one}, Members: members[:1]})
				// The next frame is the next fetch: no take came before it.
				req, done := fetch(t, now, s, conn, broker, all)
				if req.Op != ipc.OpFetchQueue {
					t.Fatalf("frame = %+v, want the next fetch", req)
				}
				answer(req, ipc.FetchQueueResp{Err: "no route claimed"})
				if got := <-done; got.err == nil || got.err.Error() != "no route claimed" {
					t.Fatalf("err = %v, want the broker's", got.err)
				}
			})
		})
	}

	t.Run("canceled as the answer came", func(t *testing.T) {
		s, conn, broker, answer := setup(t)
		req, done := fetch(t, canceledUnseen{now}, s, conn, broker, all)
		answer(req, ipc.FetchQueueResp{Messages: []c3types.Inbound{one}, Members: members[:1]})
		if got := <-done; got.err == nil || got.err.Error() != "canceled — nothing was taken from the queue" {
			t.Fatalf("err = %v, want that nothing was taken", got.err)
		}
	})

	// It knows no identities, and takes what it returns.
	t.Run("older broker", func(t *testing.T) {
		s, conn, broker, answer := setup(t)
		req, done := fetch(t, now, s, conn, broker, all)
		answer(req, ipc.FetchQueueResp{Messages: []c3types.Inbound{one}})
		req = ipc.FetchQueueReq{}
		if read(t, broker, &req); !req.Ack || req.Identities || !req.All || req.Channel != "web" {
			t.Fatalf("request = %+v, want the caller's own", req)
		}
		answer(req, ipc.FetchQueueResp{Messages: []c3types.Inbound{one, two}, Remaining: 1})
		requireFetched(t, done, 1, "one", "two")

		ctx, cancel := context.WithCancel(now)
		req, done = fetch(t, ctx, s, conn, broker, all)
		answer(req, ipc.FetchQueueResp{Messages: []c3types.Inbound{one}})
		read(t, broker, &req)
		cancel()
		if got := <-done; !errors.Is(got.err, ErrMaybeTaken) {
			t.Fatalf("err = %v, want that messages may be gone", got.err)
		}
	})
}

func TestTopicsCutOffByAReconnectSaysSo(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	done := start(func() *mcp.CallToolResult { return s.Topics(context.Background(), conn) })
	read(t, broker, &ipc.ListTopicsReq{})
	s.WakePendingWithErr("broker reconnect — request canceled")
	requireResult(t, done, true, "broker reconnect — request canceled")
}

func TestCallsAtOnceGetEachItsOwnAnswer(t *testing.T) {
	s := attachedSession()
	s.BrokerVersion.Store(ipc.ProtocolVersion)
	conn, broker := brokerPipe(t)
	for range 2 {
		list := func() *mcp.CallToolResult { return s.Topics(context.Background(), conn) }
		first, second := start(list), start(list)
		for range 2 {
			read(t, broker, &ipc.ListTopicsReq{})
			s.DispatchTopicsList(frame(t, ipc.TopicsListMsg{}))
		}
		for _, done := range []<-chan *mcp.CallToolResult{first, second} {
			requireResult(t, done, false, ipc.FormatTopics(&ipc.TopicsListMsg{}))
		}
	}

	routes := map[string]ipc.RouteRef{"c3": testTopic, "web": testWeb}
	output := func(ctx context.Context, target string) <-chan *mcp.CallToolResult {
		return start(func() *mcp.CallToolResult { return s.SetOutput(ctx, conn, target) })
	}
	answer := func(target string) string {
		route := routes[target]
		resp := ipc.SetOutputRouteResp{OK: true, Output: &route}
		s.DispatchSetOutputRouteResult(frame(t, resp))
		return ipc.FormatSetOutputRoute(resp)
	}
	calls := map[string]<-chan *mcp.CallToolResult{}
	for target := range routes {
		calls[target] = output(context.Background(), target)
	}
	for range calls {
		var req ipc.SetOutputRouteReq
		read(t, broker, &req)
		requireResult(t, calls[req.Target], false, answer(req.Target))
	}

	// Two routes given up at once.
	release := func(target string) <-chan *mcp.CallToolResult {
		return start(func() *mcp.CallToolResult { return s.releaseRoute(context.Background(), conn, target) })
	}
	calls = map[string]<-chan *mcp.CallToolResult{"c3": release("c3"), "web": release("web")}
	for range calls {
		var req ipc.ReleaseReq
		read(t, broker, &req)
		resp := ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testTopic, testWeb}}
		s.DispatchReleaseResult(frame(t, resp), nil)
		requireResult(t, calls[req.Target], false, ipc.FormatRelease(req.Target, resp))
	}

	// The answer to a canceled call is not the next one's.
	ctx, cancel := context.WithCancel(context.Background())
	canceled := output(ctx, "c3")
	read(t, broker, &ipc.SetOutputRouteReq{})
	cancel()
	requireResult(t, canceled, true, "canceled")
	next := output(context.Background(), "web")
	answer("c3")
	read(t, broker, &ipc.SetOutputRouteReq{})
	requireResult(t, next, false, answer("web"))
	if s.CurrentTopicName() != ipc.FormatRouteRef(testWeb) {
		t.Fatalf("output = %q, want the web", s.CurrentTopicName())
	}
}

func TestAnswerAfterTheLimitIsNotTheNextCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := attachedSession()
		s.BrokerVersion.Store(ipc.ProtocolVersion)
		s.RouteResultTimeout = time.Second
		conn, broker := brokerPipe(t)
		output := func(target string) <-chan *mcp.CallToolResult {
			return start(func() *mcp.CallToolResult { return s.SetOutput(context.Background(), conn, target) })
		}
		first := output("c3")
		read(t, broker, &ipc.SetOutputRouteReq{})
		requireResult(t, first, true, mcptools.ErrRouteResultTimeout.Error())
		next := output("web")
		synctest.Wait()
		s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{OK: true, Output: &testTopic}))
		var req ipc.SetOutputRouteReq
		if read(t, broker, &req); req.Target != "web" {
			t.Fatalf("request = %+v, want the second one", req)
		}
		answer := ipc.SetOutputRouteResp{OK: true, Output: &testWeb}
		s.DispatchSetOutputRouteResult(frame(t, answer))
		requireResult(t, next, false, ipc.FormatSetOutputRoute(answer))
	})
}

// The broker still answers what was asked before the detach.
func TestAnswerFromBeforeADetachIsNotTheNextCallers(t *testing.T) {
	s := attachedSession()
	s.BrokerVersion.Store(ipc.ProtocolVersion)
	conn, broker := brokerPipe(t)
	output := func(ctx context.Context, target string) <-chan *mcp.CallToolResult {
		done := start(func() *mcp.CallToolResult { return s.SetOutput(ctx, conn, target) })
		read(t, broker, &ipc.SetOutputRouteReq{})
		return done
	}
	ctx, cancel := context.WithCancel(context.Background())
	first := output(ctx, "web")
	cancel()
	requireResult(t, first, true, "canceled")
	detached := start(func() *mcp.CallToolResult {
		return s.Detach(context.Background(), conn, ipc.ProtocolVersion, "", nil)
	})
	read(t, broker, &ipc.ReleaseReq{})
	requireResult(t, detached, false, "detached successfully")

	second := output(context.Background(), "c3")
	s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{OK: true, Output: &testWeb}))
	if s.OutputRoute != nil {
		t.Fatalf("output=%+v after a detach, want none", s.OutputRoute)
	}
	s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{Err: "no such held route"}))
	requireResult(t, second, true, "no such held route")
}
