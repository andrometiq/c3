package adaptercore

import (
	"bytes"
	"encoding/json"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

var (
	testTopicID = int64(281)
	testTopic   = ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &testTopicID, Name: "c3"}
	testWeb     = ipc.RouteRef{Channel: "web", ChatID: 42, Name: "web"}
)

func frame(t *testing.T, msg any) []byte {
	t.Helper()
	raw, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func requireAnswered(t *testing.T, ch chan ipc.ToolResultMsg) ipc.ToolResultMsg {
	t.Helper()
	select {
	case msg := <-ch:
		return msg
	default:
		t.Fatal("the caller got no answer")
		return ipc.ToolResultMsg{}
	}
}

func TestOriginTag(t *testing.T) {
	telegram := &c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: &testTopicID}
	for _, test := range []struct {
		name   string
		routes []ipc.RouteRef
		in     *c3types.Inbound
		want   string
	}{
		{"one held route", []ipc.RouteRef{testTopic}, telegram, ""},
		{"a held topic", []ipc.RouteRef{testTopic, testWeb}, telegram, "[telegram · c3] "},
		{"another channel", []ipc.RouteRef{testTopic, testWeb}, &c3types.Inbound{Channel: "web", ChatID: 42}, "[web] "},
		{"a topic that is not held", []ipc.RouteRef{testTopic, testWeb}, &c3types.Inbound{Channel: "telegram", ChatID: -100}, "[telegram] "},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := NewSession("test")
			s.SetRouteState(test.routes, &test.routes[0])
			if got := s.OriginTag(test.in); got != test.want {
				t.Fatalf("origin tag=%q, want %q", got, test.want)
			}
		})
	}
}

// A steal is confirmed by a person, once: replayed, it would evict whoever
// holds the route by then.
func TestRememberedAttachNeverSteals(t *testing.T) {
	s := NewSession("test")
	s.RememberAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "c3", TopicID: &testTopicID, Steal: true})
	got := s.LastAttach
	if got == nil || got.Steal || got.Name != "c3" || got.TopicID == nil || *got.TopicID != testTopicID {
		t.Fatalf("remembered %+v, want the request without the steal", got)
	}
}

func TestAttachedRoutesAreHeld(t *testing.T) {
	for name, msg := range map[string]ipc.AttachedMsg{
		"a broker that reports the held set": {OK: true, Routes: []ipc.RouteRef{testTopic}, Output: &testTopic},
		"a broker that names one route":      {OK: true, Channel: "telegram", ChatID: -100, TopicID: &testTopicID, Name: "c3"},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			caller := s.expect("attached")
			s.DispatchAttached(frame(t, msg), nil)
			requireAnswered(t, caller)
			if len(s.Routes) != 1 || s.OutputRoute == nil || s.OutputRoute.Name != "c3" || s.CurrentTopicName() == "" {
				t.Fatalf("routes=%+v output=%+v topic=%q, want the topic held", s.Routes, s.OutputRoute, s.CurrentTopicName())
			}
		})
	}
}

func TestAttachAnswerIsHeldBeforeItsCallerContinues(t *testing.T) {
	s := NewSession("test")
	caller := s.expect("attached")
	var asked []bool
	hold := func(_ ipc.AttachedMsg, byCaller bool) {
		if byCaller && len(caller) != 0 {
			t.Error("the caller was answered before the routes were stored")
		}
		asked = append(asked, byCaller)
	}
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true}), hold)
	requireAnswered(t, caller)
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true}), hold) // a replay
	if len(asked) != 2 || !asked[0] || asked[1] {
		t.Fatalf("asked=%v, want the attach asked for and the replay not", asked)
	}
}

func TestRejectedReplayIsLogged(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	s := NewSession("test")
	s.SetRouteState([]ipc.RouteRef{testTopic}, &testTopic)
	s.DispatchAttached(frame(t, ipc.AttachedMsg{Err: "held elsewhere"}), nil)
	if !strings.Contains(logs.String(), "test: ") || !strings.Contains(logs.String(), "held elsewhere") || len(s.Routes) != 1 {
		t.Fatalf("log=%q routes=%+v, want the refusal logged and the routes kept", logs.String(), s.Routes)
	}
}

// A caller that gave up has told its agent so; the state must match that.
func TestLateRouteAnswersChangeNothing(t *testing.T) {
	s := NewSession("test")
	s.SetRouteState([]ipc.RouteRef{testTopic, testWeb}, &testWeb)
	s.DispatchReleaseResult(frame(t, ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}), nil)
	s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{OK: true, Output: &testTopic}))
	if len(s.Routes) != 2 || s.OutputRoute.Channel != "web" {
		t.Fatalf("routes=%+v output=%+v, want both held and web the output", s.Routes, s.OutputRoute)
	}
}

func TestRouteAnswersAreHeld(t *testing.T) {
	s := NewSession("test")
	s.SetRouteState([]ipc.RouteRef{testTopic, testWeb}, &testWeb)
	caller := s.expect("set_output_route_result")
	s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{OK: true, Output: &testTopic}))
	requireAnswered(t, caller)
	if len(s.Routes) != 2 || s.OutputRoute.Channel != "telegram" {
		t.Fatalf("routes=%+v output=%+v, want both held and the topic the output", s.Routes, s.OutputRoute)
	}
	caller = s.expect("release_result")
	s.DispatchReleaseResult(frame(t, ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testWeb}, Output: &testWeb}), nil)
	requireAnswered(t, caller)
	if len(s.Routes) != 1 || s.OutputRoute.Channel != "web" {
		t.Fatalf("routes=%+v output=%+v, want web alone", s.Routes, s.OutputRoute)
	}
}

// A broker error names no request, so it fails only the calls an older broker
// may not know.
func TestBrokerErrorFailsOnlyRouteChanges(t *testing.T) {
	s := NewSession("test")
	release, output, tool := s.expect("release_result"), s.expect("set_output_route_result"), s.expect("7")
	s.FailPendingRouteResults("unsupported op")
	for _, caller := range []chan ipc.ToolResultMsg{release, output} {
		if msg := requireAnswered(t, caller); msg.Error == nil || msg.Error.Message != "unsupported op" {
			t.Fatalf("answer=%+v, want the broker's error", msg)
		}
	}
	if len(tool) != 0 {
		t.Fatal("a tool call was failed by an error that is not its own")
	}
	s.WakePendingWithErr("broker connection lost")
	if msg := requireAnswered(t, tool); msg.Error == nil || len(s.Pending) != 0 {
		t.Fatalf("answer=%+v pending=%d, want every caller failed", msg, len(s.Pending))
	}
}

func TestTranscriptReachesItsCaller(t *testing.T) {
	s := NewSession("test")
	caller, other := make(chan ipc.RetranscribeResp, 1), make(chan ipc.RetranscribeResp, 1)
	s.Retranscribes["7"], s.Retranscribes["8"] = caller, other
	s.DispatchRetranscribeResult(frame(t, ipc.RetranscribeResp{ID: "7", Text: "hello"}))
	if len(caller) != 1 || len(other) != 0 || (<-caller).Text != "hello" {
		t.Fatal("the transcript did not reach the caller that asked for it, and only that one")
	}
}

func TestPeekCountsWithoutTaking(t *testing.T) {
	adapterSide, brokerSide := net.Pipe()
	defer adapterSide.Close()
	defer brokerSide.Close()
	s := NewSession("test")
	acked := make(chan bool, 1)
	go func() {
		raw, err := ipc.NewConn(brokerSide).ReadFrame()
		if err != nil {
			return
		}
		var req ipc.FetchQueueReq
		_ = json.Unmarshal(raw, &req)
		acked <- req.Ack
		answer, _ := json.Marshal(ipc.FetchQueueResp{ID: req.ID, Messages: make([]c3types.Inbound, 3), Remaining: 4})
		s.DispatchFetchQueueResult(answer)
	}()
	count, ok := s.PeekPendingCount(ipc.NewConn(adapterSide), 5*time.Second)
	if !ok || count != 7 || <-acked {
		t.Fatalf("count=%d ok=%v, want 7 counted and none taken", count, ok)
	}
	if _, ok := s.PeekPendingCount(nil, time.Second); ok {
		t.Fatal("a session without a broker connection claims a count")
	}
}
