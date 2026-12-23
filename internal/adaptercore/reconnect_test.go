package adaptercore

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// replay sends the held routes again and returns the attaches that the broker reads.
func replay(t *testing.T, s *Session, conn, broker *ipc.Conn, count int) []ipc.AttachReq {
	t.Helper()
	done := make(chan struct{})
	go func() { s.ReplayAttach(conn); close(done) }()
	requests := make([]ipc.AttachReq, count)
	for i := range requests {
		read(t, broker, &requests[i])
	}
	<-done
	return requests
}

func TestReplayClaimsEveryHeldRouteAndTheOutputLast(t *testing.T) {
	s := attachedSession()
	s.RememberAttach(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+web", CWD: "/work", Steal: true})
	board := ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "plan"}
	s.SetRouteState([]ipc.RouteRef{testWeb, board, testTopic}, &testWeb)
	conn, broker := brokerPipe(t)
	got := replay(t, s, conn, broker, 2)
	for i, want := range []string{"telegram", "web"} {
		if req := got[i]; req.Channel != want || !req.Add || !req.Replay || req.Steal || req.Expr != "" || req.CWD != "/work" {
			t.Errorf("replay %d=%+v, want %s added to the held routes", i, req, want)
		}
	}
	if topic := got[0]; topic.TopicID == nil || *topic.TopicID != testTopicID || topic.ChatID != testTopic.ChatID {
		t.Errorf("replay=%+v, want the topic by its id", topic)
	}
}

func TestReplayWithoutHeldRoutesSendsTheRememberedAttach(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	s.ReplayAttach(conn) // nothing to send: a write would block here
	s.RememberAttach(ipc.AttachReq{Op: ipc.OpAttach, Name: "c3"})
	if got := replay(t, &s, conn, broker, 1); got[0].Name != "c3" || got[0].Add || !got[0].Replay {
		t.Fatalf("replay=%+v, want the remembered attach", got[0])
	}
}

func TestDetachOfOneRouteForgetsTheReplayWithTheLastRoute(t *testing.T) {
	board := ipc.RouteRef{Channel: channel.BoardChannelName, Name: "plan"}
	for _, test := range []struct {
		name       string
		resp       ipc.ReleaseResp
		hostStores bool
		remembered bool
	}{
		{"nothing left", ipc.ReleaseResp{OK: true}, false, false},
		{"nothing left, stored by the host", ipc.ReleaseResp{OK: true}, true, false},
		{"a board left", ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{board}, Output: &board}, false, false},
		{"a topic left", ipc.ReleaseResp{OK: true, Routes: []ipc.RouteRef{testTopic, board}, Output: &board}, false, true},
		{"refused", ipc.ReleaseResp{Err: "not held"}, false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := attachedSession()
			var holdLocked func(ipc.ReleaseResp)
			if test.hostStores {
				holdLocked = func(resp ipc.ReleaseResp) { s.SetRouteStateLocked(resp.Routes, resp.Output) }
			}
			s.expect("release_result")
			s.DispatchReleaseResult(frame(t, test.resp), holdLocked)
			if remembered := s.LastAttach != nil; remembered != test.remembered {
				t.Errorf("remembered=%+v, want %v", s.LastAttach, test.remembered)
			}
		})
	}
}

func releaseAll(t *testing.T, s *Session, conn, broker *ipc.Conn) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- s.ReleaseAll(conn, nil) }()
	read(t, broker, &ipc.ReleaseReq{})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAnswerToAnEarlierReplayDoesNotUndoADetach(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	replay(t, s, conn, broker, 2)
	releaseAll(t, s, conn, broker)
	next := attach(t, context.Background(), s, conn, broker, "next")
	answer := func(name string) {
		s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: name}), nil)
	}
	for range 2 {
		if answer("released"); len(s.Routes) != 0 {
			t.Fatalf("held=%+v, want nothing after the detach", s.Routes)
		}
	}
	answer("next")
	requireResult(t, next, false, "next")
	if s.CurrentTopicName() != "next" {
		t.Fatalf("held=%q, want the attach that came after the detach", s.CurrentTopicName())
	}
}

func TestDetachEndsTheRouteChangesStillWaiting(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	attaching := attach(t, context.Background(), s, conn, broker, "c3")
	output := s.expect("set_output_route_result")
	releaseAll(t, s, conn, broker)
	requireResult(t, attaching, true, "attach: every route was released before the answer came")
	requireAnswered(t, output)
	s.DispatchAttached(frame(t, ipc.AttachedMsg{OK: true, Channel: "telegram", Name: "c3"}), nil)
	s.DispatchSetOutputRouteResult(frame(t, ipc.SetOutputRouteResp{OK: true, Output: &testTopic}))
	if len(s.Routes) != 0 || s.OutputRoute != nil {
		t.Fatalf("held=%+v output=%+v, want nothing after the detach", s.Routes, s.OutputRoute)
	}
}
