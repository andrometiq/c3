package adaptercore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

type recovered struct {
	conn *ipc.Conn
	resp ipc.RecoverSessionResp
	err  error
}

// askRecovery asks for a recovery, whose request the broker has read on return.
func askRecovery(t *testing.T, ctx context.Context, s *Session, conn, broker *ipc.Conn, stableID string) <-chan recovered {
	t.Helper()
	done := make(chan recovered, 1)
	go func() {
		resp, err := s.AskRecovery(ctx, conn, stableID, "/work", nil)
		done <- recovered{resp: resp, err: err}
	}()
	var req ipc.RecoverSessionReq
	if read(t, broker, &req); req.Op != ipc.OpRecoverSession || req.StableSessionID != stableID || req.CWD != "/work" {
		t.Fatalf("request=%+v, want a recovery of %q", req, stableID)
	}
	return done
}

func TestRecoveryHoldsWhatItBroughtBack(t *testing.T) {
	board := ipc.RouteRef{Channel: channel.BoardChannelName, ChatID: 1, Name: "plan"}
	topicID := testTopicID
	recoveredTopic := ipc.RecoverSessionResp{
		Recovered: true, Channel: testTopic.Channel, ChatID: testTopic.ChatID, TopicID: &topicID, Name: testTopic.Name, Group: testTopic.Group,
	}
	withRoutes := recoveredTopic
	withRoutes.Routes, withRoutes.Output = []ipc.RouteRef{testWeb, testTopic}, &testTopic
	for name, tc := range map[string]struct {
		resp       ipc.RecoverSessionResp
		held       int
		output     string
		remembered bool
	}{
		"the whole set":                {withRoutes, 2, testTopic.Name, true},
		"an older broker's one route":  {recoveredTopic, 1, testTopic.Name, true},
		"a board, which has no topic":  {ipc.RecoverSessionResp{Recovered: true, Channel: board.Channel, Name: board.Name, Routes: []ipc.RouteRef{testTopic, board}, Output: &board}, 2, board.Name, false},
		"boards beside a replay":       {ipc.RecoverSessionResp{Routes: []ipc.RouteRef{testWeb, board}, Output: &testWeb}, 2, testWeb.Name, false},
		"nothing but the registration": {ipc.RecoverSessionResp{}, 1, "before", false},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			before := ipc.RouteRef{Channel: "telegram", ChatID: 1, Name: "before"}
			s.SetRouteState([]ipc.RouteRef{before}, &before)
			conn, broker := brokerPipe(t)
			done := askRecovery(t, context.Background(), &s, conn, broker, "conversation")
			s.DispatchRecovered(frame(t, tc.resp))
			if got := <-done; got.err != nil || got.resp.Recovered != tc.resp.Recovered {
				t.Fatalf("answer=%+v", got)
			}
			if len(s.Routes) != tc.held || s.OutputRoute.Name != tc.output {
				t.Errorf("held=%+v output=%+v, want %d and %q", s.Routes, s.OutputRoute, tc.held, tc.output)
			}
			if remembered := s.LastAttach != nil; remembered != tc.remembered {
				t.Errorf("remembered=%+v, want %v", s.LastAttach, tc.remembered)
			} else if remembered && (s.LastAttach.TopicID == nil || *s.LastAttach.TopicID != topicID || s.LastAttach.Name != "" || s.LastAttach.CWD != "/work") {
				t.Errorf("remembered=%+v, want the topic by its id", s.LastAttach)
			}
		})
	}
}

func TestDetachBeatsARecoveryStillOnItsWay(t *testing.T) {
	s := attachedSession()
	conn, broker := brokerPipe(t)
	done := askRecovery(t, context.Background(), s, conn, broker, "conversation")
	releaseAll(t, s, conn, broker)
	topic := ipc.RecoverSessionResp{Recovered: true, Channel: "telegram", Name: "c3", Routes: []ipc.RouteRef{testTopic}, Output: &testTopic}
	s.DispatchRecovered(frame(t, topic))
	if got := <-done; got.err != nil || got.resp.Recovered {
		t.Fatalf("answer=%+v, want a registration that brought nothing back", got)
	}
	if len(s.Routes) != 0 || s.LastAttach != nil {
		t.Fatalf("held=%+v remembered=%+v after a detach", s.Routes, s.LastAttach)
	}
	done = askRecovery(t, context.Background(), s, conn, broker, "conversation")
	s.DispatchRecovered(frame(t, topic))
	if got := <-done; !got.resp.Recovered || len(s.Routes) != 1 {
		t.Fatalf("answer=%+v held=%+v, want what a recovery after the detach brought back", got, s.Routes)
	}
}

func TestLateAnswerToARecoveryCountsButIsNotTheNextOnes(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	ctx, cancel := context.WithCancel(context.Background())
	left := askRecovery(t, ctx, &s, conn, broker, "first")
	cancel()
	if got := <-left; !errors.Is(got.err, context.Canceled) {
		t.Fatalf("canceled recovery: %+v", got)
	}
	next := askRecovery(t, context.Background(), &s, conn, broker, "second")
	s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{Recovered: true, Channel: "web", Routes: []ipc.RouteRef{testWeb}, Output: &testWeb}))
	if s.CurrentTopicName() == "" {
		t.Error("a route that the broker holds for the session is unknown to it")
	}
	select {
	case got := <-next:
		t.Fatalf("the first answer ended the second recovery: %+v", got)
	default:
	}
	s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{Err: "refused"}))
	if got := <-next; got.err == nil {
		t.Fatalf("answer=%+v, want the refusal", got)
	}
}

func TestRecoveryEndsWithItsConnection(t *testing.T) {
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	done := askRecovery(t, context.Background(), &s, conn, broker, "conversation")
	s.WakePendingWithErr("connection lost")
	select {
	case got := <-done:
		if got.err == nil || errors.Is(got.err, ErrRecoverNotSent) {
			t.Fatalf("lost recovery: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a recovery still waits for the answer of a lost connection")
	}
	_ = conn.Close()
	for _, conn := range []*ipc.Conn{nil, conn} {
		if _, err := s.AskRecovery(context.Background(), conn, "conversation", "/work", nil); !errors.Is(err, ErrRecoverNotSent) {
			t.Errorf("recovery without a connection: %v", err)
		}
	}
}

func TestRecoveryGivesUpAfterEightSeconds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewSession("test")
		conn, broker := brokerPipe(t)
		start := time.Now()
		done := askRecovery(t, context.Background(), &s, conn, broker, "conversation")
		if got := <-done; !errors.Is(got.err, ErrRecoverTimeout) || time.Since(start) != 8*time.Second {
			t.Fatalf("recovery ended after %v: %+v", time.Since(start), got)
		}
	})
}

// awaitingIdentity starts an attach's wait for the identity, and returns once it waits.
func awaitingIdentity(ctx context.Context, s *Session, bare bool) <-chan recovered {
	s.RecoverStarted.Store(true)
	done := make(chan recovered, 1)
	go func() {
		conn, err := s.AwaitIdentity(ctx, bare)
		done <- recovered{conn: conn, err: err}
	}()
	synctest.Wait()
	return done
}

func openSession(t *testing.T) (*Session, *ipc.Conn, *ipc.Conn) {
	t.Helper()
	s := NewSession("test")
	conn, broker := brokerPipe(t)
	s.PublishConn(conn)
	s.OpenConn(conn)
	return &s, conn, broker
}

func TestAttachWaitsUntilTheBrokerKnowsTheConversation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, conn, broker := openSession(t)
		if got, err := s.AwaitIdentity(t.Context(), true); got != conn || err != nil {
			t.Fatalf("a session with no conversation waited: %p, %v", got, err)
		}
		bare, named := awaitingIdentity(t.Context(), s, true), awaitingIdentity(t.Context(), s, false)
		gaveUp, cancel := context.WithCancel(t.Context())
		canceled := awaitingIdentity(gaveUp, s, false)
		cancel()
		if got := <-canceled; !errors.Is(got.err, context.Canceled) {
			t.Errorf("canceled wait=%+v", got)
		}
		start := time.Now()
		if got := <-bare; !errors.Is(got.err, ErrIdentityUnsettled) || time.Since(start) != 10*time.Second {
			t.Errorf("bare attach after %v: %+v, want a refusal after ten seconds", time.Since(start), got)
		}
		time.Sleep(time.Minute)
		if len(named) != 0 {
			t.Fatal("an attach with a target overtook the recovery")
		}
		go s.Recover(t.Context(), s.CurrentEpoch(), "conversation", "/work")
		read(t, broker, &ipc.RecoverSessionReq{})
		synctest.Wait()
		if len(named) != 0 {
			t.Fatal("the attach went out once the question was asked, not once it was answered")
		}
		s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{}))
		if got := <-named; got.conn != conn || got.err != nil {
			t.Fatalf("attach after the answer: %+v, want the connection that was told", got)
		}
	})
}

func TestIdentityWaitMovesToTheNextConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, broker := openSession(t)
		waiting := awaitingIdentity(t.Context(), s, false)
		old := s.CurrentEpoch()
		asked := make(chan struct{})
		go func() { defer close(asked); s.Recover(t.Context(), old, "conversation", "/work") }()
		read(t, broker, &ipc.RecoverSessionReq{})

		next, nextBroker := brokerPipe(t)
		s.PublishConn(next)
		synctest.Wait()
		if _, ok := s.Recover(t.Context(), s.CurrentEpoch(), "conversation", "/work"); ok || s.CurrentEpoch().Asked.Load() {
			t.Fatal("a recovery went out before the hello was answered")
		}
		s.OpenConn(next)
		s.WakePendingWithErr("reconnect")
		<-asked
		synctest.Wait()
		select {
		case <-s.CurrentEpoch().Gate:
			t.Fatal("the end of the old recovery answered for the new connection")
		default:
		}
		if len(waiting) != 0 {
			t.Fatal("the attach took the new connection before the broker knew the conversation")
		}
		go s.Recover(t.Context(), s.CurrentEpoch(), "conversation", "/work")
		read(t, nextBroker, &ipc.RecoverSessionReq{})
		s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{}))
		if got := <-waiting; got.conn != next || got.err != nil {
			t.Fatalf("attach=%+v, want the new connection", got)
		}
	})
}

func TestIdentityWaitEndsWhenTheConnectionIsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _, _ := openSession(t)
		waiting := awaitingIdentity(t.Context(), s, false)
		s.DropConn()
		if got := <-waiting; got.conn != nil || got.err != nil {
			t.Fatalf("attach=%+v, want no connection", got)
		}
	})
}

func TestConversationIsRegisteredOncePerConnection(t *testing.T) {
	s, conn, broker := openSession(t)
	epoch := s.CurrentEpoch()
	type outcome struct {
		resp ipc.RecoverSessionResp
		ok   bool
	}
	done := make(chan outcome, 1)
	go func() {
		resp, ok := s.Recover(context.Background(), epoch, "conversation", "/work")
		done <- outcome{resp, ok}
	}()
	read(t, broker, &ipc.RecoverSessionReq{})
	for _, stableID := range []string{"conversation", ""} { // a second request would block on the pipe
		if _, ok := s.Recover(context.Background(), epoch, stableID, "/work"); ok {
			t.Fatal("a second caller reported the recovery as its own")
		}
	}
	select {
	case <-epoch.Gate:
		t.Fatal("a second caller answered for the first")
	default:
	}
	s.DispatchRecovered(frame(t, ipc.RecoverSessionResp{Recovered: true, Channel: "telegram", Name: "c3"}))
	if got := <-done; !got.ok || got.resp.Name != "c3" {
		t.Fatalf("recovery=%+v, want c3", got)
	}
	<-epoch.Gate

	s.PublishConn(conn)
	s.OpenConn(conn)
	go s.Recover(context.Background(), s.CurrentEpoch(), "conversation", "/work")
	read(t, broker, &ipc.RecoverSessionReq{}) // the next connection is told again
}

func TestUnsentRecoverySettlesAndMayBeTriedAgain(t *testing.T) {
	s, conn, _ := openSession(t)
	epoch := s.CurrentEpoch()
	_ = conn.Close()
	if _, ok := s.Recover(context.Background(), epoch, "conversation", "/work"); ok || epoch.Asked.Load() {
		t.Fatal("a recovery that never went out counts as asked")
	}
	select {
	case <-epoch.Gate:
	default:
		t.Fatal("every attach would wait for a recovery that nobody makes")
	}
}

func TestRecoverNotice(t *testing.T) {
	const lead, tail = "attached to %q.", "Read them."
	if got := RenderRecoverNotice(ipc.RecoverSessionResp{QueuedCount: 2}, lead, tail); got != "" {
		t.Errorf("notice without a topic: %q", got)
	}
	if got, want := RenderRecoverNotice(ipc.RecoverSessionResp{Name: "c3"}, lead, tail), `attached to "c3". Read them.`; got != want {
		t.Errorf("notice=%q, want %q", got, want)
	}
	got := RenderRecoverNotice(ipc.RecoverSessionResp{Name: "c3", QueuedCount: 2, QueuedSummary: []ipc.QueuedItem{
		{MessageID: 1, Sender: "@a", Kind: "text", Preview: "hi"}, {MessageID: 2, Sender: "@b", Kind: "photo"},
	}}, lead, tail)
	requireText(t, got, `attached to "c3". ~2 messages held`, "fetch_queue", "[1] @a text: hi", "[2] @b photo: (photo)")
	if one := RenderRecoverNotice(ipc.RecoverSessionResp{Name: "c3", QueuedCount: 1}, lead, tail); !strings.Contains(one, "~1 message held") {
		t.Errorf("notice=%q", one)
	}
	// Item 9: when recovery was skipped for a known reason, surface that sentence.
	const skip = `Previous topic "c3" was not re-attached because auto-attach on resume is off.`
	if got := RenderRecoverNotice(ipc.RecoverSessionResp{Notice: skip}, lead, tail); got != skip {
		t.Errorf("skip notice=%q, want %q", got, skip)
	}
}

func TestSessionRenderRecoverNotice_IncludesWebTextRules(t *testing.T) {
	webCaps := &c3types.Capabilities{
		Channel: "web", RichText: true,
		Formats: []string{"**bold**", "`code`", "---"},
	}
	tgCaps := &c3types.Capabilities{Channel: "telegram", RichText: true}
	s := NewSession("test")
	s.InstructionsChannel = "telegram"

	webNotice := s.RenderRecoverNotice(ipc.RecoverSessionResp{
		Recovered: true, Channel: "web", Name: "web", ChannelCaps: map[string]*c3types.Capabilities{"web": webCaps},
	}, "C3: auto-attached to %q (resumed session).", "Ready.")
	wantGuidance := AttachText(ipc.AttachedMsg{OK: true, Channel: "web", Name: "web", Capabilities: webCaps}, "", "", "telegram")
	// Extract the exact CHANNEL CAPABILITIES block AttachText emits so we prove
	// there is no drift or second copy.
	idx := strings.Index(wantGuidance, "CHANNEL CAPABILITIES (web):")
	if idx < 0 {
		t.Fatalf("AttachText did not emit web guidance: %q", wantGuidance)
	}
	if !strings.Contains(webNotice, wantGuidance[idx:]) {
		t.Fatalf("web resume notice missing web guidance:\n got: %q\nwant substring: %q", webNotice, wantGuidance[idx:])
	}

	tgNotice := s.RenderRecoverNotice(ipc.RecoverSessionResp{
		Recovered: true, Channel: "telegram", Name: "c3", ChannelCaps: map[string]*c3types.Capabilities{"telegram": tgCaps},
	}, "C3: auto-attached to %q (resumed session).", "Ready.")
	if strings.Contains(tgNotice, "CHANNEL CAPABILITIES") {
		t.Fatalf("telegram resume must not repeat instructions channel guidance: %q", tgNotice)
	}
}
