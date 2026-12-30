package broker

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// connectThread says hello as one thread of this test's own process, so every
// thread has the same live pid and the same folder.
func connectThread(t *testing.T, b *Broker, thread string) *ipc.Conn {
	t.Helper()
	peer, done := peerPair(t, b)
	t.Cleanup(done)
	if err := peer.WriteJSON(ipc.HelloMsg{
		Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: "/work", Thread: thread,
		Capabilities: []string{ipc.CapabilityThreads}, ProtocolVersion: ipc.ProtocolVersion,
	}); err != nil {
		t.Fatal(err)
	}
	var ack ipc.HelloAckMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpHelloAck), &ack); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityThreads) {
		t.Fatalf("the broker did not say that it keeps threads apart: %v", ack.AcceptedCapabilities)
	}
	return peer
}

func attachThread(t *testing.T, peer *ipc.Conn, req ipc.AttachReq) ipc.AttachedMsg {
	t.Helper()
	req.Op, req.CWD = ipc.OpAttach, "/work"
	if err := peer.WriteJSON(req); err != nil {
		t.Fatal(err)
	}
	var resp ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

func recoverThread(t *testing.T, peer *ipc.Conn, stableID string) ipc.RecoverSessionResp {
	t.Helper()
	if err := peer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: stableID, CWD: "/work"}); err != nil {
		t.Fatal(err)
	}
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(readOp(t, peer, ipc.OpRecoverSessionResult), &resp); err != nil {
		t.Fatal(err)
	}
	return resp
}

func holderThread(t *testing.T, b *Broker, key RouteKey) string {
	t.Helper()
	holder, ok := b.Routes.Holder(key)
	if !ok {
		t.Fatalf("nobody holds %s", routeKeyStr(key))
	}
	return holder.Thread
}

func TestSessionIdentity_AThreadIsPartOfIt(t *testing.T) {
	stub := func(thread string) *Stub {
		return &Stub{CLI: "t3", PID: 42, CWD: "/work", Thread: thread, Build: "old"}
	}
	for _, tc := range []struct {
		a, b string
		want bool
	}{{"", "", true}, {"one", "one", true}, {"one", "two", false}, {"", "one", false}, {"one", "", false}} {
		existing, candidate := stub(tc.a), stub(tc.b)
		if got := sameLogicalSession(existing, candidate); got != tc.want {
			t.Errorf("sameLogicalSession(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
		existing.SetUpgradeTargetBuild("new")
		candidate.Build = "new"
		if got := sameUpgradeSession(existing, candidate); got != tc.want {
			t.Errorf("sameUpgradeSession(%q, %q) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
		if got := existing.identity().String() == candidate.identity().String(); got != tc.want {
			t.Errorf("the counters of %q and %q are shared: %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}
	if got := stub("").identity().String(); got != "t3:42" {
		t.Errorf("a session without a thread is counted as %q; the saved upgrade notices know it as t3:42", got)
	}
	if sameLogicalSession(&Stub{Thread: "one"}, &Stub{Thread: "one"}) {
		t.Error("a thread name stood in for a missing cli and pid")
	}
}

func TestThreads_OfOneProcessKeepTheirTopicsApart(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	c3 := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}
	featureX := RouteKey{Channel: "telegram", ChatID: -200, TopicID: 412, HasTopic: true}

	one := connectThread(t, b, "one")
	if got := attachThread(t, one, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}
	// A second thread, and the same process naming no thread, say hello.
	two, unnamed := connectThread(t, b, "two"), connectThread(t, b, "")
	if got := holderThread(t, b, c3); got != "one" {
		t.Fatalf("a hello from another thread took the topic of thread one: held by %q", got)
	}
	for name, peer := range map[string]*ipc.Conn{"thread two": two, "the unnamed session": unnamed} {
		got := attachThread(t, peer, ipc.AttachReq{Name: "c3"})
		if got.OK || got.Proposal == nil || got.Proposal.Action != "force_steal" || got.Proposal.Holder.Thread != "one" {
			t.Fatalf("%s attached to thread one's topic without being asked to steal it: %+v", name, got)
		}
		if !strings.Contains(got.Err, `thread "one"`) {
			t.Errorf("the steal question does not say which thread holds the topic: %q", got.Err)
		}
	}
	if got := attachThread(t, two, ipc.AttachReq{TopicID: &featureX.TopicID, Group: "work"}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}

	// Each thread's reconnect takes back its own topic only.
	before, _ := b.Routes.Holder(featureX)
	connectThread(t, b, "two")
	if got := holderThread(t, b, c3); got != "one" {
		t.Fatalf("thread two's reconnect took thread one's topic: held by %q", got)
	}
	if holder, _ := b.Routes.Holder(featureX); holder == before || holder.Thread != "two" || !holder.IsConnected() {
		t.Fatalf("thread two's reconnect did not take back its own topic: %+v", holder)
	}
	// A confirmed steal moves the topic between threads.
	if got := attachThread(t, unnamed, ipc.AttachReq{Name: "c3", Steal: true}); !got.OK {
		t.Fatalf("steal: %+v", got)
	}
	if got := holderThread(t, b, c3); got != "" {
		t.Fatalf("after the steal the topic is held by %q", got)
	}
}

func TestThreads_RecoverOnlyTheirOwnTopic(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(true)
	ch := &fakeChannel{}
	b := brokerWithChannel(t, mf, ch)
	defer b.Shutdown()
	key := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}

	one := connectThread(t, b, "one")
	recoverThread(t, one, "one")
	if got := attachThread(t, one, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}
	// The process ends: its claims go, the record stays.
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}

	if got := recoverThread(t, connectThread(t, b, "two"), "one"); got.Recovered || got.Err == "" {
		t.Fatalf("thread two recovered with thread one's id: %+v", got)
	}
	if got := recoverThread(t, connectThread(t, b, ""), "one"); got.Recovered {
		t.Fatalf("a session that named no thread recovered thread one's topic: %+v", got)
	}
	if _, held := b.Routes.Holder(key); held {
		t.Fatal("a refused recovery claimed the topic")
	}
	if got := recoverThread(t, connectThread(t, b, "one"), "one"); !got.Recovered || got.Name != "c3" {
		t.Fatalf("thread one did not get its own topic back: %+v", got)
	}
	if got := holderThread(t, b, key); got != "one" {
		t.Fatalf("the topic is held by %q", got)
	}
	time.Sleep(50 * time.Millisecond) // it would be sent on the side
	for _, sent := range ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "Resumed") {
			t.Errorf("a start of C3 or T3 writes into the topic: %q", sent.Text)
		}
	}
}

func TestHello_ACLIThatImitatesTheFamilyOfThreadsStaysAnonymous(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(true)
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()
	one := connectThread(t, b, "one")
	recoverThread(t, one, "one")
	if got := attachThread(t, one, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}
	for _, stub := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(stub.ConnID)
		b.Stubs.Unregister(stub.ConnID)
	}

	imitator, done := peerPair(t, b)
	t.Cleanup(done)
	if err := imitator.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3#thread", PID: os.Getpid(), CWD: "/work", ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	readOp(t, imitator, ipc.OpHelloAck)
	if got := recoverThread(t, imitator, "one"); got.Recovered {
		t.Fatalf("it recovered the topic of a thread: %+v", got)
	}
	if got := attachThread(t, imitator, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("it can't attach: %+v", got)
	}
	if sa, _ := b.Mappings().LookupSessionAttachment("t3#thread", "one"); sa.Name != "c3" || sa.Detached {
		t.Errorf("it changed the record of a thread: %+v", sa)
	}
	if got := b.Mappings().SessionAttachmentsByCLI; len(got) != 1 {
		t.Errorf("it got a record: %+v", got)
	}
	if a, c := (sessionIdentity{"t3#thread", 42, ""}), (sessionIdentity{"t3#thread", 42, ""}); a.matches(c) {
		t.Error("two of its connections count as one session")
	}
	if stub := (&Stub{CLI: "t3#x", stableSessionID: "one"}); isBoardOwner(boardOwnerOf(stub), stub) {
		t.Error("a board outlives its connection")
	}
}

func TestHello_RefusesAThreadThatIsTooLong(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	connectThread(t, b, strings.Repeat("x", 200))
	peer, done := peerPair(t, b)
	t.Cleanup(done)
	if err := peer.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), Thread: strings.Repeat("x", 201)}); err != nil {
		t.Fatal(err)
	}
	if raw := string(restartFrame(t, restartFrames(t, peer))); !strings.Contains(raw, `"op":"error"`) || !strings.Contains(raw, "200 bytes") {
		t.Errorf("the refusal says %s", raw)
	}
	if got := len(b.Stubs.Snapshot()); got != 1 {
		t.Errorf("%d sessions are registered, want 1", got)
	}
}

func TestThreads_AreNeverTakenForTheSessionOfATerminal(t *testing.T) {
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mfWithTelegram(), fc)
	defer b.Shutdown()
	one := connectThread(t, b, "one")
	if got := attachThread(t, one, ipc.AttachReq{Name: "c3", Replay: true}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}

	for name, req := range map[string]ipc.PingThisSessionReq{
		"its pid":    {Op: ipc.OpPingThisSession, PID: os.Getpid()},
		"its folder": {Op: ipc.OpPingThisSession, CWD: "/work"},
	} {
		peer := connectThread(t, b, "")
		if err := peer.WriteJSON(req); err != nil {
			t.Fatal(err)
		}
		var got ipc.PingThisSessionReplyMsg
		if err := json.Unmarshal(readOp(t, peer, ipc.OpPingThisSessionReply), &got); err != nil {
			t.Fatal(err)
		}
		if got.OK {
			t.Errorf("a ping with %s posted \"this is me\" in thread one's topic: %+v", name, got)
		}
	}
	for _, reply := range fc.sendRepliesSnapshot() {
		if strings.Contains(reply.Text, "c3-ping") {
			t.Errorf("a refused ping was posted: %q", reply.Text)
		}
	}

	peer := connectThread(t, b, "")
	if err := peer.WriteJSON(ipc.ListSessionsReq{Op: ipc.OpListSessions, PID: os.Getpid()}); err != nil {
		t.Fatal(err)
	}
	var list ipc.ListSessionsReplyMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpListSessionsReply), &list); err != nil {
		t.Fatal(err)
	}
	isListed := false
	for _, entry := range list.Sessions {
		if entry.Thread != "one" {
			continue
		}
		isListed = true
		if entry.IsThisSession {
			t.Error("the session list calls thread one the calling terminal's session")
		}
	}
	if !isListed {
		t.Errorf("the session list does not name thread one: %+v", list.Sessions)
	}
}

// An agent in T3 names its thread. That one is meant then, whatever else shares its pid or its folder.
func TestThreads_ANamedOneIsTheCallersSession(t *testing.T) {
	fc := &fakeChannel{}
	b := brokerWithChannel(t, mfWithTelegram(), fc)
	defer b.Shutdown()
	featureX := int64(412)
	one, terminal := connectThread(t, b, "one"), connectThread(t, b, "")
	connectThread(t, b, "two") // these two have no chat
	connectThread(t, b, "three")
	if got := attachThread(t, one, ipc.AttachReq{Name: "c3", Replay: true}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}
	if got := attachThread(t, terminal, ipc.AttachReq{TopicID: &featureX, Group: "work", Replay: true}); !got.OK {
		t.Fatalf("attach: %+v", got)
	}

	asks := connectThread(t, b, "caller")
	answer := func(request any, want ipc.Op, reply any) {
		t.Helper()
		if err := asks.WriteJSON(request); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(readOp(t, asks, want), reply); err != nil {
			t.Fatal(err)
		}
	}
	const inTerminal, unattached = "feature-x", ""
	for name, test := range map[string]struct {
		pid          int
		cwd, thread  string
		topic, marks string // where the ping goes, and which session is marked as this one: a thread, or "-" for none
	}{
		"a thread with a chat":                     {os.Getpid(), "/work", "one", "c3", "one"},
		"it without a pid":                         {0, "/work", "one", "c3", "one"},
		"a thread without one":                     {os.Getpid(), "/work", "two", unattached, "two"},
		"another, without a pid":                   {0, "/work", "three", unattached, "three"},
		"a thread that C3 doesn't serve":           {0, "/work", "four", unattached, "-"},
		"it, with C3's own adapter below that pid": {os.Getpid(), "/elsewhere", "four", inTerminal, ""},
		"a terminal":                               {os.Getpid(), "/work", "", inTerminal, ""},
		"a terminal without a pid":                 {0, "/work", "", inTerminal, "-"},
	} {
		sent := len(fc.sendRepliesSnapshot())
		var pinged ipc.PingThisSessionReplyMsg
		answer(ipc.PingThisSessionReq{Op: ipc.OpPingThisSession, PID: test.pid, CWD: test.cwd, Thread: test.thread}, ipc.OpPingThisSessionReply, &pinged)
		if pinged.OK != (test.topic != unattached) || pinged.Topic != test.topic || !pinged.OK && !strings.Contains(pinged.Err, "this T3 thread has no chat") {
			t.Errorf("%s: the ping says %+v, want the topic %q", name, pinged, test.topic)
		}
		if test.topic == "c3" && !strings.Contains(pinged.SentText, "Thread `one`") {
			t.Errorf("%s: the ping doesn't name the thread: %q", name, pinged.SentText)
		}
		if got := len(fc.sendRepliesSnapshot()) - sent; got != len(slices.DeleteFunc([]string{test.topic}, func(topic string) bool { return topic == unattached })) {
			t.Errorf("%s: %d messages were sent", name, got)
		}

		var list ipc.ListSessionsReplyMsg
		answer(ipc.ListSessionsReq{Op: ipc.OpListSessions, PID: test.pid, CWD: test.cwd, Thread: test.thread}, ipc.OpListSessionsReply, &list)
		var marked []string
		for _, entry := range list.Sessions {
			if entry.IsThisSession {
				marked = append(marked, entry.Thread)
			}
		}
		if want := slices.DeleteFunc([]string{test.marks}, func(thread string) bool { return thread == "-" }); !slices.Equal(marked, want) {
			t.Errorf("%s: %q are marked, want %q", name, marked, want)
		}
	}
}

func TestThreads_OfOneProcessCannotSettleEachOthersCard(t *testing.T) {
	key := RouteKey{Channel: "telegram", ChatID: 42}
	b, _, _, _ := bindingBroker(t, key)
	defer b.Shutdown()
	owner := &Stub{CLI: "t3", PID: 42, CWD: "/work", Thread: "one"}
	if !b.registerPerm(&pendingPerm{requestID: "abcde", route: key, held: key, messageID: 500, owner: owner}) {
		t.Fatal("registerPerm failed")
	}
	for _, thread := range []string{"two", ""} {
		if _, got := b.Perms.takeOwned(ipc.PermissionSettledMsg{RequestID: "abcde", Outcome: "allow"}, &Stub{CLI: "t3", PID: 42, CWD: "/work", Thread: thread}); got != permTakeRefused {
			t.Errorf("thread %q closed thread one's card: %v", thread, got)
		}
	}
	// The route passed to a sibling: thread one's card authorises nothing there.
	b.Routes.ForceReleaseKey(key)
	b.Routes.Claim(key, &Stub{ConnID: 99, CLI: "t3", PID: 42, CWD: "/work", Thread: "two"})
	if recipient, ok := b.ownerRecipient(owner, key); ok {
		t.Errorf("a tap on thread one's card would reach %+v", recipient)
	}
}

func TestHelloAck_NamesThreadsOnlyToAnAdapterThatAsks(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	peer, done := peerPair(t, b)
	defer done()
	if err := peer.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "claude", PID: 1, CWD: "/work", Capabilities: []string{"session_alert:1"}}); err != nil {
		t.Fatal(err)
	}
	if raw := string(readOp(t, peer, ipc.OpHelloAck)); !strings.Contains(raw, `"accepted_capabilities":["session_alert:1"]`) || strings.Contains(raw, "thread") {
		t.Fatalf("an old adapter's ack changed: %s", raw)
	}
}

func TestThreads_AlertsAreLimitedPerThread(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	now := time.Now()
	one, two := &Stub{CLI: "t3", PID: 42, Thread: "one"}, &Stub{CLI: "t3", PID: 42, Thread: "two"}
	if !b.allowSessionAlert(one, "auth_failed", now) || !b.allowSessionAlert(two, "auth_failed", now) {
		t.Error("one thread's alert silenced another thread's")
	}
	if b.allowSessionAlert(one, "auth_failed", now) {
		t.Error("the limit no longer holds within a thread")
	}
}

// TestThreads_RecoverWithAutoAttachOnResumeFalse proves that setting
// auto_attach_on_resume: false disables automatic re-attach for standalone CLI
// sessions while still letting persistent T3 threads reclaim their attached
// topic (and multi-route set) after a broker or adapter restart — without
// bypassing explicit detach tombstones.
func TestThreads_RecoverWithAutoAttachOnResumeFalse(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(false)
	telegramConfig := mf.Channels["telegram"]
	telegramConfig.MasterUserID = 42
	mf.Channels["telegram"] = telegramConfig
	mf.Channels["web"] = mappings.ChannelConfig{Listen: "127.0.0.1:8371"}
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	ch := &fakeChannel{}
	b := brokerWithChannel(t, mf, ch)
	defer b.Shutdown()
	webCh := &webFakeChannel{fakeChannel: &fakeChannel{}, link: "https://device.example/auth#test-token"}
	b.chMu.Lock()
	b.channels["web"] = &channelRegistration{Channel: webCh}
	b.chMu.Unlock()

	c3Topic := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}
	featureX := RouteKey{Channel: "telegram", ChatID: -200, TopicID: 412, HasTopic: true}
	webRoute := RouteKey{Channel: "web", ChatID: 42}

	// 1. Attach a T3 thread to a topic + web chat, and a standalone CLI session to another topic.
	threadPeer := connectThread(t, b, "thread-1")
	recoverThread(t, threadPeer, "thread-1")
	if got := attachThread(t, threadPeer, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("thread attach topic: %+v", got)
	}
	if got := attachThread(t, threadPeer, ipc.AttachReq{Expr: "web", Add: true}); !got.OK {
		t.Fatalf("thread attach +web: %+v", got)
	}

	cliPeer, cliDone := peerPair(t, b)
	helloAck(t, cliPeer, "/work")
	if err := cliPeer.WriteJSON(ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: "cli-sess-1", CWD: "/work"}); err != nil {
		t.Fatal(err)
	}
	readOp(t, cliPeer, ipc.OpRecoverSessionResult)
	if got := attachThread(t, cliPeer, ipc.AttachReq{TopicID: &featureX.TopicID, Group: "work"}); !got.OK {
		t.Fatalf("cli attach topic: %+v", got)
	}
	cliDone()

	// Simulate broker/adapter restart: drop live claims while preserving mappings.
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}

	// 2. T3 thread reconnects with auto_attach_on_resume: false -> MUST recover both routes.
	reconnected := connectThread(t, b, "thread-1")
	threadResp := recoverThread(t, reconnected, "thread-1")
	if !threadResp.Recovered {
		t.Fatalf("T3 thread lost its topic with auto_attach_on_resume=false: %+v", threadResp)
	}
	if len(threadResp.Routes) != 2 {
		t.Fatalf("T3 thread recovered %d routes (%+v), want 2 (topic + web)", len(threadResp.Routes), threadResp.Routes)
	}
	if got := holderThread(t, b, c3Topic); got != "thread-1" {
		t.Fatalf("topic c3 held by %q, want thread-1", got)
	}
	if got := holderThread(t, b, webRoute); got != "thread-1" {
		t.Fatalf("web route held by %q, want thread-1", got)
	}

	// 3. Standalone CLI session resumes with auto_attach_on_resume: false -> MUST NOT auto-attach.
	_, cliDone2, cliResp := recoverViaPeer(t, b, "/work", "cli-sess-1")
	defer cliDone2()
	if cliResp.Recovered {
		t.Fatalf("standalone CLI session auto-attached despite auto_attach_on_resume=false: %+v", cliResp)
	}
	if _, held := b.Routes.Holder(featureX); held {
		t.Fatal("standalone CLI topic was claimed despite auto_attach_on_resume=false")
	}

	// 4. Explicit detach (release) on the T3 thread still tombstones it so a later recover does NOT restore it.
	if err := reconnected.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	// Fence on the same connection: bare OpRelease sends no reply frame, and
	// this also proves the connection's own detach barrier holds.
	if sameConn := recoverThread(t, reconnected, "thread-1"); sameConn.Recovered || len(sameConn.Routes) != 0 {
		t.Fatalf("detached T3 connection recovered routes: %+v", sameConn)
	}
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}
	afterDetach := recoverThread(t, connectThread(t, b, "thread-1"), "thread-1")
	if afterDetach.Recovered || len(afterDetach.Routes) != 0 {
		t.Fatalf("explicitly detached T3 thread recovered routes: %+v", afterDetach)
	}
	if _, held := b.Routes.Holder(c3Topic); held {
		t.Fatal("topic c3 was reclaimed after explicit T3 thread detach")
	}

	time.Sleep(50 * time.Millisecond)
	for _, sent := range ch.sendRepliesSnapshot() {
		if strings.Contains(sent.Text, "Resumed") {
			t.Errorf("T3 thread recovery posted unexpected Telegram welcome: %q", sent.Text)
		}
	}
}

// TestThreads_RecoverRefusedWithNoticeWhenHeldByLiveSessionAndAutoAttachFalse
// proves that with auto_attach_on_resume: false, a T3 thread attempting to
// recover a topic currently held by another live session is refused with an
// explanatory notice and never steals the route.
func TestThreads_RecoverRefusedWithNoticeWhenHeldByLiveSessionAndAutoAttachFalse(t *testing.T) {
	mf := mfWithTelegram()
	mf.AutoAttachOnResume = boolPtr(false)
	b := brokerWithChannel(t, mf, &fakeChannel{})
	defer b.Shutdown()
	c3Topic := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}

	// Record thread-1 on topic c3, then drop its live claims (simulating restart).
	threadOne := connectThread(t, b, "thread-1")
	recoverThread(t, threadOne, "thread-1")
	if got := attachThread(t, threadOne, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("thread-1 attach c3: %+v", got)
	}
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}

	// Another live session (thread-2) takes topic c3 while thread-1 is away.
	threadTwo := connectThread(t, b, "thread-2")
	if got := attachThread(t, threadTwo, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("thread-2 attach c3: %+v", got)
	}

	// thread-1 reconnects and recovers: must be refused with a notice and must not steal.
	reconnected := connectThread(t, b, "thread-1")
	resp := recoverThread(t, reconnected, "thread-1")
	if resp.Recovered || len(resp.Routes) != 0 {
		t.Fatalf("thread-1 stole held topic on recover: %+v", resp)
	}
	if !strings.Contains(resp.Notice, "another live session") {
		t.Fatalf("expected live-holder notice on refused T3 recovery, got %q", resp.Notice)
	}
	if got := holderThread(t, b, c3Topic); got != "thread-2" {
		t.Fatalf("topic c3 holder changed to %q, want thread-2", got)
	}
}

// TestThreads_BoardReclaimWithAutoAttachOnResumeFalse verifies board re-claim
// behavior with auto_attach_on_resume: false for both T3 threads and standalone
// CLI sessions across replay-then-recover and direct recover.
func TestThreads_BoardReclaimWithAutoAttachOnResumeFalse(t *testing.T) {
	b, _, _, boards := newBoardBroker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AutoAttachOnResume = boolPtr(false)
	})

	c3Topic := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}
	featureX := RouteKey{Channel: "telegram", ChatID: -200, TopicID: 412, HasTopic: true}

	// 1. T3 thread holds topic c3 + its own board "t3-plan".
	threadBoard := boards.mustCreate(t, "t3-plan", channel.BoardOwner{CLI: (&Stub{CLI: "t3", Thread: "thread-b1"}).sessionFamily(), SessionID: "thread-b1", CWD: "/work"})
	threadBoardRoute := RouteKey{Channel: channel.BoardChannelName, ChatID: threadBoard.Number}

	threadPeer := connectThread(t, b, "thread-b1")
	recoverThread(t, threadPeer, "thread-b1")
	if got := attachThread(t, threadPeer, ipc.AttachReq{Name: "c3"}); !got.OK {
		t.Fatalf("thread attach c3: %+v", got)
	}
	if got := attachThread(t, threadPeer, ipc.AttachReq{Expr: "+board:t3-plan"}); !got.OK {
		t.Fatalf("thread attach board: %+v", got)
	}

	// 2. Standalone CLI session holds topic feature-x + its own board "cli-plan".
	cliBoard := boards.mustCreate(t, "cli-plan", channel.BoardOwner{CLI: "claude", SessionID: "cli-b1", CWD: "/work"})
	cliBoardRoute := RouteKey{Channel: channel.BoardChannelName, ChatID: cliBoard.Number}

	cliPeer, _, cliDone := connectSession(t, b, os.Getpid()+1001, "/work", "cli-b1")
	if got := attachThread(t, cliPeer, ipc.AttachReq{TopicID: &featureX.TopicID, Group: "work"}); !got.OK {
		t.Fatalf("cli attach topic: %+v", got)
	}
	if got := attachThread(t, cliPeer, ipc.AttachReq{Expr: "+board:cli-plan"}); !got.OK {
		t.Fatalf("cli attach board: %+v", got)
	}
	cliDone()

	// Drop all live claims to simulate a broker restart.
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}

	// 3. Replay-then-recover for T3 thread: replays topic c3, then recover_session
	// must re-claim board "t3-plan" even with auto_attach_on_resume: false.
	threadReplay := connectThread(t, b, "thread-b1")
	if got := attachThread(t, threadReplay, ipc.AttachReq{Name: "c3", Replay: true}); !got.OK {
		t.Fatalf("thread replay attach c3: %+v", got)
	}
	threadResp := recoverThread(t, threadReplay, "thread-b1")
	if len(threadResp.Routes) != 2 {
		t.Fatalf("T3 thread after replay+recover holds %d routes (%+v), want 2 (topic + board)", len(threadResp.Routes), threadResp.Routes)
	}
	if got := holderThread(t, b, c3Topic); got != "thread-b1" {
		t.Fatalf("topic c3 held by %q, want thread-b1", got)
	}
	if got := holderThread(t, b, threadBoardRoute); got != "thread-b1" {
		t.Fatalf("board t3-plan held by %q, want thread-b1", got)
	}

	// 4. Replay-then-recover for standalone CLI session: replays topic feature-x,
	// then recover_session must NOT re-claim board "cli-plan" because
	// auto_attach_on_resume is false (while keeping the board in its record).
	cliReplay, cliReplayDone := peerPair(t, b)
	t.Cleanup(cliReplayDone)
	if err := cliReplay.WriteJSON(ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "claude", PID: os.Getpid() + 1002, CWD: "/work"}); err != nil {
		t.Fatal(err)
	}
	readOp(t, cliReplay, ipc.OpHelloAck)
	if got := attachThread(t, cliReplay, ipc.AttachReq{TopicID: &featureX.TopicID, Group: "work", Replay: true}); !got.OK {
		t.Fatalf("cli replay attach topic: %+v", got)
	}
	cliResp := recoverThread(t, cliReplay, "cli-b1")
	if len(cliResp.Routes) != 1 {
		t.Fatalf("standalone CLI after replay+recover holds %d routes (%+v), want 1 (board must not auto-reclaim)", len(cliResp.Routes), cliResp.Routes)
	}
	if _, held := b.Routes.Holder(cliBoardRoute); held {
		t.Fatal("standalone CLI board was auto-reclaimed despite auto_attach_on_resume=false")
	}
	sa, ok := b.Mappings().LookupSessionAttachment("claude", "cli-b1")
	if !ok || len(sa.Routes) != 2 {
		t.Fatalf("standalone CLI record lost its unheld board: ok=%v sa=%+v", ok, sa)
	}

	// 5. Multi-route replay (topic + web + board): replaying topic then web
	// must NOT overwrite the recorded board before recover_session reclaims it.
	if got := attachThread(t, threadReplay, ipc.AttachReq{Expr: "+web"}); !got.OK {
		t.Fatalf("thread attach +web: %+v", got)
	}
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}
	threadMultiReplay := connectThread(t, b, "thread-b1")
	if got := attachThread(t, threadMultiReplay, ipc.AttachReq{Name: "c3", Replay: true}); !got.OK {
		t.Fatalf("thread multi replay attach c3: %+v", got)
	}
	if got := attachThread(t, threadMultiReplay, ipc.AttachReq{Expr: "+web", Replay: true}); !got.OK {
		t.Fatalf("thread multi replay attach +web: %+v", got)
	}
	multiResp := recoverThread(t, threadMultiReplay, "thread-b1")
	if len(multiResp.Routes) != 3 {
		t.Fatalf("T3 thread after topic+web replay+recover holds %d routes (%+v), want 3 (topic + web + board)", len(multiResp.Routes), multiResp.Routes)
	}
	if got := holderThread(t, b, threadBoardRoute); got != "thread-b1" {
		t.Fatalf("board t3-plan after multi-route replay held by %q, want thread-b1", got)
	}

	// 6. Direct recover (no replay) for T3 thread also recovers all routes.
	for _, s := range b.Stubs.Snapshot() {
		b.Routes.ReleaseAllByConnID(s.ConnID)
		b.Stubs.Unregister(s.ConnID)
	}
	threadDirect := connectThread(t, b, "thread-b1")
	directResp := recoverThread(t, threadDirect, "thread-b1")
	if !directResp.Recovered || len(directResp.Routes) != 3 {
		t.Fatalf("T3 thread direct recover failed to reclaim topic + web + board: %+v", directResp)
	}
	if got := holderThread(t, b, threadBoardRoute); got != "thread-b1" {
		t.Fatalf("board t3-plan after direct recover held by %q, want thread-b1", got)
	}
}
