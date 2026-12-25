package broker

import (
	"encoding/json"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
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
