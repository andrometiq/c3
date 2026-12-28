package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

// fakeProc builds <root>/<pid>/fd with one symlink per target, the shape
// presenceConversationID reads from /proc. Targets need not exist.
func fakeProc(t *testing.T, root string, pid int, targets ...string) {
	t.Helper()
	fd := filepath.Join(root, strconv.Itoa(pid), "fd")
	if err := os.RemoveAll(fd); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(fd, 0o755); err != nil {
		t.Fatal(err)
	}
	info := filepath.Join(root, strconv.Itoa(pid), "fdinfo")
	if err := os.RemoveAll(info); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(info, 0o755); err != nil {
		t.Fatal(err)
	}
	// A target ending in "|open" is open without a lock; every other .lock
	// target is held, as agy holds its own conversation's presence lock.
	for i, target := range targets {
		target, openOnly := strings.CutSuffix(target, "|open")
		name := strconv.Itoa(i + 3)
		if err := os.Symlink(target, filepath.Join(fd, name)); err != nil {
			t.Fatal(err)
		}
		fdinfo := "pos:\t0\nflags:\t02100002\n"
		if strings.HasSuffix(target, ".lock") && !openOnly {
			fdinfo += "lock:\t1: FLOCK  ADVISORY  WRITE 4242 00:25:1 0 EOF\n"
		}
		if err := os.WriteFile(filepath.Join(info, name), []byte(fdinfo), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

const presenceDir = "/home/u/.gemini/antigravity-cli/presence/"

func TestPresenceConversationID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("procfs symlink test")
	}
	root := t.TempDir()
	cases := []struct {
		name    string
		targets []string
		want    string
	}{
		{"one presence lock among other files", []string{
			"/dev/null",
			"/home/u/.gemini/antigravity-cli/conversations/conv-a.db",
			presenceDir + "conv-a.lock",
			"socket:[12345]",
		}, "conv-a"},
		{"same lock on two descriptors", []string{presenceDir + "conv-a.lock", presenceDir + "conv-a.lock"}, "conv-a"},
		{"locks for two conversations are ambiguous", []string{presenceDir + "conv-a.lock", presenceDir + "conv-b.lock"}, ""},
		{"no presence lock", []string{"/home/u/.gemini/antigravity-cli/conversations/conv-a.db"}, ""},
		{"a presence dir outside Antigravity's data", []string{"/tmp/other/presence/conv-a.lock"}, ""},
		{"unsafe conversation id", []string{presenceDir + "-rf.lock"}, ""},
		{"not a lock file", []string{presenceDir + "conv-a.db"}, ""},
		{"IDE data dir", []string{"/home/u/.gemini/antigravity/presence/conv-i.lock"}, "conv-i"},
		{"a presence file open but not locked", []string{presenceDir + "conv-a.lock|open"}, ""},
		{"another conversation's lock only opened beside the held one", []string{presenceDir + "conv-o.lock|open", presenceDir + "conv-a.lock"}, "conv-a"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pid := 1000 + i
			fakeProc(t, root, pid, tc.targets...)
			if got := presenceConversationID(root, pid); got != tc.want {
				t.Fatalf("presenceConversationID = %q, want %q", got, tc.want)
			}
		})
	}
	if got := presenceConversationID(root, 99999); got != "" {
		t.Fatalf("missing process: got %q, want empty", got)
	}
	if got := presenceConversationID(root, 1); got != "" {
		t.Fatalf("init as owner: got %q, want empty", got)
	}
}

type lateLearnBroker struct {
	*adaptertest.PipeBroker
}

// newLateLearnAdapter is an adapter that started with no conversation id (agy
// before /resume), past startup, on a ready broker connection whose frames the
// returned lateLearnBroker reads.
func newLateLearnAdapter(t *testing.T) (*adapter, *lateLearnBroker, context.CancelFunc) {
	t.Helper()
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("C3_AGY_CWD", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir()) // no real agy-owner handoff leaks in
	prevRoot := procRoot
	procRoot = t.TempDir() // no presence lock unless a test writes one
	t.Cleanup(func() { procRoot = prevRoot })

	a := newAdapter()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a.runCtx = ctx

	adapterSide, brokerSide := net.Pipe()
	t.Cleanup(func() { _ = adapterSide.Close(); _ = brokerSide.Close() })
	conn := ipc.NewConn(adapterSide)
	a.PublishConn(conn)
	commitHello(a, conn, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})

	b := &lateLearnBroker{adaptertest.NewPipeBrokerPeer(ipc.NewConn(brokerSide))}

	a.trySessionRecover(ctx) // no id yet: skipped, exactly as after `agy`
	a.learnRecoverArmed.Store(true)
	return a, b, cancel
}

// nextRecover returns the stable id of the next recover_session frame.
func (b *lateLearnBroker) nextRecover(t *testing.T, d time.Duration) (string, bool) {
	t.Helper()
	select {
	case raw := <-b.Frames:
		var req ipc.RecoverSessionReq
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Fatalf("unparseable frame %s: %v", raw, err)
		}
		if req.Op != ipc.OpRecoverSession {
			t.Fatalf("frame op = %q, want %q", req.Op, ipc.OpRecoverSession)
		}
		return req.StableSessionID, true
	case <-time.After(d):
		return "", false
	}
}

// The reopen bug: `agy`, then `/resume`. The adapter started with no
// conversation, so startup skipped recovery; learning the id later must run it,
// or the topic is never re-claimed and the phone's messages reach nobody.
func TestLateLearnedConversationReclaimsItsTopic(t *testing.T) {
	a, b, _ := newLateLearnAdapter(t)
	if _, ok := b.nextRecover(t, 100*time.Millisecond); ok {
		t.Fatal("startup with no conversation id must not send recover_session")
	}

	a.updateConversationMeta("conv-late", "")
	sid, ok := b.nextRecover(t, time.Second)
	if !ok || sid != "conv-late" {
		t.Fatalf("recover_session after the id was learned = (%q, %v), want conv-late", sid, ok)
	}

	topic := int64(20070)
	raw, _ := json.Marshal(ipc.RecoverSessionResp{
		Op: ipc.OpRecoverSessionResult, Recovered: true, Name: "agy-topic",
		Channel: "telegram", ChatID: -100, TopicID: &topic,
		Routes: []ipc.RouteRef{{Channel: "telegram", ChatID: -100, TopicID: &topic, Name: "agy-topic"}},
	})
	a.DispatchRecovered(raw)
	deadline := time.Now().Add(time.Second)
	for !a.holdsRoute() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !a.holdsRoute() {
		t.Fatal("recovered topic was not adopted as this session's route")
	}

	// The same id again is not a new identity: no second registration.
	a.updateConversationMeta("conv-late", "")
	if _, ok := b.nextRecover(t, 100*time.Millisecond); ok {
		t.Fatal("re-learning the same conversation sent a second recover_session")
	}
}

// Before startup's own recovery has run, a learned id is left to it (no
// duplicate registration racing trySessionRecover).
func TestLateLearnWaitsForStartup(t *testing.T) {
	a, b, _ := newLateLearnAdapter(t)
	a.learnRecoverArmed.Store(false)
	a.updateConversationMeta("conv-early", "")
	if _, ok := b.nextRecover(t, 100*time.Millisecond); ok {
		t.Fatal("an id learned before startup finished fired its own recovery")
	}
}

// `register` from the agent's shell is also a way the id arrives late.
func TestRegisterOfFirstConversationReclaimsItsTopic(t *testing.T) {
	a, b, _ := newLateLearnAdapter(t)
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	resp := a.applyPushRegistration(context.Background(), pushRegisterReq{
		Op: "register", LSAddress: "127.0.0.1:1", CSRFToken: "tok", ConversationID: "conv-reg",
	})
	if !resp.OK {
		t.Fatalf("register refused: %s", resp.Error)
	}
	sid, ok := b.nextRecover(t, time.Second)
	if !ok || sid != "conv-reg" {
		t.Fatalf("recover_session after register = (%q, %v), want conv-reg", sid, ok)
	}
}

// The watcher follows the parent's presence lock: the first conversation it
// sees is recovered, and a later /resume to another is a switch.
func TestPresenceWatchLoopFollowsResume(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("presence locks are read from /proc")
	}
	a, b, cancel := newLateLearnAdapter(t)
	prevInterval := presencePollInterval
	presencePollInterval = 10 * time.Millisecond
	t.Cleanup(func() { presencePollInterval = prevInterval })

	fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-p.lock")
	go a.presenceWatchLoop(a.runCtx)
	defer cancel()

	sid, ok := b.nextRecover(t, 2*time.Second)
	if !ok || sid != "conv-p" {
		t.Fatalf("recover_session for the open conversation = (%q, %v), want conv-p", sid, ok)
	}
	adaptertest.AnswerRecover(t, &a.Session)

	fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-q.lock")
	sid, ok = b.nextRecover(t, 2*time.Second)
	if !ok || sid != "conv-q" {
		t.Fatalf("recover_session after /resume to another conversation = (%q, %v), want conv-q", sid, ok)
	}
}

// On the first turn after the broker re-attached a session on its own, with no
// live push, the hook tells the agent once to run register. An attach the
// agent made itself gets no nudge: the attach result already says so.
func TestPopUINudgesRegisterOnceWhenAttachedWithoutPush(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	prevRoot := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = prevRoot })

	// popNotes runs pop_ui as a hook that showed what it got.
	popNotes := func(a *adapter) []string {
		resp, claim := a.handlePopUI(context.Background(), pushRegisterReq{Op: "pop_ui"})
		a.settleUIClaim(claim, true)
		return resp.SystemNotes
	}
	a := newAdapter()
	if got := popNotes(a); len(got) != 0 {
		t.Fatalf("unattached session got notes %q", got)
	}

	topic := int64(7)
	a.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -1, TopicID: &topic, Name: "t"}}, nil)
	if got := popNotes(a); len(got) != 0 {
		t.Fatalf("explicit attach got notes %q", got)
	}
	a.pushRecoverNotice(ipc.RecoverSessionResp{Recovered: true, Name: "t"})
	got := popNotes(a)
	if len(got) != 1 || !strings.Contains(got[0], "c3-agy-adapter register") {
		t.Fatalf("attached session without push: notes = %q, want the register nudge", got)
	}
	if again := popNotes(a); len(again) != 0 {
		t.Fatalf("nudge repeated: %q", again)
	}

	armed := newAdapter()
	armed.SetRouteState([]ipc.RouteRef{{Channel: "telegram", ChatID: -1, TopicID: &topic, Name: "t"}}, nil)
	armed.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	armed.push = pushEndpoint{lsAddress: "127.0.0.1:1", csrfToken: "tok", conversationID: "c"}
	armed.registerNudgePending.Store(true)
	if got := popNotes(armed); len(got) != 0 {
		t.Fatalf("session with live push got notes %q", got)
	}
}

// The hook renders system notes as system steps, ahead of any message.
func TestPreInvocationHookRendersSystemNotes(t *testing.T) {
	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "agy-push-notes.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 4096)
		_, _ = c.Read(buf)
		out, _ := json.Marshal(pushRegisterResp{OK: true, SystemNotes: []string{"note-1"}, Messages: []string{"hi"}})
		_, _ = c.Write(append(out, '\n'))
	}()

	var stdout strings.Builder
	runPreInvocationHook(strings.NewReader(`{"conversationId":"c","rootConversationId":"c"}`), &stdout)
	var parsed agyPreInvocationOut
	if err := json.Unmarshal([]byte(stdout.String()), &parsed); err != nil {
		t.Fatalf("hook stdout %q: %v", stdout.String(), err)
	}
	if len(parsed.InjectSteps) != 2 || parsed.InjectSteps[0].SystemMessage == nil ||
		parsed.InjectSteps[0].SystemMessage.SystemMessage != "note-1" || parsed.InjectSteps[1].UserMessage != "hi" {
		t.Fatalf("inject steps = %+v, want the note then the message", parsed.InjectSteps)
	}
}

// An id that reached the adapter while startup was still deciding (startup saw
// none) is recovered once startup arms late learning.
func TestArmLateLearnRecoversAnIDLearnedDuringStartup(t *testing.T) {
	a, b, _ := newLateLearnAdapter(t)
	a.learnRecoverArmed.Store(false)
	a.updateConversationMeta("conv-during-startup", "")
	if _, ok := b.nextRecover(t, 100*time.Millisecond); ok {
		t.Fatal("recovered before arming")
	}
	a.armLateLearnRecovery()
	sid, ok := b.nextRecover(t, time.Second)
	if !ok || sid != "conv-during-startup" {
		t.Fatalf("recover_session after arming = (%q, %v), want conv-during-startup", sid, ok)
	}
}

// A register nudge belongs to the recovery that set it. Switching to another
// conversation drops it, so an explicit attach there is not told "it was
// reopened"; a recovery of the new conversation sets it again.
func TestConversationSwitchDropsTheRegisterNudge(t *testing.T) {
	a, b, _ := newLateLearnAdapter(t)
	a.updateConversationMeta("conv-a", "")
	if _, ok := b.nextRecover(t, time.Second); !ok {
		t.Fatal("no recovery for conv-a")
	}
	adaptertest.AnswerRecover(t, &a.Session)
	a.registerNudgePending.Store(true) // recovered in conv-a, no turn yet

	a.updateConversationMeta("conv-b", "") // /resume to conv-b
	if a.registerNudgePending.Load() {
		t.Fatal("register nudge survived the switch to another conversation")
	}
	if sid, ok := b.nextRecover(t, time.Second); !ok || sid != "conv-b" {
		t.Fatalf("switch recovery = (%q, %v), want conv-b", sid, ok)
	}
	topic := int64(9)
	raw, _ := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: true, Name: "b",
		Routes: []ipc.RouteRef{{Channel: "telegram", ChatID: -1, TopicID: &topic, Name: "b"}}})
	a.DispatchRecovered(raw)
	if !a.registerNudgePending.Load() {
		t.Fatal("recovery of the new conversation did not set the register nudge")
	}
}

// A recovery answer that arrives after the recovery's own wait gave up still
// installs the routes, and must then also set the register nudge.
func TestLateRecoveryAnswerSetsTheRegisterNudge(t *testing.T) {
	a := recoverAndLeave(t, "conv", func(*adapter) {})
	topic := int64(7)
	raw, _ := json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: true, Name: "t",
		Routes: []ipc.RouteRef{{Channel: "telegram", ChatID: -1, TopicID: &topic, Name: "t"}}})
	a.DispatchRecovered(raw) // nobody waiting any more
	if !a.holdsRoute() || !a.registerNudgePending.Load() {
		t.Fatalf("late recovery: holdsRoute=%v nudge=%v, want both", a.holdsRoute(), a.registerNudgePending.Load())
	}
	b := recoverAndLeave(t, "conv", func(*adapter) {})
	raw, _ = json.Marshal(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: false})
	b.DispatchRecovered(raw)
	if b.registerNudgePending.Load() {
		t.Fatal("an unrecovered answer set the register nudge")
	}
}

// A presence id seen by a single poll is not acted on: the fd and its lock are
// read separately, and a brief probe lock is a held lock for that moment. Two
// consecutive polls must agree.
func TestPresenceWatchLoopNeedsTwoPollsToAgree(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("presence locks are read from /proc")
	}
	a, b, cancel := newLateLearnAdapter(t)
	defer cancel()
	prevInterval := presencePollInterval
	presencePollInterval = 200 * time.Millisecond
	t.Cleanup(func() { presencePollInterval = prevInterval })

	fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-blip.lock")
	go a.presenceWatchLoop(a.runCtx)
	time.Sleep(50 * time.Millisecond) // the first poll sees the blip
	fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-real.lock")

	sid, ok := b.nextRecover(t, 2*time.Second)
	if !ok || sid != "conv-real" {
		t.Fatalf("recover_session = (%q, %v), want conv-real (never the one-poll blip)", sid, ok)
	}
}

func TestProcessCWDAndAdapterCWD(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("procfs symlink test")
	}
	root := t.TempDir()
	ws := t.TempDir()

	// 1. Valid agy parent with absolute directory cwd symlink.
	agyDir := filepath.Join(root, "4242")
	if err := os.MkdirAll(agyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(agyDir, "comm"), []byte("agy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(ws, filepath.Join(agyDir, "cwd")); err != nil {
		t.Fatal(err)
	}
	if got := processCWD(root, 4242); got != ws {
		t.Fatalf("processCWD(agy) = %q, want %q", got, ws)
	}

	// 2. Non-agy parent (e.g. go test runner) is ignored so tests keep os.Getwd().
	goDir := filepath.Join(root, "4243")
	if err := os.MkdirAll(goDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(goDir, "comm"), []byte("go\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(ws, filepath.Join(goDir, "cwd")); err != nil {
		t.Fatal(err)
	}
	if got := processCWD(root, 4243); got != "" {
		t.Fatalf("processCWD(non-agy) = %q, want empty", got)
	}

	// 3. Agy parent via cmdline when comm is absent, pointing to a missing dir -> "".
	missingDir := filepath.Join(root, "4244")
	if err := os.MkdirAll(missingDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(missingDir, "cmdline"), []byte("/home/u/.local/bin/agy\x00"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(ws, "does-not-exist"), filepath.Join(missingDir, "cwd")); err != nil {
		t.Fatal(err)
	}
	if got := processCWD(root, 4244); got != "" {
		t.Fatalf("processCWD(missing target) = %q, want empty", got)
	}

	// 4. adapterCWD prefers C3_AGY_CWD, then ownerProcessCWD, then os.Getwd().
	prevRoot := procRoot
	prevParent := startupParentPID
	prevCur := currentParentPID
	procRoot = root
	startupParentPID = 4242
	currentParentPID = func() int { return 4242 }
	t.Cleanup(func() {
		procRoot = prevRoot
		startupParentPID = prevParent
		currentParentPID = prevCur
	})

	t.Setenv("C3_AGY_CWD", "")
	if runtime.GOOS == "linux" {
		if got := adapterCWD(); got != ws {
			t.Fatalf("adapterCWD() with agy parent = %q, want %q", got, ws)
		}
	} else {
		wantWD, _ := os.Getwd()
		if got := adapterCWD(); got != wantWD {
			t.Fatalf("adapterCWD() on non-Linux = %q, want os.Getwd() %q", got, wantWD)
		}
	}
	override := t.TempDir()
	t.Setenv("C3_AGY_CWD", override)
	if got := adapterCWD(); got != override {
		t.Fatalf("adapterCWD() with C3_AGY_CWD = %q, want %q", got, override)
	}
}

func TestParseLsofCWDAndIsAgyProcessName(t *testing.T) {
	if runtime.GOOS != "windows" {
		sample := []byte("p100\nfcwd\nn/other/dir\np4242\nf3\nn/dev/null\nfcwd\nn/work/project\n")
		if got := parseLsofCWD(sample, 4242); got != "/work/project" {
			t.Fatalf("parseLsofCWD = %q, want /work/project", got)
		}
		if got := parseLsofCWD([]byte("p4242\nfcwd\nnrelative/path\n"), 4242); got != "" {
			t.Fatalf("parseLsofCWD accepted relative path: %q", got)
		}
		if got := parseLsofCWD([]byte("p9999\nfcwd\nn/work/other\n"), 4242); got != "" {
			t.Fatalf("parseLsofCWD matched wrong pid: %q", got)
		}
	}
	for _, match := range []string{"agy", "/usr/local/bin/agy", "antigravity", "antigravity-cli", `C:\bin\agy.exe`, `ANTIGRAVITY.EXE`} {
		if !isAgyProcessName(match) {
			t.Errorf("isAgyProcessName(%q) = false, want true", match)
		}
	}
	for _, reject := range []string{"", "c3-agy-adapter", "c3-agy-adapter.exe", "sh", "node"} {
		if isAgyProcessName(reject) {
			t.Errorf("isAgyProcessName(%q) = true, want false", reject)
		}
	}
}
