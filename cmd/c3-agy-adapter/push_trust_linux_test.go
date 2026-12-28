//go:build linux

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

// startForeignProcess starts a live process that is not an ancestor of this
// test: it stands in for another agy session.
func startForeignProcess(t *testing.T) int {
	t.Helper()
	cmd := exec.Command("sleep", "60")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })
	return cmd.Process.Pid
}

// standInOwner makes pid this adapter's agy process for the test: the
// adapter started under it and still runs under it. Call it before
// newClaimAdapter, so the push server's handlers see it and are done before
// it is restored.
func standInOwner(t *testing.T, pid int) {
	t.Helper()
	prevStart, prevNow := startupParentPID, currentParentPID
	startupParentPID = pid
	currentParentPID = func() int { return pid }
	t.Cleanup(func() { startupParentPID, currentParentPID = prevStart, prevNow })
}

// The push socket admits only processes inside this adapter's own agy. A hook
// or `register` from another agy session (here: this test process, while the
// adapter's agy is an unrelated process) is refused before it can move the
// conversation, drop the topic, recover a foreign conversation or replace the
// language-server address and token.
func TestPushControlRefusesAPeerFromAnotherAgy(t *testing.T) {
	standInOwner(t, startForeignProcess(t))
	a, sink, _ := newClaimAdapter(t, "conv-Y")
	tid := int64(7)
	route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "topic-Y"}
	a.SetRouteState([]ipc.RouteRef{route}, &route)
	a.enqueueUIItem("conv-X", "queued for conv-X")

	if out := runHook("conv-X"); strings.TrimSpace(out) != "{}" {
		t.Fatalf("foreign hook got %q, want {}", out)
	}
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "other-token")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-X")
	if err := runRegister(); err == nil || !strings.Contains(err.Error(), "unauthorized peer") {
		t.Fatalf("foreign register = %v, want refused as an unauthorized peer", err)
	}

	a.pushMu.Lock()
	conv, ep := a.convID, a.push
	a.pushMu.Unlock()
	if conv != "conv-Y" || ep.conversationID != "conv-Y" || ep.lsAddress != "127.0.0.1:46323" || ep.csrfToken != "tok" {
		t.Fatalf("adapter state changed by a foreign peer: conv=%q push=%+v", conv, ep)
	}
	if !a.holdsRoute() {
		t.Fatal("a foreign peer cleared the adapter's route")
	}
	if f := sink.wait(ipc.OpRecoverSession, 200*time.Millisecond); f != nil {
		t.Fatalf("a foreign peer made the adapter send %v", f)
	}
}

// The real hook path is agy → sh → c3-agy-adapter preinvocation-hook: a
// grandchild of agy. With this test process standing in for agy, a hook run
// through sh is admitted, finds the socket and shows the message.
func TestPushControlAdmitsAHookRunUnderItsAgyThroughAShell(t *testing.T) {
	if os.Getenv("C3_AGY_HOOK_HELPER") == "1" {
		t.Skip("helper mode")
	}
	standInOwner(t, os.Getpid())
	a, sink, sent := newClaimAdapter(t, "conv-A")
	deliverNegotiated(t, a, "tok-sh", 904, "through the shell")
	<-sent

	cmd := exec.Command("sh", "-c", `"$0" -test.run='^TestHookHelperProcess$'`, os.Args[0])
	cmd.Env = append(os.Environ(), "C3_AGY_HOOK_HELPER=1")
	cmd.Stdin = strings.NewReader(`{"conversationId":"conv-A","rootConversationId":"conv-A"}`)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("hook helper: %v", err)
	}
	if !strings.Contains(string(out), "through the shell") {
		t.Fatalf("hook under sh printed %q, want the message", out)
	}
	if f := sink.wait(ipc.OpAttemptResult, 2*time.Second); f == nil || f["outcome"] != "confirmed" {
		t.Fatalf("attempt_result = %v, want confirmed", f)
	}
}

// TestHookHelperProcess is the hook binary for the test above; it does
// nothing in a normal run.
func TestHookHelperProcess(t *testing.T) {
	if os.Getenv("C3_AGY_HOOK_HELPER") != "1" {
		return
	}
	runPreInvocationHook(os.Stdin, os.Stdout)
	os.Exit(0)
}

func TestProcessDescendsFrom(t *testing.T) {
	cmd := exec.Command("sh", "-c", "sleep 60 & echo $!; wait")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _, _ = cmd.Process.Wait() })
	var grandchild int
	if _, err := fmt.Fscan(stdout, &grandchild); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if p, err := os.FindProcess(grandchild); err == nil {
			_ = p.Kill()
		}
	})
	if !processDescendsFrom(grandchild, os.Getpid()) {
		t.Fatal("grandchild not seen as a descendant of this process")
	}
	if !processDescendsFrom(os.Getpid(), os.Getppid()) {
		t.Fatal("this process not seen as a descendant of its parent")
	}
	if processDescendsFrom(os.Getpid(), cmd.Process.Pid) {
		t.Fatal("a parent seen as a descendant of its own child")
	}
	if processDescendsFrom(os.Getpid(), startForeignProcess(t)) {
		t.Fatal("this process seen as a descendant of an unrelated process")
	}
	if processDescendsFrom(1<<30, os.Getpid()) {
		t.Fatal("a missing process seen as a descendant")
	}
}

// Once the adapter has been reparented (its agy exited, moving it under pid 1
// or a subreaper) it admits nobody, and it no longer reads the presence lock of
// the pid it started under, which may already name another process.
func TestReparentedAdapterTrustsNoOwner(t *testing.T) {
	prevRoot := procRoot
	procRoot = t.TempDir()
	t.Cleanup(func() { procRoot = prevRoot })

	// Use this process as the stand-in agy and a real child as the peer so
	// ancestry genuinely passes before reparenting; otherwise peerInOwnAgy
	// would reject on ancestry even if its reparenting guard were deleted.
	owner := os.Getpid()
	peer := startForeignProcess(t)

	ln, err := net.Listen("unix", filepath.Join(testutil.ShortTempDir(t), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		if c, err := ln.Accept(); err == nil {
			defer c.Close()
			_, _ = c.Read(make([]byte, 1))
		}
	}()
	conn, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	fakeProc(t, procRoot, owner, presenceDir+"conv-r.lock")
	prevStart, prevNow := startupParentPID, currentParentPID
	t.Cleanup(func() { startupParentPID, currentParentPID = prevStart, prevNow })
	startupParentPID = owner

	currentParentPID = func() int { return owner }
	if got := ownerPresenceConversationID(); got != "conv-r" {
		t.Fatalf("under its agy: presence = %q, want conv-r", got)
	}
	if err := peerInOwnAgy(peer); err != nil {
		t.Fatalf("under its agy: descendant peer refused: %v", err)
	}
	if err := verifyPeerSameUser(conn); err != nil {
		t.Fatalf("under its agy: same-user peer refused: %v", err)
	}

	for _, newPPID := range []int{1, owner + 1} {
		currentParentPID = func() int { return newPPID }
		if got := ownerPresenceConversationID(); got != "" {
			t.Fatalf("reparented to %d: presence = %q, want empty", newPPID, got)
		}
		if err := peerInOwnAgy(peer); err == nil {
			t.Fatalf("reparented to %d: adapter admitted a descendant of its former owner", newPPID)
		}
		if err := verifyPeerSameUser(conn); err == nil {
			t.Fatalf("reparented to %d: adapter admitted a same-user peer", newPPID)
		}
	}

	startupParentPID = 1
	currentParentPID = func() int { return 1 }
	if err := verifyPeerSameUser(conn); err == nil {
		t.Fatal("adapter started under pid 1 admitted a peer")
	}
}

// Socket discovery uses only this process's own agy's socket: another live
// session's socket is never picked, even when it is the only one.
func TestDiscoverPushSocketNeverPicksAnotherSessionsSocket(t *testing.T) {
	runtimeDir := testutil.ShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	t.Setenv("C3_AGY_PUSH_SOCK", "")
	dir := filepath.Join(runtimeDir, "c3")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	listen := func(pid int) string {
		path := filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", pid))
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return path
	}

	listen(startForeignProcess(t))
	if got, _, err := discoverPushSocketForRegister(); err == nil {
		t.Fatalf("discovery picked %q, another session's socket", got)
	}
	own := listen(os.Getppid())
	if got, owner, err := discoverPushSocketForRegister(); err != nil || got != own || owner != os.Getppid() {
		t.Fatalf("discovery = %q, %d, %v; want this process's ancestor's socket %q", got, owner, err, own)
	}
}

// The push socket's directory must be this user's private directory: one
// anyone can write to, or a symlink, is refused (the adapter then runs
// without live push) instead of listening, or dialing, inside it.
func TestPushSocketDirectoryMustBePrivate(t *testing.T) {
	t.Setenv("C3_AGY_PUSH_SOCK", "")

	t.Run("created private", func(t *testing.T) {
		runtimeDir := t.TempDir()
		t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
		dir, err := agyPushSocketDir()
		if err != nil {
			t.Fatal(err)
		}
		fi, err := os.Lstat(dir)
		if err != nil || !fi.IsDir() || fi.Mode().Perm() != 0o700 {
			t.Fatalf("socket dir %s: %v %v, want a 0700 directory", dir, fi.Mode(), err)
		}
	})

	t.Run("world-writable refused", func(t *testing.T) {
		runtimeDir := t.TempDir()
		t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
		dir := filepath.Join(runtimeDir, "c3")
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(dir, 0o777); err != nil {
			t.Fatal(err)
		}
		if _, err := agyPushSocketDir(); err == nil {
			t.Fatal("a 0777 socket directory was accepted")
		}
		a := newAdapter()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a.startPushServer(ctx)
		entries, _ := os.ReadDir(dir)
		if len(entries) != 0 {
			t.Fatalf("adapter listened inside a 0777 directory: %v", entries)
		}
		if _, _, err := discoverPushSocketForRegister(); err == nil {
			t.Fatal("discovery accepted a 0777 directory")
		}
	})

	t.Run("symlink refused", func(t *testing.T) {
		runtimeDir := t.TempDir()
		t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
		target := t.TempDir()
		if err := os.Chmod(target, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(runtimeDir, "c3")); err != nil {
			t.Fatal(err)
		}
		if _, err := agyPushSocketDir(); err == nil {
			t.Fatal("a symlinked socket directory was accepted")
		}
	})
}

// plantListener listens at path and reports, per connection, the first line
// it was sent (empty when the client sent nothing).
func plantListener(t *testing.T, path string) <-chan string {
	t.Helper()
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	got := make(chan string, 8)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			line, _ := bufio.NewReader(c).ReadString('\n')
			_ = c.Close()
			got <- line
		}
	}()
	return got
}

func receivedLine(t *testing.T, got <-chan string) string {
	t.Helper()
	select {
	case line := <-got:
		return line
	case <-time.After(3 * time.Second):
		t.Fatal("the client never dialed the listener")
		return ""
	}
}

// register sends agy's CSRF token, so the client checks who serves the socket
// before it writes anything: only the c3 adapter of the agy the socket is
// named after (a child of that agy) gets the request. Here this test process
// listens, under a socket named for itself (refused: it is not its own child)
// and then for its parent (accepted).
func TestRegisterSendsNothingToAListenerItsAgyDidNotStart(t *testing.T) {
	runtimeDir := testutil.ShortTempDir(t)
	t.Setenv("XDG_RUNTIME_DIR", runtimeDir)
	t.Setenv("C3_AGY_PUSH_SOCK", "")
	t.Setenv("ANTIGRAVITY_LS_ADDRESS", "127.0.0.1:9")
	t.Setenv("ANTIGRAVITY_CSRF_TOKEN", "secret-token")
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-P")
	dir := filepath.Join(runtimeDir, "c3")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	planted := filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", os.Getpid()))
	got := plantListener(t, planted)
	if err := runRegister(); err == nil || !strings.Contains(err.Error(), "refusing push control socket") {
		t.Fatalf("register to a planted listener = %v, want refused", err)
	}
	if line := receivedLine(t, got); line != "" {
		t.Fatalf("planted listener received %q", line)
	}
	if out := runHook("conv-P"); strings.TrimSpace(out) != "{}" {
		t.Fatalf("hook via a planted listener printed %q", out)
	}
	if line := receivedLine(t, got); line != "" {
		t.Fatalf("planted listener received %q from the hook", line)
	}
	if err := os.Remove(planted); err != nil {
		t.Fatal(err)
	}

	got = plantListener(t, filepath.Join(dir, fmt.Sprintf("agy-push-%d.sock", os.Getppid())))
	_ = runRegister() // the stand-in adapter never answers
	if line := receivedLine(t, got); !strings.Contains(line, `"op":"register"`) || !strings.Contains(line, "secret-token") {
		t.Fatalf("the adapter of this agy received %q, want the register request", line)
	}
}

// Before dialing, the client checks the socket path: the socket and its
// directory are this user's, neither is a symlink, and nobody else can write
// to the directory.
func TestPushSocketClientChecksThePath(t *testing.T) {
	listenIn := func(dir string) string {
		path := filepath.Join(dir, "push.sock")
		ln, err := net.Listen("unix", path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ln.Close() })
		return path
	}
	private := func() string {
		dir := testutil.ShortTempDir(t)
		if err := os.Chmod(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	good := listenIn(private())
	if err := checkPushSocketPath(good); err != nil {
		t.Fatalf("a socket in a private directory: %v", err)
	}

	shared := private()
	sock := listenIn(shared)
	if err := os.Chmod(shared, 0o770); err != nil {
		t.Fatal(err)
	}
	t.Setenv("C3_AGY_PUSH_SOCK", sock)
	if _, _, err := discoverPushSocketForRegister(); err == nil {
		t.Fatal("a socket in a group-writable directory was accepted")
	}

	link := filepath.Join(private(), "push.sock")
	if err := os.Symlink(good, link); err != nil {
		t.Fatal(err)
	}
	t.Setenv("C3_AGY_PUSH_SOCK", link)
	if _, _, err := discoverPushSocketForRegister(); err == nil {
		t.Fatal("a symlink to a socket was accepted")
	}

	linkedDir := filepath.Join(private(), "c3")
	if err := os.Symlink(filepath.Dir(good), linkedDir); err != nil {
		t.Fatal(err)
	}
	if err := checkPushSocketPath(filepath.Join(linkedDir, "push.sock")); err == nil {
		t.Fatal("a socket under a symlinked directory was accepted")
	}

	plain := filepath.Join(private(), "push.sock")
	if err := os.WriteFile(plain, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := checkPushSocketPath(plain); err == nil {
		t.Fatal("a regular file was accepted as the socket")
	}
}

// Same-user processes outside agy's descendant tree (such as `c3-broker agy-resume`
// launching agy in a PTY or tmux) may query read-only `op:"status"` to wait for
// MCP readiness, while mutating ops (`register`, `pop_ui`, unknown) remain
// strictly refused with "unauthorized peer".
func TestPushControlStatusNonDescendant(t *testing.T) {
	foreignOwner := startForeignProcess(t)
	standInOwner(t, foreignOwner)

	sockDir := testutil.ShortTempDir(t)
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sockPath := filepath.Join(sockDir, "p.sock")
	t.Setenv("C3_AGY_PUSH_SOCK", sockPath)

	a := newAdapter()
	a.pushFn = func(context.Context, pushEndpoint, string) error { return nil }
	a.mcpReady.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.startPushServer(ctx)
	waitForSocket(t, sockPath)

	sendOp := func(payload string) pushRegisterResp {
		t.Helper()
		conn, err := net.DialTimeout("unix", sockPath, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		_, _ = conn.Write([]byte(payload + "\n"))
		line, err := bufio.NewReader(conn).ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		var resp pushRegisterResp
		if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// Read-only status probe succeeds for a same-user non-descendant peer.
	st := sendOp(`{"op":"status"}`)
	if !st.OK || !st.MCPReady || st.PushArmed {
		t.Fatalf("status from non-descendant same-user peer = %+v, want OK=true MCPReady=true", st)
	}
	// Mutating and unknown ops from that exact same peer MUST stay refused.
	for _, tc := range []struct {
		name    string
		payload string
	}{
		{"register", `{"op":"register","ls_address":"127.0.0.1:46331","csrf_token":"tok","conversation_id":"conv-x"}`},
		{"pop_ui", `{"op":"pop_ui","conversation_id":"conv-x"}`},
		{"unknown", `{"op":"bogus"}`},
	} {
		resp := sendOp(tc.payload)
		if resp.OK || resp.Error != "unauthorized peer" {
			t.Fatalf("%s from non-descendant peer = %+v, want unauthorized peer", tc.name, resp)
		}
	}
}
