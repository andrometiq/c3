//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv(signalLauncherHelperEnv) != "" {
		os.Exit(m.Run()) // a launcher that a test started, in that test's folder
	}
	// No test may leave files in the user's runtime folder, nor meet a real launcher's.
	dir, err := os.MkdirTemp("", "c3-codex-test-")
	if err != nil {
		panic(err)
	}
	os.Setenv("XDG_RUNTIME_DIR", dir)
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// In /tmp another user can guess the names and plant a link there first.
func TestAppServerFilesArePrivateAndGoWithTheServer(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", dir)
	t.Setenv(fakeAppServerEnv, "1")
	port := freePort(t)
	wsURL := "ws://127.0.0.1:" + strconv.Itoa(port)
	server, err := launchAppServerWithSignals(os.Args[0], "/usr/local/bin/c3-codex-adapter", wsURL, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{appServerMetaPath(port), appServerLogPath(port)} {
		if info, err := os.Stat(path); filepath.Dir(path) != dir || err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("%s: %v, %v; want a 0600 file in C3's runtime folder %s", path, info, err, dir)
		}
	}
	server.Stop()
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("left after the server ended: %v, %v", left, err)
	}
}

// The log of an app-server that ended by itself says why.
func TestTheLogOfACrashedAppServerStays(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("XDG_RUNTIME_DIR", dir)
	t.Setenv(fakeAppServerEnv, "1")
	port := freePort(t)
	server, err := launchAppServerWithSignals(os.Args[0], "/usr/local/bin/c3-codex-adapter", "ws://127.0.0.1:"+strconv.Itoa(port), dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := killAppServerProcessGroup(server.PID); err != nil {
		t.Fatal(err)
	}
	<-server.done
	server.Stop()
	if _, err := os.Stat(appServerLogPath(port)); err != nil {
		t.Errorf("the log is gone: %v", err)
	}
	if _, err := os.Stat(appServerMetaPath(port)); !os.IsNotExist(err) {
		t.Errorf("the record of the ended server: %v, want it gone", err)
	}
}

// TestAppServerLog_IsPerPortAndPerUID mirrors
// TestAppServerMeta_IsPerPortAndNamesItsOwnHolder for the LOG beside the meta
// record. The meta path was moved to one-per-(uid,port); the log was left as a
// single hardcoded /tmp/c3-codex-app-server.log.
//
// The defect it guards: N app-servers are the NORMAL case (chooseAppServerURL
// walks to the next free port and ensureAppServer refuses to share a busy one),
// so one shared log interleaves every app-server's stdout+stderr with no port
// or pid on any line — it cannot answer "which app-server did what", which is
// the only question a cross-talk incident asks it. And without the uid
// component, user A's 0600 file makes user B's open fail, dropping B's
// app-server output into B's terminal, which the Codex TUI is about to take
// over.
func TestAppServerLog_IsPerPortAndPerUID(t *testing.T) {
	a, b := appServerLogPath(1455), appServerLogPath(1456)

	if a == b {
		t.Errorf("two app-servers on different ports share ONE log path (%s): their stdout+stderr interleave with no port marker, so the log cannot say which app-server wrote a line", a)
	}
	uid := strconv.Itoa(os.Getuid())
	for _, p := range []string{a, b} {
		if !strings.Contains(p, uid) {
			t.Errorf("app-server log path %q is not uid-namespaced (uid=%s): another user's 0600 file makes this open fail, and the app-server's output falls back into the user's terminal", p, uid)
		}
	}
	if a == appServerMetaPath(1455) {
		t.Errorf("app-server log and meta record resolve to the same path (%s)", a)
	}
}

// TestEnsureAppServer_OpensThePerPortLog pins the CALL SITE, not just the helper.
//
// Why this test exists: a mutation pass proved the test above is not enough. It
// exercises appServerLogPath in isolation, so reverting only the call site —
// leaving the helper byte-identical and simply opening the old hardcoded
// /tmp/c3-codex-app-server.log again — restored the entire defect with the suite
// green. That is the extracted-helper trap: the helper is tested, the behaviour
// is not, and the helper survives as dead code kept alive by its own test.
//
// ensureAppServer opens the log BEFORE exec.Start, so pointing it at a binary
// that cannot exist exercises the real open and then fails harmlessly — no
// app-server is ever spawned.
func TestEnsureAppServer_OpensThePerPortLog(t *testing.T) {
	port := freePort(t)
	path := appServerLogPath(port)
	_ = os.Remove(path)
	t.Cleanup(func() { _ = os.Remove(path) })

	_, err := launchAppServerWithSignals("/nonexistent/codex-binary", "/usr/local/bin/c3-codex-adapter",
		"ws://127.0.0.1:"+strconv.Itoa(port), "/tmp/x", nil)
	if err == nil {
		t.Fatal("spawning a nonexistent binary should have failed; this test relies on that")
	}

	if _, statErr := os.Stat(path); statErr != nil {
		t.Fatalf("ensureAppServer did not open the per-port log %s (%v) — it is opening some other path, "+
			"so every app-server on this machine still shares one log and appServerLogPath is dead code", path, statErr)
	}
}
