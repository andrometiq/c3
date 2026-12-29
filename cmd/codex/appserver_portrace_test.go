//go:build !windows

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// freePort (appserver_identity_test.go) returns a port that was free a moment
// ago — a probe, not a reservation. That is exactly the condition under test, so
// these tests reproduce it rather than engineering around it.

// TestEnsureAppServer_LosingThePortRaceIsNotAdoption pins the startup half of
// the never-adopt rule.
//
// The defect it guards: chooseAppServerURL picks a port by PROBING it, which
// reserves nothing. Between that probe and our child binding, another launcher
// can probe the same port and win the bind. The winner's listener is reachable
// from here, so a loop that accepts "the port is reachable" as "my child is up"
// hands this session the WINNER's app-server — two Codex sessions on one server,
// which is exactly the cross-talk incident never-adopt exists to prevent. It
// would arrive through the startup window instead of the front door, and every
// surface would report success.
//
// The scenario is staged deterministically rather than by timing: the fake codex
// signals that it has started, waits for the test to occupy the port on its
// behalf (standing in for the launcher that won the race), and only then exits —
// which is what a child that lost a bind race actually does.
func TestEnsureAppServer_LosingThePortRaceIsNotAdoption(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	release := filepath.Join(dir, "release")

	fake := filepath.Join(dir, "codex")
	script := fmt.Sprintf("#!/bin/sh\ntouch %q\nwhile [ ! -f %q ]; do sleep 0.02; done\nexit 1\n", started, release)
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	port := freePort(t)
	wsURL := fmt.Sprintf("ws://127.0.0.1:%d", port)

	// The rival launcher: occupies the port once our child is running, so that
	// when our child dies the port is live and owned by somebody else.
	go func() {
		for i := 0; i < 500; i++ {
			if _, err := os.Stat(started); err == nil {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			return // port taken by something else; the assertions below will say so
		}
		defer ln.Close()
		_ = os.WriteFile(release, nil, 0o600)
		time.Sleep(10 * time.Second) // hold it for the duration of the call
	}()

	_, err := launchAppServerWithSignals(fake, filepath.Join(dir, "adapter"), wsURL, dir, nil)
	if err == nil {
		t.Fatalf("ensureAppServer ADOPTED an app-server it did not start: our child exited without "+
			"binding %s, another process holds that port, and this session was handed it anyway — "+
			"two Codex sessions now share one app-server and each will see the other's messages", wsURL)
	}
	if !isLostPortRace(err) {
		t.Fatalf("losing the port race was not reported as retryable, so the caller cannot move to "+
			"another port and the session dies instead of recovering; err=%v", err)
	}
	if !strings.Contains(err.Error(), wsURL) {
		t.Errorf("the error does not name the contended URL, which is the one thing an operator "+
			"needs to act on; err=%v", err)
	}
}

// TestEnsureAppServer_ChildDeathWithNoListenerIsNotARace is the control: a child
// that dies with the port still free is a genuine startup failure (bad binary,
// missing feature flag). Reporting THAT as a lost race would send the caller
// hopping ports forever, retrying a launch that can never succeed.
func TestEnsureAppServer_ChildDeathWithNoListenerIsNotARace(t *testing.T) {
	dir := t.TempDir()
	fake := filepath.Join(dir, "codex")
	if err := os.WriteFile(fake, []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	port := freePort(t)
	wsURL := fmt.Sprintf("ws://127.0.0.1:%d", port)

	_, err := launchAppServerWithSignals(fake, filepath.Join(dir, "adapter"), wsURL, dir, nil)
	if err == nil {
		t.Fatal("a child that exited without ever listening was reported as a successful start")
	}
	if isLostPortRace(err) {
		t.Fatalf("a plain startup failure was misreported as a lost port race, so the caller will "+
			"retry the same broken launch on port after port instead of surfacing it; err=%v", err)
	}
	if !strings.Contains(err.Error(), appServerLogPath(port)) {
		t.Errorf("the failure does not point at the app-server log, which is the only place the "+
			"real reason exists; err=%v", err)
	}
}

func TestEnsureAppServer_ChildExitReapsItsHelperProcessGroup(t *testing.T) {
	dir := t.TempDir()
	helperPIDFile := filepath.Join(dir, "helper-pid")
	fake := filepath.Join(dir, "codex")
	script := fmt.Sprintf("#!/bin/sh\nsleep 30 &\necho $! > %q\nexit 1\n", helperPIDFile)
	if err := os.WriteFile(fake, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	port := freePort(t)
	_, err := launchAppServerWithSignals(fake, filepath.Join(dir, "adapter"),
		fmt.Sprintf("ws://127.0.0.1:%d", port), dir, nil)
	if err == nil {
		t.Fatal("child exit unexpectedly reported success")
	}
	data, err := os.ReadFile(helperPIDFile)
	if err != nil {
		t.Fatal(err)
	}
	helperPID, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for syscall.Kill(helperPID, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(helperPID, 0); err != syscall.ESRCH {
		t.Fatalf("defect: app-server parent exited but helper pid %d survived its process-group cleanup: %v", helperPID, err)
	}
}

// TestStartAppServer_MovesToAnotherPortAfterLosingOne pins the recovery: losing a
// race must cost a port, not the session. Without the retry the launcher reports
// a hard failure for a condition that resolves by simply trying the next port.
func TestStartAppServer_MovesToAnotherPortAfterLosingOne(t *testing.T) {
	dir := t.TempDir()
	// The stand-in app-server is THIS test binary re-executed (see the init()
	// below), not a shell script calling nc: nc is not installed everywhere, and
	// a test that skips protects nothing. Re-exec keeps the fake self-contained.
	//
	// The default URL takes the normal launch path: every attempt binds a
	// kernel-assigned port. The first child loses the race on cue, exactly as a
	// real losing launcher does. (An explicit ws://127.0.0.1:<port> override made
	// the retry walk to port+1; inside the ephemeral range that port can be the
	// local end of any outbound connection on the host, which a connect probe
	// cannot see but which fails the child's bind.)
	lost := filepath.Join(dir, "lost")
	release := filepath.Join(dir, "release")
	t.Setenv("XDG_RUNTIME_DIR", dir) // private launcher lock: no live launcher can stall this
	t.Setenv(fakeAppServerEnv, "1")
	t.Setenv(fakeLoseFirstBindDirEnv, dir)
	fakePIDs := filepath.Join(dir, "fake-app-server-pids")
	t.Setenv(fakeAppServerPIDsEnv, fakePIDs)
	cleanupFakeAppServerGroups(t, fakePIDs)

	// The rival launcher, which wins the contended port while our first child is
	// still up — so when that child dies the port is live and owned by someone else.
	rivalDone := make(chan struct{})
	t.Cleanup(func() { close(rivalDone) })
	go func() {
		var contended []byte
		for len(contended) == 0 {
			select {
			case <-rivalDone:
				return
			case <-time.After(10 * time.Millisecond):
			}
			contended, _ = os.ReadFile(lost)
		}
		ln, err := net.Listen("tcp", string(contended))
		if err != nil {
			t.Errorf("setup: rival could not take the contended address %q: %v", contended, err)
			return
		}
		defer ln.Close()
		_ = os.WriteFile(release, nil, 0o600)
		<-rivalDone
	}()

	handle, err := startAppServerTrackedWithSignals(os.Args[0], filepath.Join(dir, "adapter"), defaultWSURL, dir, nil)
	if err != nil {
		t.Fatalf("startAppServerTrackedWithSignals gave up after losing ONE port race — losing a race should cost a "+
			"port, not the session: %v", err)
	}
	got := handle.URL
	contended, err := os.ReadFile(lost)
	if err != nil {
		t.Fatalf("setup: the first app-server never lost its race, so the retry never ran: %v", err)
	}
	if got == "ws://"+string(contended) {
		t.Fatalf("startAppServer returned the CONTENDED url %s — it adopted the process that won "+
			"that port instead of starting its own app-server elsewhere", got)
	}
	_, port, err := parseWSURL(got)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(appServerMetaPath(port)) })
	pid := appServerPID(t, got)
	if pgid, err := syscall.Getpgid(pid); err != nil || pgid != pid {
		t.Fatalf("defect: app-server pid %d is not isolated in its own process group (pgid=%d, err=%v); cleanup would kill only its parent and leak helpers", pid, pgid, err)
	}
}

// fakeCodexEntrypoint supplies a distinct executable for the real-Codex slot.
// Some supported Go versions identify the re-executed test binary itself as
// cmd/codex in its build info, which correctly trips the launcher recursion
// guard. A shell exec preserves the test process/signal behavior without
// weakening that guard or depending on a toolchain's test-binary metadata.
func fakeCodexEntrypoint(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "fake-real-codex")
	quoted := "'" + strings.ReplaceAll(os.Args[0], "'", "'\"'\"'") + "'"
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexec "+quoted+" \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRun_ReapsAppServerWhenTUIExits(t *testing.T) {
	dir := t.TempDir()
	pidFile := filepath.Join(dir, "fake-app-server-pids")
	t.Setenv("C3_CODEX_REAL", fakeCodexEntrypoint(t, dir))
	t.Setenv("C3_CODEX_ADAPTER", filepath.Join(dir, "adapter"))
	t.Setenv(fakeAppServerEnv, "1")
	t.Setenv(fakeAppServerPIDsEnv, pidFile)
	t.Setenv("XDG_RUNTIME_DIR", dir)

	// The app-server child sees --listen and binds. The TUI child is the same
	// re-executed test binary without --listen, so the fake init exits
	// immediately with status 2. run must then reap the app-server process
	// group and propagate that exit, rather than fail before starting it.
	err := run(nil, filepath.Join(dir, "launcher"))
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("test TUI exit = %v, want exit status 2", err)
	}
	data, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	fields := strings.Fields(string(data))
	if len(fields) != 1 {
		t.Fatalf("setup: fake app-server pids = %q, want one", data)
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = killAppServerProcessGroup(pid) })
	deadline := time.Now().Add(2 * time.Second)
	for syscall.Kill(pid, 0) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if err := syscall.Kill(pid, 0); err != syscall.ESRCH {
		t.Fatalf("defect: run returned but its per-launch app-server pid %d survived: %v", pid, err)
	}
}

func TestRun_SignalsReapAppServerTree(t *testing.T) {
	for _, tc := range []struct {
		name              string
		sig               syscall.Signal
		ignoreInTUI       bool
		duringStartup     bool
		wantLauncherError bool
	}{
		{name: "SIGINT", sig: syscall.SIGINT},
		{name: "SIGTERM", sig: syscall.SIGTERM},
		{name: "SIGHUP", sig: syscall.SIGHUP},
		{
			name:              "SIGTERM_ignored_by_TUI",
			sig:               syscall.SIGTERM,
			ignoreInTUI:       true,
			wantLauncherError: true,
		},
		{
			name:              "SIGTERM_during_app-server_startup",
			sig:               syscall.SIGTERM,
			duringStartup:     true,
			wantLauncherError: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("XDG_RUNTIME_DIR", dir) // where the launcher's files are looked for below
			pidFile := filepath.Join(dir, "fake-app-server-pids")
			helperPIDFile := filepath.Join(dir, "fake-app-server-helper-pid")
			listenAddrFile := filepath.Join(dir, "fake-app-server-listen-addr")
			appServerStartedFile := filepath.Join(dir, "fake-app-server-started")
			tuiPIDFile := filepath.Join(dir, "fake-tui-pid")
			tuiReadyFile := filepath.Join(dir, "fake-tui-ready")
			tuiSignalFile := filepath.Join(dir, "fake-tui-signal")
			cleanupFakeAppServerGroups(t, pidFile)

			launcher := exec.Command(os.Args[0], "-test.run=^TestSignalLauncherHelper$")
			launcher.Dir = dir
			launcher.Env = append(os.Environ(),
				signalLauncherHelperEnv+"=1",
				"C3_CODEX_REAL="+fakeCodexEntrypoint(t, dir),
				"C3_CODEX_ADAPTER="+filepath.Join(dir, "adapter"),
				"C3_CODEX_APP_SERVER_WS=",
				"C3_CODEX_DISABLE=0",
				"XDG_RUNTIME_DIR="+dir,
				fakeAppServerPIDsEnv+"="+pidFile,
				fakeAppServerHelperPIDEnv+"="+helperPIDFile,
				fakeAppServerListenAddrEnv+"="+listenAddrFile,
				fakeTUIReadyFileEnv+"="+tuiReadyFile,
				fakeTUIPIDFileEnv+"="+tuiPIDFile,
				fakeTUISignalFileEnv+"="+tuiSignalFile,
			)
			if tc.ignoreInTUI {
				launcher.Env = append(launcher.Env, fakeTUIIgnoreSignalsEnv+"=1")
			}
			if tc.duringStartup {
				launcher.Env = append(launcher.Env,
					fakeAppServerPauseFileEnv+"="+appServerStartedFile)
			}
			if err := launcher.Start(); err != nil {
				t.Fatal(err)
			}
			waited := make(chan error, 1)
			go func() { waited <- launcher.Wait() }()
			t.Cleanup(func() { _ = launcher.Process.Kill() })

			readyFile := tuiReadyFile
			if tc.duringStartup {
				readyFile = appServerStartedFile
			}
			waitForFile(t, readyFile)
			if err := launcher.Process.Signal(tc.sig); err != nil {
				t.Fatalf("signal launcher with %s: %v", tc.name, err)
			}
			select {
			case err := <-waited:
				if err != nil && !tc.wantLauncherError {
					t.Fatalf("launcher did not exit cleanly after %s: %v", tc.name, err)
				}
				if err == nil && tc.wantLauncherError {
					t.Fatalf("launcher reported success after it had to kill a TUI that ignored %s", tc.name)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("launcher did not exit after %s", tc.name)
			}

			appServerPID := readPIDFile(t, pidFile)
			helperPID := readPIDFile(t, helperPIDFile)
			waitForPIDExit(t, "app-server", appServerPID)
			waitForPIDExit(t, "app-server helper", helperPID)
			waitForProcessGroupExit(t, appServerPID)
			if tc.duringStartup {
				if _, err := os.Stat(tuiPIDFile); !os.IsNotExist(err) {
					t.Fatalf("TUI was started after %s interrupted app-server startup: %v", tc.name, err)
				}
				return
			}

			signalData, err := os.ReadFile(tuiSignalFile)
			if err != nil {
				t.Fatalf("read signal received by fake TUI: %v", err)
			}
			if got, want := strings.TrimSpace(string(signalData)), strconv.Itoa(int(tc.sig)); got != want {
				t.Fatalf("fake TUI received signal %q, want %s (%s)", got, want, tc.name)
			}
			listenAddrData, err := os.ReadFile(listenAddrFile)
			if err != nil {
				t.Fatalf("read fake app-server listener address: %v", err)
			}
			host, portText, err := net.SplitHostPort(strings.TrimSpace(string(listenAddrData)))
			if err != nil {
				t.Fatalf("parse fake app-server listener address %q: %v", listenAddrData, err)
			}
			port, err := strconv.Atoi(portText)
			if err != nil {
				t.Fatalf("parse fake app-server listener port %q: %v", portText, err)
			}
			t.Cleanup(func() { _ = os.Remove(appServerMetaPath(port)) })

			tuiPID := readPIDFile(t, tuiPIDFile)
			waitForPIDExit(t, "TUI", tuiPID)
			if tcpReachable(host, port, 100*time.Millisecond) {
				t.Fatalf("app-server listener on port %d survived launcher cleanup after %s", port, tc.name)
			}
			if _, err := os.Stat(appServerMetaPath(port)); !os.IsNotExist(err) {
				t.Fatalf("app-server metadata survived launcher cleanup after %s: %v", tc.name, err)
			}
			if _, err := os.Stat(appServerLogPath(port)); !os.IsNotExist(err) {
				t.Fatalf("app-server log survived launcher cleanup after %s: %v", tc.name, err)
			}
		})
	}
}

func TestSignalLauncherHelper(t *testing.T) {
	if os.Getenv(signalLauncherHelperEnv) == "" {
		return
	}
	t.Setenv(fakeAppServerEnv, "1")
	if err := run(nil, filepath.Join(t.TempDir(), "launcher")); err != nil {
		t.Fatal(err)
	}
}

// fakeAppServerEnv turns a re-executed copy of this test binary into a stand-in
// Codex app-server: it binds the --listen port it was given and stays up.
const (
	fakeAppServerEnv           = "C3_TEST_FAKE_APP_SERVER"
	fakeLoseFirstBindDirEnv    = "C3_TEST_FAKE_APP_SERVER_LOSE_FIRST_BIND_DIR"
	fakeAppServerPIDsEnv       = "C3_TEST_FAKE_APP_SERVER_PIDS"
	fakeAppServerHelperEnv     = "C3_TEST_FAKE_APP_SERVER_HELPER"
	fakeAppServerHelperPIDEnv  = "C3_TEST_FAKE_APP_SERVER_HELPER_PID"
	fakeAppServerListenAddrEnv = "C3_TEST_FAKE_APP_SERVER_LISTEN_ADDR"
	fakeAppServerPauseFileEnv  = "C3_TEST_FAKE_APP_SERVER_PAUSE_FILE"
	fakeTUIReadyFileEnv        = "C3_TEST_FAKE_TUI_READY_FILE"
	fakeTUIPIDFileEnv          = "C3_TEST_FAKE_TUI_PID_FILE"
	fakeTUISignalFileEnv       = "C3_TEST_FAKE_TUI_SIGNAL_FILE"
	fakeTUIIgnoreSignalsEnv    = "C3_TEST_FAKE_TUI_IGNORE_SIGNALS"
	signalLauncherHelperEnv    = "C3_TEST_SIGNAL_LAUNCHER_HELPER"
)

// init runs before the test framework parses flags, so a child process started
// with fakeAppServerEnv set never runs the suite — it becomes the app-server.
// With fakeLoseFirstBindDirEnv set, the first such child loses the bind race on
// cue (announce, wait to be overtaken, exit) instead of binding; every other
// child binds and holds, which is what a real app-server does.
func init() {
	if os.Getenv(fakeAppServerHelperEnv) != "" {
		for {
			time.Sleep(time.Hour)
		}
	}
	if os.Getenv(holdLauncherLockEnv) != "" {
		lock, err := acquireAppServerLaunchLock()
		if err != nil {
			os.Exit(2)
		}
		defer lock.Release()
		_ = os.WriteFile(os.Getenv(lockReadyFileEnv), nil, 0o600)
		for i := 0; i < 1000; i++ {
			if _, err := os.Stat(os.Getenv(lockReleaseFileEnv)); err == nil {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		os.Exit(2)
	}
	if os.Getenv(fakeAppServerEnv) == "" {
		return
	}
	addr := ""
	for i, a := range os.Args {
		if a == "--listen" && i+1 < len(os.Args) {
			addr = strings.TrimPrefix(os.Args[i+1], "ws://")
		}
	}
	if addr == "" {
		if ready := os.Getenv(fakeTUIReadyFileEnv); ready != "" {
			signals := make(chan os.Signal, 1)
			signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
			if pidFile := os.Getenv(fakeTUIPIDFileEnv); pidFile != "" {
				_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
			}
			_ = os.WriteFile(ready, nil, 0o600)
			for {
				sig := <-signals
				if signalFile := os.Getenv(fakeTUISignalFileEnv); signalFile != "" {
					_ = os.WriteFile(signalFile,
						[]byte(strconv.Itoa(int(sig.(syscall.Signal)))), 0o600)
				}
				if os.Getenv(fakeTUIIgnoreSignalsEnv) == "" {
					signal.Stop(signals)
					os.Exit(0)
				}
			}
		}
		os.Exit(2)
	}
	if started := os.Getenv(startSignalFileEnv); started != "" {
		_ = os.WriteFile(started, nil, 0o600)
	}
	if pids := os.Getenv(fakeAppServerPIDsEnv); pids != "" {
		if file, err := os.OpenFile(pids, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600); err == nil {
			_, _ = fmt.Fprintf(file, "%d\n", os.Getpid())
			_ = file.Close()
		}
	}
	if helperPIDFile := os.Getenv(fakeAppServerHelperPIDEnv); helperPIDFile != "" {
		helper := exec.Command(os.Args[0])
		helper.Env = append(os.Environ(), fakeAppServerHelperEnv+"=1")
		if err := helper.Start(); err != nil {
			os.Exit(2)
		}
		_ = os.WriteFile(helperPIDFile, []byte(strconv.Itoa(helper.Process.Pid)), 0o600)
	}
	if startedFile := os.Getenv(fakeAppServerPauseFileEnv); startedFile != "" {
		_ = os.WriteFile(startedFile, nil, 0o600)
		for {
			time.Sleep(time.Hour)
		}
	}
	if dir := os.Getenv(fakeLoseFirstBindDirEnv); dir != "" {
		// Only the first child creates the marker; it names the address it lost.
		if marker, err := os.OpenFile(filepath.Join(dir, "lost"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600); err == nil {
			_, _ = marker.WriteString(addr)
			_ = marker.Close()
			for i := 0; i < 1000; i++ {
				if _, err := os.Stat(filepath.Join(dir, "release")); err == nil {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			os.Exit(1) // lost the bind — exactly what a losing launcher's child does
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		os.Exit(1)
	}
	defer ln.Close()
	if addrFile := os.Getenv(fakeAppServerListenAddrEnv); addrFile != "" {
		_ = os.WriteFile(addrFile, []byte(ln.Addr().String()), 0o600)
	}
	for { // hold the port until the parent kills us
		time.Sleep(time.Hour)
	}
}

func isLostPortRace(err error) bool {
	return err != nil && strings.Contains(err.Error(), errAppServerLostPortRace.Error())
}

func cleanupFakeAppServerGroups(t *testing.T, pidFile string) {
	t.Helper()
	t.Cleanup(func() {
		data, err := os.ReadFile(pidFile)
		if err != nil && !os.IsNotExist(err) {
			t.Errorf("read fake app-server PID registry: %v", err)
			return
		}
		for _, line := range strings.Fields(string(data)) {
			pid, err := strconv.Atoi(line)
			if err != nil || pid <= 0 {
				t.Errorf("invalid fake app-server PID %q in cleanup registry", line)
				continue
			}
			pgid, err := syscall.Getpgid(pid)
			if err == syscall.ESRCH {
				continue
			}
			if err != nil {
				t.Errorf("read fake app-server process group for pid %d: %v", pid, err)
				continue
			}
			if pgid != pid {
				t.Errorf("defect: fake app-server pid %d shares process group %d; group cleanup would kill the test runner instead of leaked helpers", pid, pgid)
				_ = syscall.Kill(pid, syscall.SIGKILL)
				continue
			}
			if err := killAppServerProcessGroup(pid); err != nil {
				t.Errorf("kill fake app-server process group %d: %v", pid, err)
				continue
			}
			waitForProcessGroupExit(t, pid)
		}
	})
}

func appServerPID(t *testing.T, wsURL string) int {
	t.Helper()
	_, port, err := parseWSURL(wsURL)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(appServerMetaPath(port))
	if err != nil {
		t.Fatal(err)
	}
	var meta struct {
		PID int `json:"pid"`
	}
	if err := json.Unmarshal(data, &meta); err != nil || meta.PID <= 0 {
		t.Fatalf("invalid app-server metadata for %s: pid=%d err=%v", wsURL, meta.PID, err)
	}
	return meta.PID
}

func readPIDFile(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid PID file %s: %q (err=%v)", path, data, err)
	}
	return pid
}

func waitForPIDExit(t *testing.T, process string, pid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); err == syscall.ESRCH {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%s pid %d survived launcher cleanup", process, pid)
}

func waitForProcessGroupExit(t *testing.T, pgid int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		err := syscall.Kill(-pgid, 0)
		if err == syscall.ESRCH {
			return
		}
		// On Darwin (XNU), kill(-pgid, 0) can transiently return EPERM while
		// the last process in the group is a zombie being reaped before the
		// pgrp disappears with ESRCH; keep polling until deadline.
		if err != nil && err != syscall.EPERM {
			t.Errorf("probe fake app-server process group %d after cleanup: %v", pgid, err)
			return
		}
		lastErr = err
		time.Sleep(10 * time.Millisecond)
	}
	if lastErr != nil {
		t.Errorf("probe fake app-server process group %d after cleanup: %v", pgid, lastErr)
		return
	}
	t.Errorf("defect: fake app-server process group %d survived test cleanup; it will become an orphan", pgid)
}
