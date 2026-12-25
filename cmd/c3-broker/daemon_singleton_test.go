package main

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// daemonWithTelegram points runDaemon at empty folders, a config with Telegram
// and a stand-in for its API, whose calls it counts.
func daemonWithTelegram(t *testing.T) *atomic.Int32 {
	t.Helper()
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		fmt.Fprint(w, `{"ok":true,"result":[]}`)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("C3_TELEGRAM_API_URL", srv.URL)

	mfPath, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(mfPath), 0o700); err != nil {
		t.Fatal(err)
	}
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				BotToken:     "123:TESTTOKEN",
				DMChatID:     777,
				DefaultGroup: "main",
				Groups:       map[string]mappings.GroupConfig{"main": {ChatID: -100}},
			},
		},
		Mappings: map[string]mappings.Mapping{},
	}
	if err := mappings.Write(mfPath, mf); err != nil {
		t.Fatal(err)
	}
	return &hits
}

// The broker binds its socket first and answers on it once its channels are up:
// a session that reconnects at once gets its chat.
func TestRunDaemon_AnswersWithItsChannelsUp(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a process can't send itself SIGTERM on Windows")
	}
	daemonWithTelegram(t)
	ended := make(chan error, 1)
	go func() { ended <- runDaemon() }()

	first := make(chan ipc.AttachedMsg, 1)
	go func() {
		var conn *ipc.Conn
		for conn == nil && t.Context().Err() == nil {
			conn, _ = dialBroker(time.Minute)
		}
		if conn == nil {
			return
		}
		defer conn.Close()
		_ = conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, Build: "test", CLI: "claude", PID: os.Getpid(), CWD: "/x"})
		_ = conn.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Target: "dm"})
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			var msg ipc.AttachedMsg
			if json.Unmarshal(raw, &msg) == nil && msg.Op == ipc.OpAttached {
				first <- msg
				return
			}
		}
	}()
	select {
	case msg := <-first:
		if !msg.OK {
			t.Errorf("first attach refused: %s", msg.Err)
		}
	case err := <-ended:
		t.Fatalf("runDaemon ended: %v", err)
	case <-time.After(20 * time.Second):
		t.Fatal("no answer")
	}
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if err := self.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
}

func TestRunDaemon_SiblingListeningPreservesCapsAndSkipsChannels(t *testing.T) {
	apiHits := daemonWithTelegram(t)

	sockPath, err := broker.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	capsPath, err := broker.CapsFilePath()
	if err != nil {
		t.Fatal(err)
	}
	const wantCaps = "sighup-reload\npair-mode-start\n"
	if err := os.WriteFile(capsPath, []byte(wantCaps), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := runDaemon(); err != nil {
		t.Fatalf("runDaemon with live sibling: %v", err)
	}

	gotCaps, err := os.ReadFile(capsPath)
	if err != nil {
		t.Fatalf("sibling caps file lost after losing daemon exited: %v", err)
	}
	if string(gotCaps) != wantCaps {
		t.Fatalf("sibling caps file = %q; want %q", string(gotCaps), wantCaps)
	}
	if hits := apiHits.Load(); hits != 0 {
		t.Fatalf("losing daemon contacted Telegram API %d time(s) before Listen rejected it", hits)
	}
}

func TestRunStatus_DeadOrReleasedPidReportsNotRunning(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) { return nil, os.ErrNotExist }
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) { return nil, os.ErrNotExist }
	t.Cleanup(func() {
		statusFetchHealth, statusFetchClaims = oldHealth, oldClaims
	})

	pidFile, err := broker.PidFilePath()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("after AcquireSingleton and Release", func(t *testing.T) {
		lock, err := broker.AcquireSingleton(pidFile)
		if err != nil {
			t.Fatal(err)
		}
		lock.Release()

		if pid := runningBrokerPID(); pid != 0 {
			t.Fatalf("runningBrokerPID() after Release = %d; want 0", pid)
		}
		var statusErr error
		out := captureStdout(t, func() { statusErr = runStatus() })
		if statusErr != nil {
			t.Fatalf("runStatus: %v", statusErr)
		}
		if !strings.Contains(out, "not running") {
			t.Fatalf("runStatus after Release did not report not running:\n%s", out)
		}
	})

	t.Run("stale crashed dead pid", func(t *testing.T) {
		cmd := exec.Command("true")
		if err := cmd.Run(); err != nil {
			t.Fatal(err)
		}
		dead := cmd.Process.Pid
		if err := os.WriteFile(pidFile, []byte(strconv.Itoa(dead)+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if pid := runningBrokerPID(); pid != 0 {
			t.Fatalf("runningBrokerPID() on dead pid %d = %d; want 0", dead, pid)
		}
		var statusErr error
		out := captureStdout(t, func() { statusErr = runStatus() })
		if statusErr != nil {
			t.Fatalf("runStatus: %v", statusErr)
		}
		if !strings.Contains(out, "not running") {
			t.Fatalf("runStatus on stale dead pid %d believed broker lives:\n%s", dead, out)
		}
	})
}
