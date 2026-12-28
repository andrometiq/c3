//go:build linux

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

// brokerCommands are the commands that ask the running broker something.
var brokerCommands = map[string]func() error{
	"topics":     runTopics,
	"sessions":   func() error { return runSessions(nil) },
	"ping":       func() error { return runPing(nil) },
	"guest list": func() error { return runGuest([]string{"list"}) },
	"pair":       func() error { return runPair(nil) },
	"web link":   func() error { return runWeb([]string{"link"}) },
	"web ca":     func() error { return runWeb([]string{"ca"}) },
	"status": func() error {
		_, err := fetchHealthList()
		_, claims := fetchClaimsList()
		_, sessions := fetchUpgradeSessions()
		return errors.Join(err, claims, sessions)
	},
}

func isolateBroker(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", testutil.ShortTempDir(t))
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
}

func shortBrokerLimits(t *testing.T) {
	t.Helper()
	answer, send := brokerAnswerLimit, brokerSendLimit
	brokerAnswerLimit, brokerSendLimit = 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() { brokerAnswerLimit, brokerSendLimit = answer, send })
}

func TestNoCommandWaitsForeverForAHangingBroker(t *testing.T) {
	isolateBroker(t)
	shortBrokerLimits(t)
	standInBroker(t, nil)
	for name, run := range brokerCommands {
		t.Run(name, func(t *testing.T) {
			ended := make(chan error, 1)
			go func() { ended <- run() }()
			select {
			case err := <-ended:
				if !errors.Is(err, os.ErrDeadlineExceeded) || !strings.Contains(err.Error(), "didn't answer") {
					t.Errorf("it says %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("it still waits")
			}
		})
	}
}

func TestStatusAsksAHangingBrokerOnce(t *testing.T) {
	isolateBroker(t)
	health, claims, sessions := statusFetchHealth, statusFetchClaims, statusFetchSessions
	t.Cleanup(func() { statusFetchHealth, statusFetchClaims, statusFetchSessions = health, claims, sessions })
	asked := 0
	statusFetchHealth = func() (*ipc.HealthListMsg, error) { asked++; return nil, os.ErrDeadlineExceeded }
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) { asked++; return nil, os.ErrDeadlineExceeded }
	statusFetchSessions = func() ([]ipc.SessionEntry, error) { asked++; return nil, os.ErrDeadlineExceeded }
	out := captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Error(err)
		}
	})
	if asked != 1 || strings.Count(out, os.ErrDeadlineExceeded.Error()) != 2 {
		t.Errorf("asked %d times\n%s", asked, out)
	}
}

// A broker from before a command answers with an error, which must not read as an empty list. What the broker
// tells every session meanwhile is no answer either.
func TestAnOldBrokersErrorIsNoEmptyAnswer(t *testing.T) {
	isolateBroker(t)
	path, err := c3dir.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			accepted, err := listener.Accept()
			if err != nil {
				return
			}
			conn := ipc.NewConn(accepted)
			_, _ = conn.ReadFrame()
			_ = conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck})
			_, _ = conn.ReadFrame()
			_ = conn.WriteJSON(map[string]string{"op": "system_event"})
			_ = conn.WriteJSON(ipc.ErrorMsg{Op: ipc.OpError, Err: "op not implemented yet: x"})
		}
	}()
	for name, run := range brokerCommands {
		if err := run(); err == nil || !strings.Contains(err.Error(), "not implemented yet") || !strings.Contains(err.Error(), "c3-broker restart") {
			t.Errorf("%s says %v", name, err)
		}
	}
}

func TestACommandWithoutABrokerSaysSo(t *testing.T) {
	isolateBroker(t)
	if err := runTopics(); !errors.Is(err, errNoBroker) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("it says %v", err)
	}
}
