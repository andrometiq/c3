package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

// TestRunStatus_DegradedQueueCannotReadAsHealthy is an end-to-end mutation
// guard for the persistent CLI surface. Removing either the broker's
// QueueDegraded stamp or the c3-broker rendering branch makes this test name the
// same defect: a live broker that is destroying unattached messages reads as
// healthy in the command operators use to diagnose it.
func TestRunStatus_DegradedQueueCannotReadAsHealthy(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) {
		return &ipc.HealthListMsg{Op: ipc.OpHealthList, QueueDegraded: true}, nil
	}
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) {
		return &ipc.ClaimsListMsg{Op: ipc.OpClaimsList}, nil
	}
	t.Cleanup(func() {
		statusFetchHealth, statusFetchClaims = oldHealth, oldClaims
	})

	var statusErr error
	out := captureStdout(t, func() {
		statusErr = runStatus()
	})
	if statusErr != nil {
		t.Fatalf("runStatus: %v", statusErr)
	}
	if !strings.Contains(out, "durable queue: DISABLED") ||
		!strings.Contains(out, "inbound is held at Telegram and replayed when the broker restarts with a working queue; anything delivered live in the meantime will arrive again") {
		t.Fatalf("c3-broker status omitted the persistent durable-queue warning, so a live broker destroying unattached messages reads as healthy. Output:\n%s", out)
	}
}

func TestRunStatus_HealthyQueueDoesNotCryWolf(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) {
		return &ipc.HealthListMsg{Op: ipc.OpHealthList}, nil
	}
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) {
		return &ipc.ClaimsListMsg{Op: ipc.OpClaimsList}, nil
	}
	t.Cleanup(func() {
		statusFetchHealth, statusFetchClaims = oldHealth, oldClaims
	})

	var statusErr error
	out := captureStdout(t, func() {
		statusErr = runStatus()
	})
	if statusErr != nil {
		t.Fatalf("runStatus: %v", statusErr)
	}
	if strings.Contains(out, "durable queue: DISABLED") {
		t.Fatalf("c3-broker status warns that the durable queue is disabled when health_list says it is healthy, training operators to ignore the real warning. Output:\n%s", out)
	}
}

func TestRunStatusShowsRenderRoute(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) { return &ipc.HealthListMsg{}, nil }
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) {
		return &ipc.ClaimsListMsg{Claims: []ipc.ClaimEntry{{Channel: "telegram", HolderCLI: "claude", Connected: true,
			RenderState: ipc.RenderQueueOnly, RenderReason: "live push not confirmed"}}}, nil
	}
	t.Cleanup(func() { statusFetchHealth, statusFetchClaims = oldHealth, oldClaims })
	out := captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Fatal(err)
		}
	})
	if !strings.Contains(out, "Live route: queue-only (live push not confirmed)") {
		t.Fatalf("status: %s", out)
	}
}

func TestRunStatusShowsCrossSession(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) { return &ipc.HealthListMsg{}, nil }
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) {
		return &ipc.ClaimsListMsg{Claims: []ipc.ClaimEntry{{Channel: "telegram", HolderCLI: "claude", Connected: true,
			RenderState: "cross_session", RenderReason: "channel not registered; permission relay unavailable"}}}, nil
	}
	t.Cleanup(func() { statusFetchHealth, statusFetchClaims = oldHealth, oldClaims })
	out := captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Fatal(err)
		}
	})
	if !strings.Contains(out, "Live route: cross-session (channel not registered; permission relay unavailable)") {
		t.Fatalf("status: %s", out)
	}
}

// Channel health is combined reachability, not fetch health: the status line
// names the channel only.
func TestRunStatus_HealthLineNamesChannel(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())

	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	statusFetchHealth = func() (*ipc.HealthListMsg, error) {
		return &ipc.HealthListMsg{Op: ipc.OpHealthList, Health: []ipc.HealthEntry{
			{Channel: "telegram", State: "down", Consec: 2, Reason: "outbound send failing"},
			{Channel: "web", State: "up"},
		}}, nil
	}
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) {
		return &ipc.ClaimsListMsg{Op: ipc.OpClaimsList}, nil
	}
	t.Cleanup(func() {
		statusFetchHealth, statusFetchClaims = oldHealth, oldClaims
	})

	out := captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Errorf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, "• telegram: DOWN since") || !strings.Contains(out, "outbound send failing") ||
		!strings.Contains(out, "• web: UP") || strings.Contains(out, "fetch:") {
		t.Fatalf("health lines should name the channel, not fetch. Output:\n%s", out)
	}
}

func TestStatusNamesTheAddressTheWebChatWaitsFor(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	config := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", config)
	if err := os.MkdirAll(filepath.Join(config, "c3"), 0o700); err != nil {
		t.Fatal(err)
	}
	mappings := `{"schema_version":1,"channels":{"web":{"listen":"192.0.2.10:8371"}},"mappings":{}}`
	if err := os.WriteFile(filepath.Join(config, "c3", "mappings.json"), []byte(mappings), 0o600); err != nil {
		t.Fatal(err)
	}
	oldHealth, oldClaims := statusFetchHealth, statusFetchClaims
	t.Cleanup(func() { statusFetchHealth, statusFetchClaims = oldHealth, oldClaims })
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) { return &ipc.ClaimsListMsg{Op: ipc.OpClaimsList}, nil }
	for _, missing := range []string{"192.0.2.10:8371", ""} {
		statusFetchHealth = func() (*ipc.HealthListMsg, error) {
			return &ipc.HealthListMsg{Op: ipc.OpHealthList, WebMissingAddress: missing}, nil
		}
		out := captureStdout(t, func() {
			if err := runStatus(); err != nil {
				t.Error(err)
			}
		})
		if got := strings.Contains(out, "not reachable yet: this computer doesn't have the address 192.0.2.10:8371"); got != (missing != "") {
			t.Errorf("missing %q: said so %v, in:\n%s", missing, got, out)
		}
	}
}

func TestRunStatus_ListsBuiltInTTSByDefault(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	cfgDir := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfgDir)
	mfPath := filepath.Join(cfgDir, "c3", "mappings.json")
	if err := os.MkdirAll(filepath.Dir(mfPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(mfPath, []byte(`{"schema_version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}

	oldHealth, oldClaims, oldSessions := statusFetchHealth, statusFetchClaims, statusFetchSessions
	statusFetchHealth = func() (*ipc.HealthListMsg, error) { return &ipc.HealthListMsg{}, nil }
	statusFetchClaims = func() (*ipc.ClaimsListMsg, error) { return &ipc.ClaimsListMsg{}, nil }
	statusFetchSessions = func() ([]ipc.SessionEntry, error) { return nil, nil }
	t.Cleanup(func() {
		statusFetchHealth, statusFetchClaims, statusFetchSessions = oldHealth, oldClaims, oldSessions
	})

	out := captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Errorf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, "- stt        enabled=true") {
		t.Fatalf("expected built-in stt in status output:\n%s", out)
	}
	if !strings.Contains(out, "- tts        enabled=true") {
		t.Fatalf("default status omitted built-in tts plugin:\n%s", out)
	}

	if err := os.WriteFile(mfPath, []byte(`{"schema_version":1,"plugins":{"tts":{"enabled":false}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	out = captureStdout(t, func() {
		if err := runStatus(); err != nil {
			t.Errorf("runStatus: %v", err)
		}
	})
	if !strings.Contains(out, "- tts        enabled=false") {
		t.Fatalf("disabled tts not reported:\n%s", out)
	}
}
