package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallAgyAt_WritesValidPluginFiles(t *testing.T) {
	binDir := t.TempDir()
	adapterBin := filepath.Join(binDir, "c3-agy-adapter")
	brokerBin := filepath.Join(binDir, "c3-broker")
	for _, p := range []string{adapterBin, brokerBin} {
		if err := os.WriteFile(p, []byte("#!/bin/sh\nexit 0\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	pluginsDir := filepath.Join(t.TempDir(), "plugins", "c3")
	res, err := installAgyAt(pluginsDir)
	if err != nil {
		t.Fatalf("installAgyAt failed: %v", err)
	}
	if res.adapterWarning != "" {
		t.Fatalf("unexpected adapter warning: %q", res.adapterWarning)
	}
	if res.adapterPath != adapterBin {
		t.Fatalf("adapterPath = %q, want %q", res.adapterPath, adapterBin)
	}
	if res.brokerPath != brokerBin {
		t.Fatalf("brokerPath = %q, want %q", res.brokerPath, brokerBin)
	}

	// Verify plugin.json.
	var manifest agyPluginManifest
	raw, err := os.ReadFile(filepath.Join(pluginsDir, "plugin.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("plugin.json invalid: %v", err)
	}
	if manifest.Name != "c3" || manifest.Version == "" || manifest.Description == "" {
		t.Fatalf("manifest = %+v", manifest)
	}

	// Verify mcp_config.json uses resolved absolute path.
	var mcpCfg agyMCPConfig
	raw, err = os.ReadFile(filepath.Join(pluginsDir, "mcp_config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &mcpCfg); err != nil {
		t.Fatalf("mcp_config.json invalid: %v", err)
	}
	if got := mcpCfg.MCPServers["c3"].Command; got != adapterBin {
		t.Fatalf("mcp_config command = %q, want %q", got, adapterBin)
	}

	// Verify flat hooks.json with SessionStart and PreInvocation.
	var hooks map[string]agyHookSpec
	raw, err = os.ReadFile(filepath.Join(pluginsDir, "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &hooks); err != nil {
		t.Fatalf("hooks.json invalid: %v", err)
	}
	spec, ok := hooks["c3"]
	if !ok {
		t.Fatalf("hooks.json missing 'c3' entry: %s", raw)
	}
	wantCmd := brokerBin + " session-hook"
	for event, list := range map[string][]agyHookHandler{
		"SessionStart":  spec.SessionStart,
		"PreInvocation": spec.PreInvocation,
	} {
		if len(list) != 1 {
			t.Fatalf("%s has %d handlers, want 1", event, len(list))
		}
		if list[0].Type != "command" || list[0].Command != wantCmd || list[0].Timeout != 10 {
			t.Fatalf("%s handler = %+v, want command=%q timeout=10", event, list[0], wantCmd)
		}
	}

	// If agy CLI is available on PATH, validate the generated plugin strictly.
	if agyBin, err := exec.LookPath("agy"); err == nil {
		out, err := exec.Command(agyBin, "plugin", "validate", "--strict", pluginsDir).CombinedOutput()
		if err != nil {
			t.Fatalf("agy plugin validate --strict failed: %v\noutput:\n%s", err, string(out))
		}
	}
}

func TestInstallAgyAt_FallbacksWhenBinariesMissingFromPATH(t *testing.T) {
	t.Setenv("PATH", t.TempDir()) // empty PATH
	pluginsDir := filepath.Join(t.TempDir(), "c3")

	res, err := installAgyAt(pluginsDir)
	if err != nil {
		t.Fatalf("installAgyAt failed: %v", err)
	}
	if res.adapterWarning == "" {
		t.Fatal("expected warning when c3-agy-adapter is not on PATH")
	}
	if res.adapterPath != "c3-agy-adapter" {
		t.Fatalf("adapterPath = %q, want c3-agy-adapter fallback", res.adapterPath)
	}
	if !filepath.IsAbs(res.brokerPath) {
		t.Fatalf("brokerPath = %q, want os.Executable() absolute fallback", res.brokerPath)
	}
}

func TestRunInstallAgy_LegacyDirNoteAndTargetPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	legacyDir := filepath.Join(home, ".gemini", "antigravity-cli", "plugins", "c3")
	if err := os.MkdirAll(legacyDir, 0700); err != nil {
		t.Fatal(err)
	}

	out := captureStdout(t, func() {
		if err := runInstallAgy(nil); err != nil {
			t.Fatalf("runInstallAgy failed: %v", err)
		}
	})

	newDir := filepath.Join(home, ".gemini", "config", "plugins", "c3")
	if _, err := os.Stat(filepath.Join(newDir, "hooks.json")); err != nil {
		t.Fatalf("expected hooks.json in %s: %v", newDir, err)
	}
	if !strings.Contains(out, legacyDir) {
		t.Fatalf("expected legacy cleanup note mentioning %s, got:\n%s", legacyDir, out)
	}
}
