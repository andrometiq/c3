package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func writeHostFile(t *testing.T, content string, path ...string) string {
	t.Helper()
	file := filepath.Join(path...)
	if err := os.MkdirAll(filepath.Dir(file), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return file
}

func TestAnUpdateRenewsC3sFilesOfEveryHost(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", "")
	t.Setenv("XDG_STATE_HOME", "") // no T3 of this machine's
	plugin := writeHostFile(t, "{}", home, ".gemini", "config", "plugins", "c3", "plugin.json")
	cursor := writeHostFile(t, cursorFetchCommandTitle+"old", home, ".cursor", "commands", "c3-fetch.md")
	own := writeHostFile(t, "my own fetch, not C3's", home, ".cursor", "commands", "fetch.md")
	servers := writeHostFile(t, `{"mcpServers":{}}`, home, ".cursor", "mcp.json")
	skill := writeHostFile(t, "old", home, ".deepagents", "agent", "skills", "c3-attach", "SKILL.md")
	codex := writeHostFile(t, "mine\n"+agentsMdBlockStart+"\nold\n"+agentsMdBlockEnd+"\nmine too\n", home, ".codex", "AGENTS.md")
	if err := refreshHosts(); err != nil {
		t.Fatal(err)
	}
	if text := readSettingsText(t, plugin); !strings.Contains(text, `"name": "c3"`) {
		t.Errorf("Antigravity: %s", text)
	}
	if text := readSettingsText(t, cursor); text != cursorFetchCommandMarkdown {
		t.Errorf("Cursor: %s", text)
	}
	if text := readSettingsText(t, skill); text != dcodeSkills[0].body {
		t.Errorf("dcode: %s", text)
	}
	if text := readSettingsText(t, codex); strings.Contains(text, "old\n") || !strings.HasPrefix(text, "mine\n") || !strings.HasSuffix(text, "\nmine too\n") {
		t.Errorf("Codex: %s", text)
	}
	// Who took C3 out of Cursor, or has a command of that name, doesn't get C3's back with an update.
	if readSettingsText(t, own) != "my own fetch, not C3's" || readSettingsText(t, servers) != `{"mcpServers":{}}` {
		t.Error("it changed what isn't C3's")
	}
}

func TestAnUpdateAddsC3ToNoHost(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("CODEX_HOME", "")
	t.Setenv("XDG_STATE_HOME", "") // no T3 of this machine's
	writeHostFile(t, "mine\n", home, ".codex", "AGENTS.md")
	if err := refreshHosts(); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(home)
	if err != nil || len(entries) != 1 || readSettingsText(t, filepath.Join(home, ".codex", "AGENTS.md")) != "mine\n" {
		t.Errorf("%v, %v", entries, err)
	}
}

// The broker that runs the update has the old files; the one on disk has the new ones.
func TestAnUpdateLetsTheNewBrokerRenewTheFiles(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a shell script stands in for the new broker")
	}
	folder := t.TempDir()
	program := writeHostFile(t, "#!/bin/sh\necho \"$@\" > '"+folder+"/asked'\n", folder, "c3-broker")
	if err := os.Chmod(program, 0o700); err != nil {
		t.Fatal(err)
	}
	refreshHostsWith(program)
	if asked := readSettingsText(t, filepath.Join(folder, "asked")); asked != "refresh-hosts\n" {
		t.Errorf("it was asked for %q", asked)
	}
}
