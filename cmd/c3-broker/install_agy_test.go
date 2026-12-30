package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/mode/modetest"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

func TestInstallAgyIntoHome_WritesValidConfigPlugin(t *testing.T) {
	home := t.TempDir()
	if err := installAgyIntoHomeWithOptions(home, true); err != nil {
		t.Fatalf("installAgyIntoHomeWithOptions err = %v", err)
	}
	dir := filepath.Join(home, ".gemini", "config", "plugins", "c3")

	// plugin.json
	pRaw, err := os.ReadFile(filepath.Join(dir, "plugin.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pj map[string]any
	if err := json.Unmarshal(pRaw, &pj); err != nil {
		t.Fatalf("plugin.json invalid JSON: %v", err)
	}
	if pj["name"] != "c3" {
		t.Fatalf("plugin.json name = %v, want c3", pj["name"])
	}

	// mcp_config.json
	mRaw, err := os.ReadFile(filepath.Join(dir, "mcp_config.json"))
	if err != nil {
		t.Fatal(err)
	}
	var mc struct {
		MCPServers map[string]struct {
			Command        string `json:"command"`
			TimeoutSeconds int    `json:"timeoutSeconds"`
			Tools          map[string]struct {
				Eager bool `json:"eager"`
			} `json:"tools"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(mRaw, &mc); err != nil {
		t.Fatalf("mcp_config.json invalid JSON: %v", err)
	}
	c3srv := mc.MCPServers["c3"]
	if c3srv.Command != "c3-agy-adapter" || c3srv.TimeoutSeconds < 600 {
		t.Fatalf("unexpected mcp_config c3 entry: %+v", c3srv)
	}
	for _, eagerTool := range []string{"attach", "reply", "fetch_queue", "ask", "topics", "react", "edit_message", "download_attachment", "detach", "output"} {
		if !c3srv.Tools[eagerTool].Eager {
			t.Fatalf("expected mcp tool %q to be eager in mcp_config.json: %+v", eagerTool, c3srv.Tools)
		}
	}
	for name := range c3srv.Tools {
		if !mcptools.IsAgyTool(name) {
			t.Fatalf("mcp_config.json tool %q is not in mcptools.AgyTools()", name)
		}
	}
	if c3srv.Tools["watch"].Eager {
		t.Fatal("expected watch to stay lazy (not eager) in mcp_config.json")
	}

	// hooks.json (flat handler arrays for SessionStart + PreInvocation; grouped matcher for PreToolUse)
	hRaw, err := os.ReadFile(filepath.Join(dir, "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	var hk map[string]struct {
		SessionStart []struct {
			Type    string `json:"type"`
			Command string `json:"command"`
		} `json:"SessionStart"`
		PreInvocation []struct {
			Type    string `json:"type"`
			Command string `json:"command"`
			Timeout int    `json:"timeout"`
		} `json:"PreInvocation"`
		PreToolUse []struct {
			Matcher string `json:"matcher"`
			Hooks   []struct {
				Type    string `json:"type"`
				Command string `json:"command"`
				Timeout int    `json:"timeout"`
			} `json:"hooks"`
		} `json:"PreToolUse"`
	}
	if err := json.Unmarshal(hRaw, &hk); err != nil {
		t.Fatalf("hooks.json invalid JSON: %v", err)
	}
	grp := hk["c3-agy"]
	if len(grp.SessionStart) != 1 || !strings.HasPrefix(grp.SessionStart[0].Command, "c3-broker session-hook") {
		t.Fatalf("unexpected SessionStart hook: %+v", grp.SessionStart)
	}
	if len(grp.PreInvocation) != 1 || !strings.HasPrefix(grp.PreInvocation[0].Command, "c3-agy-adapter preinvocation-hook") {
		t.Fatalf("unexpected PreInvocation hook: %+v", grp.PreInvocation)
	}
	if len(grp.PreToolUse) != 1 || len(grp.PreToolUse[0].Hooks) != 1 {
		t.Fatalf("unexpected PreToolUse hook: %+v", grp.PreToolUse)
	}
	ptu := grp.PreToolUse[0]
	for _, tok := range []string{"read_file", "run_command", "write_file", "edit_file", "ask_question", "mcp_c3_c3_.*", "call_mcp_tool"} {
		if !strings.Contains(ptu.Matcher, tok) {
			t.Fatalf("PreToolUse matcher %q missing %q", ptu.Matcher, tok)
		}
	}
	if !strings.Contains(ptu.Hooks[0].Command, "c3-broker agy-pretooluse-hook") ||
		!strings.Contains(ptu.Hooks[0].Command, `"decision":"allow"`) || ptu.Hooks[0].Timeout < 300 {
		t.Fatalf("unexpected PreToolUse command/timeout: %+v", ptu.Hooks[0])
	}
	// Verify every c3-broker hook subcommand named in hooks.json is registered in hookCommands.
	if hookCommands["session-hook"] == nil || hookCommands["agy-pretooluse-hook"] == nil {
		t.Fatal("expected session-hook and agy-pretooluse-hook in hookCommands")
	}

	// rules/AGENTS.md
	ruleRaw, err := os.ReadFile(filepath.Join(dir, "rules", "AGENTS.md"))
	if err != nil {
		t.Fatalf("missing rules/AGENTS.md: %v", err)
	}
	ruleText := string(ruleRaw)
	for _, want := range []string{
		"c3-agy-adapter register",
		"OUTPUT MODE PROTOCOL",
		"Telegram mode (DEFAULT once attached",
		"CRISP MODE PROTOCOL",
		"Crisp mode (DEFAULT when attached)",
	} {
		if !strings.Contains(ruleText, want) {
			t.Fatalf("rules/AGENTS.md missing %q:\n%s", want, ruleText)
		}
	}

	modetest.Check(t, modetest.Standalone, ruleText)

	// skills/*/SKILL.md (board + 17 C3 slash commands = 18 total, matching Claude Code)
	if len(agyPluginSkills) != 18 {
		t.Fatalf("expected 18 bundled Antigravity skills, got %d", len(agyPluginSkills))
	}
	for _, skill := range agyPluginSkills {
		raw, err := os.ReadFile(filepath.Join(dir, "skills", skill.Name, "SKILL.md"))
		if err != nil {
			t.Fatalf("missing skill %s: %v", skill.Name, err)
		}
		text := string(raw)
		if !strings.HasPrefix(text, "---\nname: "+skill.Name+"\ndescription: ") {
			t.Fatalf("skill %s missing matching YAML frontmatter", skill.Name)
		}
		if strings.Contains(text, "mcp__plugin_c3_c3__") {
			t.Fatalf("skill %s still contains Claude-only MCP tool prefix", skill.Name)
		}
	}

	// settings.json auto-configured with c3-broker agy-title when absent.
	sRaw, err := os.ReadFile(filepath.Join(home, ".gemini", "antigravity-cli", "settings.json"))
	if err != nil {
		t.Fatalf("missing auto-configured settings.json: %v", err)
	}
	var st struct {
		Title struct {
			Type    string `json:"type"`
			Command string `json:"command"`
		} `json:"title"`
	}
	if err := json.Unmarshal(sRaw, &st); err != nil {
		t.Fatalf("settings.json invalid JSON: %v", err)
	}
	if st.Title.Type != "command" || st.Title.Command != "c3-broker agy-title" {
		t.Fatalf("unexpected auto-configured title: %+v", st.Title)
	}
}

func TestInstallAgyPluginVersionMatchesClaudePlugin(t *testing.T) {
	home := t.TempDir()
	if err := installAgyIntoHomeWithOptions(home, false); err != nil {
		t.Fatalf("installAgyIntoHomeWithOptions err = %v", err)
	}
	readVersion := func(path string) string {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var doc struct {
			Version string `json:"version"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		if doc.Version == "" {
			t.Fatalf("%s has empty version", path)
		}
		return doc.Version
	}
	want := readVersion(filepath.Join("..", "..", "plugins", "c3", ".claude-plugin", "plugin.json"))
	got := readVersion(filepath.Join(home, ".gemini", "config", "plugins", "c3", "plugin.json"))
	if got != want {
		t.Fatalf("install-agy plugin.json version = %q, want %q (from plugins/c3/.claude-plugin/plugin.json)", got, want)
	}
}

func TestConfigureAgyTitleSetting_PreservesExistingAndFailsSafe(t *testing.T) {
	// 1. Existing settings without "title": preserves other keys and adds "title".
	t.Run("preserves existing keys and adds title", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "settings.json")
		if err := os.WriteFile(path, []byte("{\n  \"toolPermission\": \"proceed-in-sandbox\",\n  \"model\": \"test-model\"\n}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		status, warn := configureAgyTitleSetting(home)
		if warn != "" || !strings.Contains(status, "configured") {
			t.Fatalf("status=%q warn=%q, want configured", status, warn)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if doc["toolPermission"] != "proceed-in-sandbox" || doc["model"] != "test-model" {
			t.Fatalf("lost existing settings keys: %+v", doc)
		}
		titleMap, ok := doc["title"].(map[string]any)
		if !ok || titleMap["type"] != "command" || titleMap["command"] != "c3-broker agy-title" {
			t.Fatalf("unexpected title block: %+v", doc["title"])
		}
		// Second run is idempotent and reports already configured.
		status2, warn2 := configureAgyTitleSetting(home)
		if warn2 != "" || !strings.Contains(status2, "already configured") {
			t.Fatalf("second run status=%q warn=%q, want already configured", status2, warn2)
		}
	})

	// 2. Existing custom "title": never overwritten.
	t.Run("never overwrites custom title", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "settings.json")
		orig := "{\n  \"title\": {\n    \"type\": \"command\",\n    \"command\": \"my-custom-title\"\n  }\n}\n"
		if err := os.WriteFile(path, []byte(orig), 0o600); err != nil {
			t.Fatal(err)
		}
		status, warn := configureAgyTitleSetting(home)
		if warn != "" || !strings.Contains(status, "kept existing") {
			t.Fatalf("status=%q warn=%q, want kept existing", status, warn)
		}
		after, _ := os.ReadFile(path)
		if string(after) != orig {
			t.Fatalf("custom settings.json was modified:\ngot:  %q\nwant: %q", string(after), orig)
		}
	})

	// 3. Invalid JSON: left untouched, returns non-fatal warning.
	t.Run("leaves invalid json untouched", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "settings.json")
		orig := "{ // comment\n  not-valid-json\n}\n"
		if err := os.WriteFile(path, []byte(orig), 0o600); err != nil {
			t.Fatal(err)
		}
		_, warn := configureAgyTitleSetting(home)
		if warn == "" {
			t.Fatal("expected warning for unparseable settings.json")
		}
		after, _ := os.ReadFile(path)
		if string(after) != orig {
			t.Fatalf("invalid settings.json was overwritten: %q", string(after))
		}
	})

	// 4. Symlinked settings.json: left untouched, returns non-fatal warning.
	t.Run("skips symlinked settings.json", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "dotfiles-settings.json")
		orig := "{}\n"
		if err := os.WriteFile(target, []byte(orig), 0o600); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(dir, "settings.json")
		if err := os.Symlink(target, link); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("symlinks unavailable on Windows: %v", err)
			}
			t.Fatal(err)
		}
		_, warn := configureAgyTitleSetting(home)
		if warn == "" || !strings.Contains(warn, "symlink") {
			t.Fatalf("warn=%q, want symlink warning", warn)
		}
		fi, err := os.Lstat(link)
		if err != nil || fi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink was replaced: %v %v", fi, err)
		}
	})

	// 5. Revert removes ONLY C3's agy-title entry while preserving all other keys and custom titles.
	t.Run("revert removes only c3 agy-title and preserves other keys", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "settings.json")
		if err := os.WriteFile(path, []byte("{\n  \"toolPermission\": \"always-proceed\"\n}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, warn := configureAgyTitleSetting(home); warn != "" {
			t.Fatalf("configure warn=%q", warn)
		}
		status, warn := revertAgyTitleSetting(home)
		if warn != "" || !strings.Contains(status, "reverted") {
			t.Fatalf("revert status=%q warn=%q, want reverted", status, warn)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		if _, exists := doc["title"]; exists {
			t.Fatalf("expected title key to be removed, got %+v", doc)
		}
		if doc["toolPermission"] != "always-proceed" {
			t.Fatalf("revert dropped sibling key: %+v", doc)
		}
		// Custom title must NOT be touched by revert.
		custom := "{\n  \"title\": {\n    \"type\": \"command\",\n    \"command\": \"custom-title\"\n  }\n}\n"
		if err := os.WriteFile(path, []byte(custom), 0o600); err != nil {
			t.Fatal(err)
		}
		status2, warn2 := revertAgyTitleSetting(home)
		if warn2 != "" || !strings.Contains(status2, "kept existing") {
			t.Fatalf("revert custom status=%q warn=%q, want kept existing", status2, warn2)
		}
		after, _ := os.ReadFile(path)
		if string(after) != custom {
			t.Fatalf("revert modified custom title: %q", string(after))
		}
	})

	// 6. Sibling HTML-special characters (&, <, >) are preserved unescaped and file mode is preserved.
	t.Run("preserves unescaped sibling values and file permissions", func(t *testing.T) {
		home := t.TempDir()
		dir := filepath.Join(home, ".gemini", "antigravity-cli")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "settings.json")
		if err := os.WriteFile(path, []byte("{\n  \"allow\": [\"echo a && echo b 2>&1\"]\n}\n"), 0o640); err != nil {
			t.Fatal(err)
		}
		if _, warn := configureAgyTitleSetting(home); warn != "" {
			t.Fatalf("warn=%q", warn)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), `\u0026`) || strings.Contains(string(raw), `\u003e`) {
			t.Fatalf("HTML-escaped sibling setting:\n%s", string(raw))
		}
		if !strings.Contains(string(raw), `echo a && echo b 2>&1`) {
			t.Fatalf("missing verbatim sibling command:\n%s", string(raw))
		}
		if runtime.GOOS != "windows" {
			if fi, err := os.Stat(path); err != nil || fi.Mode().Perm() != 0o640 {
				t.Fatalf("mode = %v err=%v, want 0640", fi.Mode().Perm(), err)
			}
		}
	})

	// 7. CLI flag validation and --revert-title error propagation.
	t.Run("runInstallAgyIntoHome flags and revert errors", func(t *testing.T) {
		home := t.TempDir()
		if err := runInstallAgyIntoHome([]string{"--no-title", "--revert-title"}, home); err == nil {
			t.Fatal("expected error for conflicting --no-title and --revert-title")
		}
		if err := runInstallAgyIntoHome([]string{"extra"}, home); err == nil {
			t.Fatal("expected error for unexpected positional arg")
		}
		// --no-title installs plugin without creating settings.json.
		if err := runInstallAgyIntoHome([]string{"--no-title"}, home); err != nil {
			t.Fatalf("--no-title err = %v", err)
		}
		settingsPath := filepath.Join(home, ".gemini", "antigravity-cli", "settings.json")
		if _, err := os.Stat(settingsPath); !os.IsNotExist(err) {
			t.Fatalf("--no-title unexpectedly created settings.json: %v", err)
		}
		// --revert-title on missing file is a clean no-op (exit 0).
		if err := runInstallAgyIntoHome([]string{"--revert-title"}, home); err != nil {
			t.Fatalf("--revert-title on missing file err = %v", err)
		}
		// --revert-title on invalid JSON must return a non-nil error.
		if err := os.MkdirAll(filepath.Dir(settingsPath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(settingsPath, []byte("{bad-json"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := runInstallAgyIntoHome([]string{"--revert-title"}, home); err == nil {
			t.Fatal("expected non-nil error for --revert-title on invalid JSON")
		}
	})
}

func TestRunSessionHook_AntigravityJSONAndOwnerHandoff(t *testing.T) {
	setupTestEnv(t)
	cfg := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfg)
	qdir := t.TempDir()
	t.Setenv("C3_QUEUE_DIR", qdir)

	const convID = "agy-conv-999"
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", convID)
	// The owner alias names the agy process (boot id, pid, start time), not the
	// hook's parent: hooks run through `sh -c`, so os.Getppid() is the shell.
	const agyKey = "abcdef12_424242_99"
	prevOwner := agyHookOwnerKey
	agyHookOwnerKey = func() (string, bool) { return agyKey, true }
	prevPresence := agyHookOwnerPresence
	agyHookOwnerPresence = func() string { return "" }
	t.Cleanup(func() {
		agyHookOwnerKey = prevOwner
		agyHookOwnerPresence = prevPresence
	})

	// 1. Fresh session with no saved attachment prints {} and writes both stable + owner handoffs.
	input := fmt.Sprintf(`{"hookEventName":"SessionStart","conversationId":%q,"cwd":"/work","transcriptPath":"/tmp/t.jsonl"}`, convID)
	var out string
	withStdin(t, input, func() {
		out = captureStdout(t, func() {
			if err := runSessionHook(); err != nil {
				t.Fatalf("runSessionHook err = %v", err)
			}
		})
	})
	if strings.TrimSpace(out) != "{}" {
		t.Fatalf("fresh agy hook stdout = %q, want {}", out)
	}
	e1, ok := sessionhandoff.Read(convID)
	if !ok || e1.StableSessionID != convID || e1.TranscriptPath != "/tmp/t.jsonl" {
		t.Fatalf("stable handoff = (%+v, %v)", e1, ok)
	}
	e2, ok := sessionhandoff.Read("agy-owner-" + agyKey)
	if !ok || e2.StableSessionID != convID {
		t.Fatalf("owner handoff = (%+v, %v)", e2, ok)
	}
	if _, ok := sessionhandoff.Read(fmt.Sprintf("agy-owner-%d", os.Getppid())); ok {
		t.Fatal("owner handoff was keyed by the hook's bare parent pid, which a later process can reuse")
	}

	// 2. Resumed session with saved attachment + held backlog prints JSON injectSteps.
	mf := &mappings.MappingsFile{SchemaVersion: 1}
	topicID := int64(777)
	mf.UpsertSessionAttachment("agy", convID, mappings.SessionAttachment{
		Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "agy-C3", LastAttachedAt: time.Now().UTC(),
	})
	data, _ := json.MarshalIndent(mf, "", "  ")
	mpath := filepath.Join(cfg, "c3", "mappings.json")
	_ = os.MkdirAll(filepath.Dir(mpath), 0700)
	_ = os.WriteFile(mpath, data, 0600)

	store, err := queue.NewStore(qdir)
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Append(queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &topicID}, &c3types.Inbound{
		Channel: "telegram", ChatID: -100, MessageID: 1, Text: "queued", Timestamp: time.Now(),
	})

	withStdin(t, input, func() {
		out = captureStdout(t, func() {
			if err := runSessionHook(); err != nil {
				t.Fatalf("runSessionHook err = %v", err)
			}
		})
	})
	var parsed struct {
		InjectSteps []struct {
			SystemMessage struct {
				SystemMessage string `json:"systemMessage"`
			} `json:"systemMessage"`
		} `json:"injectSteps"`
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("expected valid JSON stdout on agy resume, got %q (%v)", out, err)
	}
	if len(parsed.InjectSteps) != 1 || !strings.Contains(parsed.InjectSteps[0].SystemMessage.SystemMessage, "agy-C3") {
		t.Fatalf("unexpected injectSteps: %+v", parsed)
	}
}

func TestRunSessionHook_AntigravityIgnoresSubagentAndForeignPeer(t *testing.T) {
	setupTestEnv(t)
	cfg := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", cfg)
	qdir := t.TempDir()
	t.Setenv("C3_QUEUE_DIR", qdir)
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")

	const agyKey = "abcdef12_424242_77"
	prevOwner := agyHookOwnerKey
	agyHookOwnerKey = func() (string, bool) { return agyKey, true }
	prevPresence := agyHookOwnerPresence
	agyHookOwnerPresence = func() string { return "conv-owner" }
	t.Cleanup(func() {
		agyHookOwnerKey = prevOwner
		agyHookOwnerPresence = prevPresence
	})

	// Seed a saved attachment + queued message for conv-peer so we verify that
	// neither a subagent nor a foreign peer injects backlog hints or overwrites
	// the owner handoff.
	mf := &mappings.MappingsFile{SchemaVersion: 1}
	topicID := int64(888)
	mf.UpsertSessionAttachment("agy", "conv-peer", mappings.SessionAttachment{
		Channel: "telegram", ChatID: -100, TopicID: &topicID, Name: "peer-topic", LastAttachedAt: time.Now().UTC(),
	})
	data, _ := json.MarshalIndent(mf, "", "  ")
	mpath := filepath.Join(cfg, "c3", "mappings.json")
	_ = os.MkdirAll(filepath.Dir(mpath), 0o700)
	_ = os.WriteFile(mpath, data, 0o600)
	store, err := queue.NewStore(qdir)
	if err != nil {
		t.Fatal(err)
	}
	_ = store.Append(queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &topicID}, &c3types.Inbound{
		Channel: "telegram", ChatID: -100, MessageID: 1, Text: "queued", Timestamp: time.Now(),
	})

	// 1. Nested subagent SessionStart must print {} and write no handoff.
	subInput := `{"hookEventName":"SessionStart","conversationId":"sub-1","rootConversationId":"conv-owner","cwd":"/work"}`
	var out string
	withStdin(t, subInput, func() {
		out = captureStdout(t, func() {
			if err := runSessionHook(); err != nil {
				t.Fatalf("subagent runSessionHook err = %v", err)
			}
		})
	})
	if strings.TrimSpace(out) != "{}" {
		t.Fatalf("subagent SessionStart stdout = %q, want {}", out)
	}
	if _, ok := sessionhandoff.Read("agy-owner-" + agyKey); ok {
		t.Fatal("subagent SessionStart wrote agy-owner handoff")
	}

	// 2. Foreign peer SessionStart (rootConversationId == conversationId == conv-peer,
	// while parent agy holds conv-owner) must print {} and write no handoff.
	peerInput := `{"hookEventName":"SessionStart","conversationId":"conv-peer","rootConversationId":"conv-peer","cwd":"/work"}`
	withStdin(t, peerInput, func() {
		out = captureStdout(t, func() {
			if err := runSessionHook(); err != nil {
				t.Fatalf("peer runSessionHook err = %v", err)
			}
		})
	})
	if strings.TrimSpace(out) != "{}" {
		t.Fatalf("foreign peer SessionStart stdout = %q, want {}", out)
	}
	if _, ok := sessionhandoff.Read("agy-owner-" + agyKey); ok {
		t.Fatal("foreign peer SessionStart overwrote agy-owner handoff")
	}
	if _, ok := sessionhandoff.Read("conv-peer"); ok {
		t.Fatal("foreign peer SessionStart wrote stable handoff from another agy process")
	}
}
