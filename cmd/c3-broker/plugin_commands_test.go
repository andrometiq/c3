package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/plugins/c3/skills"
)

const pluginCommandsDir = "../../plugins/c3/commands/"

// commandFile splits a plugin command file into its frontmatter lines and body.
func commandFile(t *testing.T, name string) ([]string, string) {
	t.Helper()
	data, err := os.ReadFile(pluginCommandsDir + name)
	if err != nil {
		t.Fatal(err)
	}
	frontmatter, body, ok := strings.Cut(strings.TrimPrefix(string(data), "---\n"), "\n---\n")
	if !ok {
		t.Fatalf("%s: no frontmatter", name)
	}
	return strings.Split(frontmatter, "\n"), body
}

func hasLine(lines []string, want string) bool {
	for _, line := range lines {
		if line == want {
			return true
		}
	}
	return false
}

// Claude Code runs a command file's shell line before the model sees it only
// in the !`cmd` form, and only when allowed-tools permits that exact command.
// A failed pre-run stops the command, so only commands whose failure output
// speaks for itself are pre-run.
func TestPluginCommandsPreRunTheirBrokerCommand(t *testing.T) {
	for file, command := range map[string]string{
		"ping.md":     "c3-broker ping",
		"sessions.md": "c3-broker sessions",
		"status.md":   "c3-broker status",
		"topics.md":   "c3-broker topics",
	} {
		frontmatter, body := commandFile(t, file)
		if !hasLine(frontmatter, "allowed-tools: Bash("+command+")") {
			t.Errorf("%s: frontmatter does not allow exactly Bash(%s)", file, command)
		}
		if !strings.Contains(body, "\n!`"+command+"`\n") {
			t.Errorf("%s: %q is not in the pre-run !`…` form", file, command)
		}
	}
}

// /c3:update and /c3:pair change state (binaries and broker; the allowlist), so
// they run only when the user types them, and the agent runs the command so it
// reads the recovery guidance on failure.
func TestPluginCommandsWithSideEffectsAreTypedOnly(t *testing.T) {
	for file, allowed := range map[string]string{
		"update.md": "Bash(c3-broker update)",
		"pair.md":   "Bash(c3-broker pair:*)",
	} {
		frontmatter, body := commandFile(t, file)
		if !hasLine(frontmatter, "disable-model-invocation: true") {
			t.Errorf("%s: the model can invoke it", file)
		}
		if !hasLine(frontmatter, "allowed-tools: "+allowed) {
			t.Errorf("%s: frontmatter does not allow exactly %s", file, allowed)
		}
		if strings.Contains(body, "\n!") {
			t.Errorf("%s: has a pre-run line; its failure guidance would never be read", file)
		}
	}
}

// A bare "!cmd" line is plain text that reads as if it already ran.
func TestPluginCommandsHaveNoBareBangLines(t *testing.T) {
	files, err := filepath.Glob(pluginCommandsDir + "*.md")
	if err != nil || len(files) == 0 {
		t.Fatalf("no command files: %v", err)
	}
	for _, path := range files {
		_, body := commandFile(t, filepath.Base(path))
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "!") && !strings.HasPrefix(line, "!`") {
				t.Errorf("%s: bare %q never runs", filepath.Base(path), line)
			}
		}
	}
}

func TestReloadConfigCommandsUseBrokerSubcommand(t *testing.T) {
	frontmatter, body := commandFile(t, "reload-config.md")
	if !hasLine(frontmatter, "allowed-tools: Bash(c3-broker reload-config)") {
		t.Errorf("reload-config.md: frontmatter does not allow Bash(c3-broker reload-config)")
	}
	if !strings.Contains(body, "c3-broker reload-config") {
		t.Errorf("reload-config.md: does not invoke c3-broker reload-config")
	}
	if strings.Contains(body, "/run/user/") {
		t.Errorf("reload-config.md: still hardcodes /run/user/ path")
	}

	foundAgy := false
	for _, skill := range agyPluginSkills {
		if skill.Name != "c3-reload-config" {
			continue
		}
		foundAgy = true
		if !strings.Contains(skill.Content, "c3-broker reload-config") {
			t.Errorf("agy skill c3-reload-config: does not invoke c3-broker reload-config")
		}
		if strings.Contains(skill.Content, "/run/user/") {
			t.Errorf("agy skill c3-reload-config: still hardcodes /run/user/ path")
		}
	}
	if !foundAgy {
		t.Fatal("agy skill c3-reload-config not found")
	}
}

// In T3 Code the plugin's own tools are off, and C3's come from the MCP server c3_t3. So each text that names a tool names
// both. T3 asks the user before attach, detach and output (D058, D068), which an allowed-tools line would end.
func TestPluginTextsWorkInClaudeCodeAndInT3(t *testing.T) {
	const own, inT3 = "mcp__plugin_c3_c3__", "mcp__c3_t3__"
	for file, tools := range map[string]struct {
		allowed string
		named   []string // in both forms
		says    string
	}{
		"attach.md":      {`allowed-tools: ["mcp__plugin_c3_c3__attach", "mcp__plugin_c3_c3__topics", "AskUserQuestion"]`, []string{"attach"}, "answer goes to the chat that asked"},
		"detach.md":      {`allowed-tools: ["mcp__plugin_c3_c3__detach"]`, []string{"detach"}, "In T3 Code"},
		"output.md":      {`allowed-tools: ["mcp__plugin_c3_c3__output"]`, []string{"output"}, "`asker`"},
		"on-the-go.md":   {`allowed-tools: ["mcp__plugin_c3_c3__attach", "AskUserQuestion"]`, []string{"attach"}, "answer goes to the chat that asked"},
		"off-the-go.md":  {`allowed-tools: ["mcp__plugin_c3_c3__detach"]`, []string{"detach"}, "answer goes to the chat that asked"},
		"magic-link.md":  {`allowed-tools: ["mcp__plugin_c3_c3__attach", "mcp__plugin_c3_c3__reply", "Read", "Write"]`, []string{"attach", "reply"}, "In T3 Code"},
		"fetch.md":       {`allowed-tools: ["mcp__plugin_c3_c3__fetch_queue"]`, nil, "waiting messages by itself"},
		"fetch-queue.md": {`allowed-tools: ["mcp__plugin_c3_c3__fetch_queue"]`, nil, "waiting messages by itself"},
		"status.md":      {"allowed-tools: Bash(c3-broker status)", nil, "answer goes to the chat that asked"},
	} {
		frontmatter, body := commandFile(t, file)
		if !hasLine(frontmatter, tools.allowed) {
			t.Errorf("%s: its allowed-tools changed: %q", file, frontmatter)
		}
		for _, tool := range tools.named {
			if !strings.Contains(body, "`"+own+tool+"`") || !strings.Contains(body, "`"+inT3+tool+"`") {
				t.Errorf("%s: it doesn't name %s for both", file, tool)
			}
		}
		if !strings.Contains(strings.ToLower(body), strings.ToLower(tools.says)) || !strings.Contains(body, "T3 Code") {
			t.Errorf("%s: it doesn't say how it is in T3 (%q)", file, tools.says)
		}
		if strings.Contains(body, inT3+"fetch_queue") || strings.Contains(body, inT3+"topics") {
			t.Errorf("%s: it names a tool that T3's agents don't have", file)
		}
	}

	files, err := filepath.Glob(pluginCommandsDir + "*.md")
	if err != nil || len(files) == 0 {
		t.Fatalf("no command files found: %v", err)
	}
	for _, file := range files {
		if frontmatter, _ := commandFile(t, filepath.Base(file)); strings.Contains(strings.Join(frontmatter, "\n"), inT3) {
			t.Errorf("%s: its head allows a tool of T3's", file)
		}
	}

	head, body, _ := strings.Cut(skills.Board, "\n---\n")
	for _, tool := range []string{own + "attach", inT3 + "attach"} {
		if !strings.Contains(body, "`"+tool+"`") {
			t.Errorf("the board skill doesn't name %s", tool)
		}
	}
	if strings.Contains(head, "allowed-tools") {
		t.Error("the board skill allows tools")
	}
}
