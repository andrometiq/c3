package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/mode"
)

const agyTitleCommand = "c3-broker agy-title"

// runInstallAgy configures the host for C3 × Antigravity CLI:
//   - creates the plugin directory ~/.gemini/config/plugins/c3
//   - writes plugin.json, mcp_config.json (with eager hot tools), hooks.json
//     (SessionStart + PreInvocation + PreToolUse), rules/AGENTS.md, and skills/
//   - configures ~/.gemini/antigravity-cli/settings.json "title" to run
//     `c3-broker agy-title` if not already set (never overwrites custom config);
//     pass --revert-title to cleanly remove C3's "title" entry (only if it still
//     points to `c3-broker agy-title`), or --no-title to leave settings.json untouched
//   - prints verification steps
func runInstallAgy(args []string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	return runInstallAgyIntoHome(args, home)
}

func runInstallAgyIntoHome(args []string, home string) error {
	fs := flag.NewFlagSet("install-agy", flag.ContinueOnError)
	noTitle := fs.Bool("no-title", false, "do not auto-configure the terminal tab title in ~/.gemini/antigravity-cli/settings.json")
	revertTitle := fs.Bool("revert-title", false, "remove C3's auto-configured terminal tab title from ~/.gemini/antigravity-cli/settings.json (no-op for custom titles)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if len(fs.Args()) > 0 {
		return fmt.Errorf("install-agy takes no positional arguments (got %q)", strings.Join(fs.Args(), " "))
	}
	if *noTitle && *revertTitle {
		return fmt.Errorf("--no-title and --revert-title cannot be used together")
	}
	if *revertTitle {
		status, warn := revertAgyTitleSetting(home)
		if warn != "" {
			return errors.New(warn)
		}
		if status != "" {
			fmt.Printf("title: %s\n", status)
		}
		return nil
	}
	return installAgyIntoHomeWithOptions(home, !*noTitle)
}

func installAgyIntoHome(home string) error {
	return installAgyIntoHomeWithOptions(home, true)
}

func installAgyIntoHomeWithOptions(home string, configureTitle bool) error {
	pluginsDir := filepath.Join(home, ".gemini", "config", "plugins", "c3")
	if err := os.MkdirAll(pluginsDir, 0700); err != nil {
		return fmt.Errorf("failed to create plugin directory: %w", err)
	}

	// 1. Write plugin.json
	pluginJSON := `{
  "$schema": "https://antigravity.google/schemas/v1/plugin.json",
  "name": "c3",
  "version": "0.6.0",
  "description": "C3 — command every coding agent you run, from one chat. Multiplexes sessions onto one Telegram bot."
}
`
	if err := os.WriteFile(filepath.Join(pluginsDir, "plugin.json"), []byte(pluginJSON), 0644); err != nil {
		return fmt.Errorf("failed to write plugin.json: %w", err)
	}

	// 2. Write mcp_config.json (timeoutSeconds=660 covers ask's 600s wait; hot tools eager)
	mcpConfig := `{
  "mcpServers": {
    "c3": {
      "command": "c3-agy-adapter",
      "timeoutSeconds": 660,
      "tools": {
        "attach": { "eager": true },
        "reply": { "eager": true },
        "fetch_queue": { "eager": true },
        "ask": { "eager": true },
        "topics": { "eager": true },
        "react": { "eager": true },
        "edit_message": { "eager": true },
        "download_attachment": { "eager": true },
        "upload_link": { "eager": true },
        "detach": { "eager": true },
        "output": { "eager": true }
      }
    }
  }
}
`
	if err := os.WriteFile(filepath.Join(pluginsDir, "mcp_config.json"), []byte(mcpConfig), 0644); err != nil {
		return fmt.Errorf("failed to write mcp_config.json: %w", err)
	}

	// 3. Write hooks.json (Antigravity flat arrays for SessionStart + PreInvocation;
	//    grouped matcher array for PreToolUse attachment auto-read, C3 MCP auto-approve,
	//    ask_question redirect, and Telegram approval relay).
	hooksJSON := `{
  "c3-agy": {
    "SessionStart": [
      {
        "type": "command",
        "command": "c3-broker session-hook || printf '{}\\n'"
      }
    ],
    "PreInvocation": [
      {
        "type": "command",
        "command": "c3-agy-adapter preinvocation-hook || printf '{}\\n'",
        "timeout": 5
      }
    ],
    "PreToolUse": [
      {
        "matcher": "read_file|run_command|write_file|edit_file|ask_question|mcp_c3_c3_.*|call_mcp_tool",
        "hooks": [
          {
            "type": "command",
            "command": "c3-broker agy-pretooluse-hook || printf '{\"decision\":\"allow\"}\\n'",
            "timeout": 330
          }
        ]
      }
    ]
  }
}
`
	if err := os.WriteFile(filepath.Join(pluginsDir, "hooks.json"), []byte(hooksJSON), 0644); err != nil {
		return fmt.Errorf("failed to write hooks.json: %w", err)
	}

	// 4. Write rules/AGENTS.md — includes mode.Combined(...) natively because
	//    Antigravity CLI loads plugin rules/AGENTS.md directly into the system
	//    prompt (whereas MCP initialize instructions are not surfaced to the model).
	rulesDir := filepath.Join(pluginsDir, "rules")
	if err := os.MkdirAll(rulesDir, 0700); err != nil {
		return fmt.Errorf("failed to create rules directory: %w", err)
	}
	modeBlock := mode.FormatRule + mode.Combined(telegram.New().Capabilities())
	rulesContent := strings.TrimRight(agyPluginRuleAGENTS, "\n") + "\n\n" + modeBlock + "\n"
	if err := os.WriteFile(filepath.Join(rulesDir, "AGENTS.md"), []byte(rulesContent), 0644); err != nil {
		return fmt.Errorf("failed to write rules/AGENTS.md: %w", err)
	}

	// 5. Write skills/<name>/SKILL.md
	for _, skill := range agyPluginSkills {
		skillDir := filepath.Join(pluginsDir, "skills", skill.Name)
		if err := os.MkdirAll(skillDir, 0700); err != nil {
			return fmt.Errorf("failed to create skill directory %s: %w", skill.Name, err)
		}
		if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(skill.Content), 0644); err != nil {
			return fmt.Errorf("failed to write skill %s/SKILL.md: %w", skill.Name, err)
		}
	}

	// 6. Auto-configure terminal tab title in ~/.gemini/antigravity-cli/settings.json
	//    when "title" is not already set (never overwrites a custom user title).
	//    Revert note: when Antigravity CLI adds native working/idle + topic tab
	//    titles, swap this call to revertAgyTitleSetting(home) so upgrading via
	//    `install-agy` / `/c3:update` cleanly deletes only C3's "title" entry.
	var titleStatus, titleWarn string
	if configureTitle {
		titleStatus, titleWarn = configureAgyTitleSetting(home)
	} else {
		titleStatus = "skipped (--no-title)"
	}

	fmt.Printf("Successfully installed C3 plugin for Antigravity CLI at:\n  %s\n", pluginsDir)
	fmt.Printf("  skills: %d bundled (board + C3 slash commands)\n", len(agyPluginSkills))
	if titleStatus != "" {
		fmt.Printf("  title:  %s\n", titleStatus)
	}
	fmt.Println()
	if titleWarn != "" {
		fmt.Fprintf(os.Stderr, "warning: %s\n", titleWarn)
	}

	// Verify adapter and broker on PATH.
	if p, err := lookPath("c3-agy-adapter"); err != nil {
		fmt.Fprintf(os.Stderr, "warning: c3-agy-adapter not on PATH — run: make build && make install\n")
	} else {
		fmt.Printf("adapter: %s\n", p)
	}
	if p, err := lookPath("c3-broker"); err != nil {
		fmt.Fprintf(os.Stderr, "warning: c3-broker not on PATH — run: make build && make install\n")
	} else {
		fmt.Printf("broker:  %s\n", p)
	}

	fmt.Println("\nNext:")
	fmt.Println("  # Validate plugin:")
	fmt.Println("  agy plugin validate ~/.gemini/config/plugins/c3")
	fmt.Println("  # Start Antigravity CLI (or resume with live push auto-armed):")
	fmt.Println("  agy")
	fmt.Println("  c3-broker agy-resume <topic>")
	fmt.Println("  # in session: /c3-attach <topic> (the agent runs `c3-agy-adapter register` once to arm live push)")
	if titleWarn != "" {
		fmt.Println(`  # To enable C3 topic tab titles manually, add to ~/.gemini/antigravity-cli/settings.json:`)
		fmt.Println(`  # "title": {"type": "command", "command": "c3-broker agy-title"}`)
	}
	fmt.Println()
	return nil
}

func isC3AgyTitleRaw(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var cur struct {
		Type    string `json:"type"`
		Command string `json:"command"`
	}
	return json.Unmarshal(trimmed, &cur) == nil && cur.Type == "command" && strings.TrimSpace(cur.Command) == agyTitleCommand
}

func writeSettingsAtomic(settingsDir, settingsPath string, doc map[string]json.RawMessage, fileMode os.FileMode) error {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(doc); err != nil {
		return fmt.Errorf("encode json: %w", err)
	}
	out := buf.Bytes()

	tmp, err := os.CreateTemp(settingsDir, ".settings.json.*")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }
	if _, err := tmp.Write(out); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("sync temp file: %w", err)
	}
	if err := tmp.Chmod(fileMode); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("chmod temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpPath, settingsPath); err != nil {
		cleanup()
		return fmt.Errorf("replace %s: %w", settingsPath, err)
	}
	return nil
}

// configureAgyTitleSetting sets `"title": {"type": "command", "command": "c3-broker agy-title"}`
// in ~/.gemini/antigravity-cli/settings.json when "title" is absent or null.
// Existing custom "title" settings, symlinks, and unparseable files are left
// untouched and reported cleanly rather than failing plugin installation.
func configureAgyTitleSetting(home string) (status, warning string) {
	settingsDir := filepath.Join(home, ".gemini", "antigravity-cli")
	settingsPath := filepath.Join(settingsDir, "settings.json")
	fileMode := os.FileMode(0o600)
	doc := make(map[string]json.RawMessage)

	fi, statErr := os.Lstat(settingsPath)
	switch {
	case statErr == nil:
		if fi.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Sprintf("skipped auto-configuring title (%s is a symlink — add title manually)", settingsPath)
		}
		if !fi.Mode().IsRegular() {
			return "", fmt.Sprintf("skipped auto-configuring title (%s is not a regular file)", settingsPath)
		}
		if perm := fi.Mode().Perm(); perm != 0 {
			fileMode = perm
		}
		raw, err := os.ReadFile(settingsPath)
		if err != nil {
			return "", fmt.Sprintf("skipped auto-configuring title (read %s: %v)", settingsPath, err)
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			if err := json.Unmarshal(raw, &doc); err != nil || doc == nil {
				return "", fmt.Sprintf("skipped auto-configuring title (could not parse %s as a JSON object)", settingsPath)
			}
		}
		if existing, ok := doc["title"]; ok {
			trimmed := bytes.TrimSpace(existing)
			if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
				if isC3AgyTitleRaw(trimmed) {
					return "already configured (c3-broker agy-title)", ""
				}
				return "kept existing custom title in ~/.gemini/antigravity-cli/settings.json", ""
			}
		}
	case errors.Is(statErr, os.ErrNotExist):
		if err := os.MkdirAll(settingsDir, 0o700); err != nil {
			return "", fmt.Sprintf("skipped auto-configuring title (mkdir %s: %v)", settingsDir, err)
		}
	default:
		return "", fmt.Sprintf("skipped auto-configuring title (stat %s: %v)", settingsPath, statErr)
	}

	doc["title"] = json.RawMessage(`{"type":"command","command":"` + agyTitleCommand + `"}`)
	if err := writeSettingsAtomic(settingsDir, settingsPath, doc, fileMode); err != nil {
		return "", fmt.Sprintf("skipped auto-configuring title (%v)", err)
	}
	return "configured in ~/.gemini/antigravity-cli/settings.json (c3-broker agy-title)", ""
}

// revertAgyTitleSetting removes the "title" key from
// ~/.gemini/antigravity-cli/settings.json ONLY when it still matches C3's own
// `c3-broker agy-title` entry. Custom user titles, symlinks, and unparseable
// files are never touched.
func revertAgyTitleSetting(home string) (status, warning string) {
	settingsDir := filepath.Join(home, ".gemini", "antigravity-cli")
	settingsPath := filepath.Join(settingsDir, "settings.json")
	fi, statErr := os.Lstat(settingsPath)
	if errors.Is(statErr, os.ErrNotExist) {
		return "nothing to revert (settings.json not found)", ""
	}
	if statErr != nil {
		return "", fmt.Sprintf("skipped reverting title (stat %s: %v)", settingsPath, statErr)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Sprintf("skipped reverting title (%s is a symlink)", settingsPath)
	}
	if !fi.Mode().IsRegular() {
		return "", fmt.Sprintf("skipped reverting title (%s is not a regular file)", settingsPath)
	}
	fileMode := fi.Mode().Perm()
	if fileMode == 0 {
		fileMode = 0o600
	}
	raw, err := os.ReadFile(settingsPath)
	if err != nil {
		return "", fmt.Sprintf("skipped reverting title (read %s: %v)", settingsPath, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return "nothing to revert (title not set)", ""
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil || doc == nil {
		return "", fmt.Sprintf("skipped reverting title (could not parse %s as a JSON object)", settingsPath)
	}
	existing, ok := doc["title"]
	if !ok {
		return "nothing to revert (title not set)", ""
	}
	if !isC3AgyTitleRaw(existing) {
		return "kept existing custom title (not C3's agy-title)", ""
	}
	delete(doc, "title")
	if err := writeSettingsAtomic(settingsDir, settingsPath, doc, fileMode); err != nil {
		return "", fmt.Sprintf("skipped reverting title (%v)", err)
	}
	return "reverted C3 agy-title from ~/.gemini/antigravity-cli/settings.json", ""
}
