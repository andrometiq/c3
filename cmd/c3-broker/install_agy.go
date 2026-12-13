package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/mode"
)

// runInstallAgy configures the host for C3 × Antigravity CLI:
//   - creates the plugin directory ~/.gemini/config/plugins/c3
//   - writes plugin.json, mcp_config.json (with eager hot tools), hooks.json
//     (SessionStart + PreInvocation + PreToolUse), rules/AGENTS.md, and skills/
//   - prints verification steps
func runInstallAgy(args []string) error {
	_ = args
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	return installAgyIntoHome(home)
}

func installAgyIntoHome(home string) error {
	pluginsDir := filepath.Join(home, ".gemini", "config", "plugins", "c3")
	if err := os.MkdirAll(pluginsDir, 0700); err != nil {
		return fmt.Errorf("failed to create plugin directory: %w", err)
	}

	// 1. Write plugin.json
	pluginJSON := `{
  "$schema": "https://antigravity.google/schemas/v1/plugin.json",
  "name": "c3",
  "version": "0.5.1",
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
	modeBlock := strings.TrimLeft(mode.Combined(telegram.New().Capabilities()), "\n")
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

	fmt.Printf("Successfully installed C3 plugin for Antigravity CLI at:\n  %s\n", pluginsDir)
	fmt.Printf("  skills: %d bundled (board + C3 slash commands)\n\n", len(agyPluginSkills))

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
	fmt.Println("  # Start Antigravity CLI:")
	fmt.Println("  agy")
	fmt.Println("  # in session: /c3-attach <topic> (the agent runs `c3-agy-adapter register` once to arm live push)")
	fmt.Println("  # Optional: show C3 topic + working/idle icon in Antigravity terminal tab titles:")
	fmt.Println(`  # add to ~/.gemini/antigravity-cli/settings.json: "title": {"type": "command", "command": "c3-broker agy-title"}`)
	fmt.Println()
	return nil
}
