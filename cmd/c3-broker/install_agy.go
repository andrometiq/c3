package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// runInstallAgy configures the host for C3 × Antigravity CLI:
//   - creates the plugin directory ~/.gemini/config/plugins/c3
//   - writes plugin.json, mcp_config.json, and flat hooks.json (SessionStart + PreInvocation)
//   - resolves absolute binary paths for c3-agy-adapter and c3-broker
//   - notes if a legacy ~/.gemini/antigravity-cli/plugins/c3 directory exists
func runInstallAgy(args []string) error {
	_ = args
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	pluginsDir := filepath.Join(home, ".gemini", "config", "plugins", "c3")
	res, err := installAgyAt(pluginsDir)
	if err != nil {
		return err
	}

	fmt.Printf("Successfully installed C3 plugin for Antigravity CLI at:\n  %s\n\n", pluginsDir)
	if res.adapterWarning != "" {
		fmt.Fprintf(os.Stderr, "warning: %s\n", res.adapterWarning)
	} else {
		fmt.Printf("adapter: %s\n", res.adapterPath)
	}
	fmt.Printf("broker:  %s\n", res.brokerPath)

	legacyDir := filepath.Join(home, ".gemini", "antigravity-cli", "plugins", "c3")
	if _, err := os.Stat(legacyDir); err == nil {
		fmt.Printf("\nnote: legacy plugin directory found at:\n  %s\n  Antigravity now loads plugins from ~/.gemini/config/plugins/.\n  You can remove the old copy with: rm -rf %s\n", legacyDir, legacyDir)
	}

	fmt.Println("\nNext:")
	fmt.Println("  # Start Antigravity CLI:")
	fmt.Println("  agy")
	fmt.Println("  # in session: attach name=<topic>")
	fmt.Println()
	return nil
}

type agyInstallResult struct {
	adapterPath    string
	brokerPath     string
	adapterWarning string
}

type agyPluginManifest struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	Description string `json:"description"`
}

type agyMCPServerConfig struct {
	Command string `json:"command"`
}

type agyMCPConfig struct {
	MCPServers map[string]agyMCPServerConfig `json:"mcpServers"`
}

type agyHookHandler struct {
	Type    string `json:"type"`
	Command string `json:"command"`
	Timeout int    `json:"timeout,omitempty"`
}

type agyHookSpec struct {
	SessionStart  []agyHookHandler `json:"SessionStart,omitempty"`
	PreInvocation []agyHookHandler `json:"PreInvocation,omitempty"`
}

func installAgyAt(pluginsDir string) (agyInstallResult, error) {
	if err := os.MkdirAll(pluginsDir, 0700); err != nil {
		return agyInstallResult{}, fmt.Errorf("failed to create plugin directory: %w", err)
	}

	var res agyInstallResult
	res.adapterPath = "c3-agy-adapter"
	if p, err := lookPath("c3-agy-adapter"); err != nil {
		res.adapterWarning = "c3-agy-adapter not on PATH — run: make build && make install"
	} else {
		if abs, aerr := filepath.Abs(p); aerr == nil {
			p = abs
		}
		res.adapterPath = p
	}

	res.brokerPath = resolveAgyBrokerPath()

	// 1. Write plugin.json
	manifest := agyPluginManifest{
		Name:        "c3",
		Version:     "0.1.0",
		Description: "C3 — command every coding agent you run, from one chat. Multiplexes sessions onto one Telegram bot.",
	}
	if err := writeJSONIndented(filepath.Join(pluginsDir, "plugin.json"), manifest, 0644); err != nil {
		return res, fmt.Errorf("failed to write plugin.json: %w", err)
	}

	// 2. Write mcp_config.json
	mcpCfg := agyMCPConfig{
		MCPServers: map[string]agyMCPServerConfig{
			"c3": {Command: res.adapterPath},
		},
	}
	if err := writeJSONIndented(filepath.Join(pluginsDir, "mcp_config.json"), mcpCfg, 0644); err != nil {
		return res, fmt.Errorf("failed to write mcp_config.json: %w", err)
	}

	// 3. Write flat Antigravity hooks.json (SessionStart + PreInvocation).
	hookCmd := formatShellCommand(res.brokerPath, "session-hook")
	handler := agyHookHandler{
		Type:    "command",
		Command: hookCmd,
		Timeout: 10,
	}
	hooks := map[string]agyHookSpec{
		"c3": {
			SessionStart:  []agyHookHandler{handler},
			PreInvocation: []agyHookHandler{handler},
		},
	}
	if err := writeJSONIndented(filepath.Join(pluginsDir, "hooks.json"), hooks, 0644); err != nil {
		return res, fmt.Errorf("failed to write hooks.json: %w", err)
	}

	return res, nil
}

func resolveAgyBrokerPath() string {
	if p, err := lookPath("c3-broker"); err == nil {
		if abs, aerr := filepath.Abs(p); aerr == nil {
			return abs
		}
		return p
	}
	if exe, err := os.Executable(); err == nil && exe != "" {
		if abs, aerr := filepath.Abs(exe); aerr == nil {
			return abs
		}
		return exe
	}
	return "c3-broker"
}

func writeJSONIndented(path string, v any, perm os.FileMode) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, perm)
}

func formatShellCommand(exe, subcmd string) string {
	if strings.ContainsAny(exe, " \t\n'\"\\$`!&;|<>()[]{}*?#") {
		return "'" + strings.ReplaceAll(exe, "'", `'\''`) + "' " + subcmd
	}
	return exe + " " + subcmd
}
