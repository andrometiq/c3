package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/Andrometiq/c3/internal/t3"
)

const (
	t3AgyPluginName    = "c3-t3"
	t3AgyPluginVersion = "0.6.1"
)

// findT3Broker returns the path to c3-broker to embed in T3's Antigravity
// hooks.json: prefers the current executable when it is c3-broker, then a
// sibling of adapterPath, then PATH, falling back to bare "c3-broker".
func findT3Broker(adapterPath string) string {
	const name = "c3-broker"
	if self, err := os.Executable(); err == nil && filepath.Base(self) == name && isExecutable(self) {
		return self
	}
	if adapterPath != "" {
		if beside := filepath.Join(filepath.Dir(adapterPath), name); isExecutable(beside) {
			return beside
		}
	}
	if path, err := exec.LookPath(name); err == nil {
		if abs, err := filepath.Abs(path); err == nil {
			return abs
		}
	}
	return name
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// t3AgyPluginFiles returns the hooks-only Antigravity plugin files installed
// into each T3 Antigravity profile's config/plugins/c3-t3/ directory. No
// mcp_config.json, rules, or skills are written: T3 already injects c3_t3 via
// ACP and rules via the chat context sheet.
func t3AgyPluginFiles(brokerPath string) (pluginJSON, hooksJSON []byte, err error) {
	if strings.TrimSpace(brokerPath) == "" {
		brokerPath = "c3-broker"
	}
	pluginJSON = []byte(`{
  "$schema": "https://antigravity.google/schemas/v1/plugin.json",
  "name": "` + t3AgyPluginName + `",
  "version": "` + t3AgyPluginVersion + `",
  "description": "C3 PreToolUse hooks for Antigravity running inside T3 Code."
}
`)
	cmd := shellSingleQuote(brokerPath) + ` agy-pretooluse-hook --t3 || printf '{"decision":"allow"}\n'`
	hooks := map[string]any{
		t3AgyPluginName: map[string]any{
			"PreToolUse": []map[string]any{
				{
					"matcher": "read_file|run_command|mcp_c3_t3_.*|call_mcp_tool",
					"hooks": []map[string]any{
						{
							"type":    "command",
							"command": cmd,
							"timeout": 5,
						},
					},
				},
			},
		},
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(hooks); err != nil {
		return nil, nil, err
	}
	return pluginJSON, buf.Bytes(), nil
}

// t3AgyProfiles returns every non-symlink Antigravity profile directory under
// <t3Home>/userdata/providers/antigravity. Missing directories return nil, nil, nil.
// An unsafe parent component (userdata/providers/antigravity) returns an error;
// individual symlinked profile entries are skipped with warnings so one unsafe
// profile never blocks healthy profiles or other T3 agents.
func t3AgyProfiles(t3Home string) (profiles, warnings []string, err error) {
	if strings.TrimSpace(t3Home) == "" {
		return nil, nil, nil
	}
	cur := t3Home
	for _, part := range []string{"userdata", "providers", "antigravity"} {
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil, nil
		}
		if err != nil {
			return nil, nil, err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, nil, fmt.Errorf("refusing unsafe T3 Antigravity path %s", cur)
		}
	}
	entries, err := os.ReadDir(cur)
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		profileDir := filepath.Join(cur, entry.Name())
		info, err := os.Lstat(profileDir)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", profileDir, err))
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 {
			warnings = append(warnings, fmt.Sprintf("skipped symlinked Antigravity profile %s", profileDir))
			continue
		}
		if !info.IsDir() {
			continue
		}
		profiles = append(profiles, profileDir)
	}
	return profiles, warnings, nil
}

// ensureRealDir creates missing path components under base (0700) and refuses
// any existing symlink or non-directory component.
func ensureRealDir(base string, parts ...string) (string, error) {
	cur := base
	for _, part := range parts {
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(cur, 0o700); err != nil {
				return "", err
			}
			continue
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", fmt.Errorf("refusing unsafe directory %s", cur)
		}
	}
	return cur, nil
}

func refuseSymlinkFile(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("refusing unsafe file %s", path)
	}
	return nil
}

func isForeignT3AgyPlugin(pluginDir, pluginPath, hooksPath string) (bool, error) {
	raw, err := os.ReadFile(pluginPath)
	if errors.Is(err, os.ErrNotExist) {
		rawHooks, herr := os.ReadFile(hooksPath)
		if errors.Is(herr, os.ErrNotExist) {
			return false, nil
		}
		if herr != nil {
			return false, herr
		}
		// Partial install without plugin.json: only treat as ours if hooks.json invokes C3's hook.
		return !bytes.Contains(rawHooks, []byte("agy-pretooluse-hook")), nil
	}
	if err != nil {
		return false, err
	}
	var manifest struct {
		Name string `json:"name"`
	}
	if json.Unmarshal(raw, &manifest) != nil || manifest.Name != t3AgyPluginName {
		return true, nil
	}
	return false, nil
}

// installT3AgyHooks installs or updates C3's hooks-only c3-t3 plugin in every
// safe Antigravity profile under <t3Home>/userdata/providers/antigravity.
// Individual unsafe profiles (symlinks, foreign c3-t3 plugins) are skipped with
// warnings rather than blocking T3 setup for healthy profiles or other agents.
func installT3AgyHooks(t3Home, adapterPath string) (installed int, warnings []string, err error) {
	profiles, warnings, err := t3AgyProfiles(t3Home)
	if err != nil || len(profiles) == 0 {
		return 0, warnings, err
	}
	pluginJSON, hooksJSON, err := t3AgyPluginFiles(findT3Broker(adapterPath))
	if err != nil {
		return 0, warnings, err
	}
	for _, profile := range profiles {
		pluginDir, err := ensureRealDir(profile, "config", "plugins", t3AgyPluginName)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", profile, err))
			continue
		}
		pluginPath := filepath.Join(pluginDir, "plugin.json")
		hooksPath := filepath.Join(pluginDir, "hooks.json")
		if err := errors.Join(refuseSymlinkFile(pluginPath), refuseSymlinkFile(hooksPath)); err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", pluginDir, err))
			continue
		}
		foreign, err := isForeignT3AgyPlugin(pluginDir, pluginPath, hooksPath)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", pluginDir, err))
			continue
		}
		if foreign {
			warnings = append(warnings, fmt.Sprintf("skipped %s: does not belong to C3 (%s)", pluginDir, t3AgyPluginName))
			continue
		}
		if err := errors.Join(
			t3.WriteFile(pluginPath, pluginJSON, 0o600),
			t3.WriteFile(hooksPath, hooksJSON, 0o600),
		); err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", pluginDir, err))
			continue
		}
		installed++
	}
	return installed, warnings, nil
}

// removeT3AgyHooks cleanly removes C3's c3-t3 plugin files from every
// Antigravity profile under <t3Home>/userdata/providers/antigravity without
// following symlinks or deleting unrelated user plugins/files. Handles partial
// installs (missing plugin.json) and extra user files idempotently, returning
// warnings rather than wedging `c3-broker t3 off`.
func removeT3AgyHooks(t3Home string) (removed int, warnings []string, err error) {
	profiles, warnings, err := t3AgyProfiles(t3Home)
	if err != nil || len(profiles) == 0 {
		return 0, warnings, err
	}
	for _, profile := range profiles {
		cur := profile
		missing := false
		var unsafe error
		for _, part := range []string{"config", "plugins", t3AgyPluginName} {
			cur = filepath.Join(cur, part)
			info, err := os.Lstat(cur)
			if errors.Is(err, os.ErrNotExist) {
				missing = true
				break
			}
			if err != nil {
				unsafe = err
				break
			}
			if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
				unsafe = fmt.Errorf("refusing unsafe path %s", cur)
				break
			}
		}
		if missing {
			continue
		}
		if unsafe != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", cur, unsafe))
			continue
		}
		pluginPath := filepath.Join(cur, "plugin.json")
		hooksPath := filepath.Join(cur, "hooks.json")
		if err := errors.Join(refuseSymlinkFile(pluginPath), refuseSymlinkFile(hooksPath)); err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", cur, err))
			continue
		}
		hasPlugin := true
		if _, err := os.Lstat(pluginPath); errors.Is(err, os.ErrNotExist) {
			hasPlugin = false
		}
		hasHooks := true
		if _, err := os.Lstat(hooksPath); errors.Is(err, os.ErrNotExist) {
			hasHooks = false
		}
		if hasPlugin {
			foreign, err := isForeignT3AgyPlugin(cur, pluginPath, hooksPath)
			if err != nil {
				warnings = append(warnings, fmt.Sprintf("skipped %s: %v", cur, err))
				continue
			}
			if foreign {
				warnings = append(warnings, fmt.Sprintf("left %s in place: does not belong to C3 (%s)", cur, t3AgyPluginName))
				continue
			}
		}
		entries, err := os.ReadDir(cur)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", cur, err))
			continue
		}
		hasExtras := false
		for _, e := range entries {
			if e.Name() != "plugin.json" && e.Name() != "hooks.json" {
				hasExtras = true
				break
			}
		}
		if !hasPlugin && !hasHooks {
			if !hasExtras {
				if err := os.Remove(cur); err != nil && !errors.Is(err, os.ErrNotExist) {
					warnings = append(warnings, fmt.Sprintf("left %s in place: %v", cur, err))
				} else {
					removed++
				}
			} else {
				// Previous removal left extra user files behind; nothing of C3's remains.
				warnings = append(warnings, fmt.Sprintf("left %s in place: contains non-C3 files", cur))
			}
			continue
		}
		// Partial install without plugin.json: only remove hooks.json if it looks like C3's hook.
		if !hasPlugin && hasHooks {
			rawHooks, err := os.ReadFile(hooksPath)
			if err != nil || !bytes.Contains(rawHooks, []byte("agy-pretooluse-hook")) {
				warnings = append(warnings, fmt.Sprintf("left %s in place: hooks.json without C3 manifest", cur))
				continue
			}
		}
		if hasHooks {
			if err := os.Remove(hooksPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				warnings = append(warnings, fmt.Sprintf("could not remove %s: %v", hooksPath, err))
				continue
			}
		}
		if hasPlugin {
			if err := os.Remove(pluginPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				warnings = append(warnings, fmt.Sprintf("could not remove %s: %v", pluginPath, err))
				continue
			}
		}
		if hasExtras {
			warnings = append(warnings, fmt.Sprintf("removed C3 hooks from %s but left non-C3 files in place", cur))
			removed++
			continue
		}
		if err := os.Remove(cur); err != nil && !errors.Is(err, os.ErrNotExist) {
			warnings = append(warnings, fmt.Sprintf("left %s in place: %v", cur, err))
			continue
		}
		removed++
	}
	return removed, warnings, nil
}

// t3AgyHooksState summarizes whether C3's Antigravity T3 hooks are present and
// up to date across all discovered Antigravity profiles in T3.
func t3AgyHooksState(t3Home, adapterPath string) string {
	profiles, warnings, err := t3AgyProfiles(t3Home)
	if err != nil {
		return err.Error()
	}
	if len(profiles) == 0 && len(warnings) == 0 {
		return "no Antigravity profiles in T3 yet"
	}
	wantPlugin, wantHooks, err := t3AgyPluginFiles(findT3Broker(adapterPath))
	if err != nil {
		return err.Error()
	}
	safe, installed, missing := 0, 0, 0
	for _, profile := range profiles {
		cur := profile
		isMissing := false
		unsafe := ""
		for _, part := range []string{"config", "plugins", t3AgyPluginName} {
			cur = filepath.Join(cur, part)
			info, err := os.Lstat(cur)
			if errors.Is(err, os.ErrNotExist) {
				isMissing = true
				break
			}
			if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
				unsafe = fmt.Sprintf("unsafe path %s", cur)
				break
			}
		}
		if unsafe != "" {
			warnings = append(warnings, unsafe)
			continue
		}
		if isMissing {
			safe++
			missing++
			continue
		}
		pluginPath := filepath.Join(cur, "plugin.json")
		hooksPath := filepath.Join(cur, "hooks.json")
		if err := errors.Join(refuseSymlinkFile(pluginPath), refuseSymlinkFile(hooksPath)); err != nil {
			warnings = append(warnings, err.Error())
			continue
		}
		safe++
		gotPlugin, err1 := os.ReadFile(pluginPath)
		gotHooks, err2 := os.ReadFile(hooksPath)
		if err1 != nil || err2 != nil || !bytes.Equal(gotPlugin, wantPlugin) || !bytes.Equal(gotHooks, wantHooks) {
			missing++
		} else {
			installed++
		}
	}
	var summary string
	switch {
	case safe == 0:
		summary = "no safe Antigravity profiles found"
	case missing == 0:
		summary = fmt.Sprintf("installed in %d profile(s)", installed)
	default:
		summary = fmt.Sprintf("missing or outdated in %d of %d profile(s); `c3-broker t3 on` puts them back", missing, safe)
	}
	if len(warnings) > 0 {
		summary += " (" + strings.Join(warnings, "; ") + ")"
	}
	return summary
}
