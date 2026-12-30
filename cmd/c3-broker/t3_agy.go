package main

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/t3"
	"github.com/Andrometiq/c3/plugins/c3/skills"
)

const (
	t3AgyPluginName    = "c3-t3"
	t3AgyPluginVersion = "0.6.1"

	t3AgyManifest = "plugin.json"
	t3AgyHooks    = "hooks.json"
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

// t3AgyFile is one file of the c3-t3 plugin.
type t3AgyFile struct {
	path string // below the plugin's folder, with slashes
	data []byte
	mark string // in each version of the file that C3 wrote; empty: the file is C3's if the plugin is
}

// isOwn says whether C3 wrote what is in the file's place.
func (f t3AgyFile) isOwn(data []byte) bool { return bytes.Contains(data, []byte(f.mark)) }

// t3AgyPluginFiles returns all files of the Antigravity plugin that C3 installs into each T3 Antigravity profile's
// config/plugins/c3-t3/ directory, the manifest first. Installing, checking and removing the plugin all go by this list.
// So a file that a later version drops has to stay known to removeT3AgyPlugin. There is no mcp_config.json: T3 gives
// its agents C3's tools itself.
func t3AgyPluginFiles(brokerPath string) ([]t3AgyFile, error) {
	if strings.TrimSpace(brokerPath) == "" {
		brokerPath = "c3-broker"
	}
	pluginJSON := `{
  "$schema": "https://antigravity.google/schemas/v1/plugin.json",
  "name": "` + t3AgyPluginName + `",
  "version": "` + t3AgyPluginVersion + `",
  "description": "C3's hooks, rules and skills for Antigravity running inside T3 Code."
}
`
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
	var hooksJSON bytes.Buffer
	enc := json.NewEncoder(&hooksJSON)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(hooks); err != nil {
		return nil, err
	}
	rules, err := t3AgyRules()
	if err != nil {
		return nil, err
	}
	texts, err := t3AgySkills()
	if err != nil {
		return nil, err
	}
	files := []t3AgyFile{
		{path: t3AgyManifest, data: []byte(pluginJSON)},
		{path: t3AgyHooks, data: hooksJSON.Bytes()},
		{path: "rules/AGENTS.md", data: []byte(rules), mark: t3AgyMark},
	}
	for _, name := range slices.Sorted(maps.Keys(texts)) {
		files = append(files, t3AgyFile{path: "skills/" + name + "/SKILL.md", data: []byte(texts[name]), mark: t3AgyMark})
	}
	samples, err := fs.Glob(skills.BoardSamples, "board/samples/*.html")
	if err != nil {
		return nil, err
	}
	for _, sample := range samples {
		page, err := skills.BoardSamples.ReadFile(sample)
		if err != nil {
			return nil, err
		}
		files = append(files, t3AgyFile{path: "skills/c3-" + sample, data: page, mark: t3AgySampleMark})
	}
	return files, nil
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

// lookUp returns what is at the place that parts name below base, or nil if nothing is. It follows no link.
func lookUp(base string, parts ...string) (os.FileInfo, error) {
	for i, part := range parts {
		base = filepath.Join(base, part)
		info, err := os.Lstat(base)
		switch {
		case errors.Is(err, os.ErrNotExist):
			return nil, nil
		case err != nil:
			return nil, err
		case i == len(parts)-1:
			return info, nil
		case !info.IsDir(): // so no link either
			return nil, fmt.Errorf("refusing unsafe directory %s", base)
		}
	}
	return nil, nil
}

// t3AgyPlugin is what one Antigravity profile has at the place of the c3-t3 plugin.
type t3AgyPlugin struct {
	dir   string            // empty: nothing
	found map[string][]byte // the files of C3's list that are there, by their paths
	odd   error             // instead of some rules or skills there is a link, or another thing that isn't a file
}

// readT3AgyPlugin fails if the plugin's folder, its manifest or its hooks can't be read, or are a link.
func readT3AgyPlugin(profile string, files []t3AgyFile) (plugin t3AgyPlugin, err error) {
	place := []string{"config", "plugins", t3AgyPluginName}
	info, err := lookUp(profile, place...)
	if info == nil || err != nil {
		return plugin, err
	}
	dir := filepath.Join(append([]string{profile}, place...)...)
	if !info.IsDir() {
		return plugin, fmt.Errorf("refusing unsafe directory %s", dir)
	}
	plugin = t3AgyPlugin{dir: dir, found: map[string][]byte{}}
	for _, file := range files {
		name := filepath.Join(dir, filepath.FromSlash(file.path))
		info, err := lookUp(dir, strings.Split(file.path, "/")...)
		if err == nil && info == nil {
			continue
		}
		if err == nil && !info.Mode().IsRegular() {
			err = fmt.Errorf("refusing unsafe file %s", name)
		}
		var data []byte
		if err == nil {
			data, err = os.ReadFile(name)
		}
		switch {
		case err == nil:
			plugin.found[file.path] = data
		case file.mark == "":
			return plugin, err
		default:
			plugin.odd = cmp.Or(plugin.odd, err)
		}
	}
	return plugin, nil
}

// isForeign says whether the plugin is somebody else's. Without a manifest, C3's hook tells that it is C3's.
func (p t3AgyPlugin) isForeign() bool {
	if raw, isThere := p.found[t3AgyManifest]; isThere {
		var manifest struct {
			Name string `json:"name"`
		}
		return json.Unmarshal(raw, &manifest) != nil || manifest.Name != t3AgyPluginName
	}
	hooks, isThere := p.found[t3AgyHooks]
	return isThere && !bytes.Contains(hooks, []byte("agy-pretooluse-hook"))
}

// blockedBy says why C3 won't write the plugin there, nil if nothing is in its way.
func (p t3AgyPlugin) blockedBy(files []t3AgyFile) error {
	if p.odd != nil {
		return p.odd
	}
	if p.isForeign() {
		return fmt.Errorf("%s does not belong to C3", p.dir)
	}
	for _, file := range files {
		if data, isThere := p.found[file.path]; isThere && !file.isOwn(data) {
			return fmt.Errorf("%s is not C3's; move it elsewhere", filepath.Join(p.dir, filepath.FromSlash(file.path)))
		}
	}
	return nil
}

// isCurrent says whether the profile has all of the plugin as this version of C3 writes it.
func (p t3AgyPlugin) isCurrent(files []t3AgyFile) bool {
	return !slices.ContainsFunc(files, func(file t3AgyFile) bool {
		data, isThere := p.found[file.path]
		return !isThere || !bytes.Equal(data, file.data)
	})
}

// installT3AgyPlugin writes what is missing or outdated, and nothing else, so that a broker's start costs no writes. It
// touches nothing if a file in the way isn't C3's.
func installT3AgyPlugin(profile string, files []t3AgyFile) error {
	plugin, err := readT3AgyPlugin(profile, files)
	if err = cmp.Or(err, plugin.blockedBy(files)); err != nil {
		return err
	}
	dir, err := ensureRealDir(profile, "config", "plugins", t3AgyPluginName)
	if err != nil {
		return err
	}
	for _, file := range files {
		if data, isThere := plugin.found[file.path]; isThere && bytes.Equal(data, file.data) {
			continue
		}
		parts := strings.Split(file.path, "/")
		folder, err := ensureRealDir(dir, parts[:len(parts)-1]...)
		if err != nil {
			return err
		}
		if err := t3.WriteFile(filepath.Join(folder, parts[len(parts)-1]), file.data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// installT3AgyHooks installs C3's c3-t3 plugin (hooks, rules and skills) in every safe Antigravity profile under
// <t3Home>/userdata/providers/antigravity, or brings it up to date. Individual unsafe profiles (symlinks, foreign
// c3-t3 plugins) are skipped with warnings rather than blocking T3 setup for healthy profiles or other agents.
func installT3AgyHooks(t3Home, adapterPath string) (installed int, warnings []string, err error) {
	profiles, warnings, err := t3AgyProfiles(t3Home)
	if err != nil || len(profiles) == 0 {
		return 0, warnings, err
	}
	files, err := t3AgyPluginFiles(findT3Broker(adapterPath))
	if err != nil {
		return 0, warnings, err
	}
	for _, profile := range profiles {
		if err := installT3AgyPlugin(profile, files); err != nil {
			warnings = append(warnings, fmt.Sprintf("skipped %s: %v", profile, err))
			continue
		}
		installed++
	}
	return installed, warnings, nil
}

// refreshT3AgyHooks brings the c3-t3 plugin up to date in every Antigravity profile of T3, also in those that T3 has
// got since, if T3 support is on.
func refreshT3AgyHooks() (warnings []string, err error) {
	if !t3.IsOn() {
		return nil, nil
	}
	setup, err := t3.LoadSetup()
	if setup == nil || err != nil {
		return nil, err
	}
	_, warnings, err = installT3AgyHooks(setup.Home, setup.Adapter)
	return warnings, err
}

// removeT3AgyPlugin takes C3's files out of one profile, and the folders that are empty then. Files that C3 didn't write
// stay, and so does the plugin of somebody else. The warning says what stayed.
func removeT3AgyPlugin(profile string, files []t3AgyFile) (isRemoved bool, warning string) {
	plugin, err := readT3AgyPlugin(profile, files)
	dir := plugin.dir
	switch {
	case err != nil:
		return false, fmt.Sprintf("skipped %s: %v", cmp.Or(dir, profile), err)
	case dir == "":
		return false, ""
	case plugin.isForeign():
		return false, fmt.Sprintf("left %s in place: does not belong to C3 (%s)", dir, t3AgyPluginName)
	}
	var failed error
	folders := map[string]bool{}
	for _, file := range append(slices.Clone(files[1:]), files[0]) { // the manifest last: it tells that the rest is C3's
		for folder := path.Dir(file.path); folder != "."; folder = path.Dir(folder) {
			folders[folder] = true
		}
		data, isThere := plugin.found[file.path]
		if !isThere || !file.isOwn(data) || file.path == t3AgyManifest && failed != nil {
			continue
		}
		if err := os.Remove(filepath.Join(dir, filepath.FromSlash(file.path))); err != nil && !errors.Is(err, os.ErrNotExist) {
			failed = errors.Join(failed, err)
			continue
		}
		isRemoved = true
	}
	if failed != nil {
		return false, fmt.Sprintf("could not remove all of %s: %v", dir, failed)
	}
	for _, folder := range slices.Backward(slices.Sorted(maps.Keys(folders))) { // what is in a folder comes before it
		if info, err := lookUp(dir, strings.Split(folder, "/")...); err == nil && info != nil && info.IsDir() {
			_ = os.Remove(filepath.Join(dir, filepath.FromSlash(folder))) // it stays if something is in it
		}
	}
	left, err := os.ReadDir(dir)
	if err == nil && len(left) == 0 {
		err = os.Remove(dir)
		isRemoved = isRemoved || err == nil
	}
	switch {
	case err != nil:
		return isRemoved, fmt.Sprintf("left %s in place: %v", dir, err)
	case len(left) > 0 && isRemoved:
		return true, fmt.Sprintf("removed C3's files from %s but left non-C3 files in place", dir)
	case len(left) > 0:
		return false, fmt.Sprintf("left %s in place: contains non-C3 files", dir)
	}
	return isRemoved, ""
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
	files, err := t3AgyPluginFiles("") // only their places and marks count here
	if err != nil {
		return 0, warnings, err
	}
	for _, profile := range profiles {
		isRemoved, warning := removeT3AgyPlugin(profile, files)
		if isRemoved {
			removed++
		}
		if warning != "" {
			warnings = append(warnings, warning)
		}
	}
	return removed, warnings, nil
}

// t3AgyHooksState summarizes whether C3's Antigravity plugin for T3 (hooks, rules and skills) is present and up to date
// across all discovered Antigravity profiles in T3.
func t3AgyHooksState(t3Home, adapterPath string) string {
	profiles, warnings, err := t3AgyProfiles(t3Home)
	if err != nil {
		return err.Error()
	}
	if len(profiles) == 0 && len(warnings) == 0 {
		return "no Antigravity profiles in T3 yet"
	}
	files, err := t3AgyPluginFiles(findT3Broker(adapterPath))
	if err != nil {
		return err.Error()
	}
	safe, installed, blocked := 0, 0, 0
	for _, profile := range profiles {
		plugin, err := readT3AgyPlugin(profile, files)
		if err = cmp.Or(err, plugin.odd); err != nil {
			warnings = append(warnings, err.Error())
			continue
		}
		if err := plugin.blockedBy(files); err != nil { // `t3 on` leaves it alone too, so only the user can help
			blocked++
			warnings = append(warnings, err.Error())
			continue
		}
		safe++
		if plugin.isCurrent(files) {
			installed++
		}
	}
	var summary string
	switch {
	case safe == 0 && blocked > 0:
		summary = fmt.Sprintf("kept out of %d profile(s)", blocked)
	case safe == 0:
		summary = "no safe Antigravity profiles found"
	case installed == safe:
		summary = fmt.Sprintf("installed in %d profile(s)", installed)
	default:
		summary = fmt.Sprintf("missing or outdated in %d of %d profile(s); `c3-broker t3 on` puts them back", safe-installed, safe)
	}
	if len(warnings) > 0 {
		summary += " (" + strings.Join(warnings, "; ") + ")"
	}
	return summary
}
