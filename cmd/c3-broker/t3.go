package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	t3Usage = "usage: c3-broker t3 on | off | status"
	t3Entry = t3.ToolServer

	t3ServersKey = "mcpServers"
	t3SkippedKey = "disabledAgentMcpServers"
)

// t3SkippedServers are C3's own plugin in Claude Code and its entry in Codex. An agent with those beside
// t3Entry has C3 twice and answers through the wrong one.
var t3SkippedServers = []string{"plugin:c3:c3", "c3_codex"}

func runT3(args []string) error {
	if len(args) != 1 || !slices.Contains([]string{"on", "off", "status"}, args[0]) {
		return errors.New(t3Usage)
	}
	if runtime.GOOS != "linux" {
		return errors.New("T3 support works on Linux only. Elsewhere C3 can't yet check that it gives its key to your own T3")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	switch args[0] {
	case "on":
		return t3On(ctx, os.Stdout)
	case "off":
		return t3Off(ctx, os.Stdout)
	}
	return t3Status(ctx, os.Stdout)
}

// findT3 looks for T3's folder and command where T3's own command does.
func findT3() (*t3.Setup, error) {
	home := os.Getenv("T3CODE_HOME")
	if home == "" {
		user, err := os.UserHomeDir()
		if err != nil {
			return nil, err
		}
		home = filepath.Join(user, ".t3")
	}
	home, err := filepath.Abs(home)
	if err != nil {
		return nil, err
	}
	command, err := exec.LookPath("t3")
	if err == nil {
		command, err = filepath.Abs(command)
	}
	if err != nil {
		return nil, fmt.Errorf("T3's command was not found: %w", err)
	}
	return &t3.Setup{Home: home, Command: command}, nil
}

// findT3Adapter prefers the one installed with this broker.
func findT3Adapter() (string, error) {
	const name = "c3-t3-adapter"
	if self, err := os.Executable(); err == nil {
		if path := filepath.Join(filepath.Dir(self), name); isExecutable(path) {
			return path, nil
		}
	}
	path, err := exec.LookPath(name)
	if err != nil {
		return "", errors.New(name + " is not installed beside c3-broker. An update from a version that didn't have it leaves it out: install it as INSTALL.md says")
	}
	return filepath.Abs(path)
}

func isExecutable(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o100 != 0
}

func t3On(ctx context.Context, out io.Writer) error {
	setup, err := findT3()
	if err != nil {
		return err
	}
	if setup.Adapter, err = findT3Adapter(); err != nil {
		return err
	}
	before, err := t3.LoadSetup()
	if err != nil {
		return err
	}
	if before != nil && before.Home != setup.Home {
		return fmt.Errorf("T3 support is set up for the T3 in %s, not the one in %s; run `c3-broker t3 off` first", before.Home, setup.Home)
	}
	keys, err := setup.Keys()
	if err != nil {
		return err
	}
	version, err := keys.CheckServer(ctx)
	if err != nil {
		return err
	}
	copied, err := t3SettingsCopy()
	if err != nil {
		return err
	}
	// First without writing, so that nothing has changed yet if the file can't be used.
	original, _, err := readT3Settings(setup.SettingsPath())
	if err != nil {
		return err
	}
	if _, err := addC3ToT3(original, setup.Adapter); err != nil {
		return fmt.Errorf("%s: %w", setup.SettingsPath(), err)
	}
	if before == nil {
		if settings, _ := parseT3Settings(original); runsC3(settings.servers[t3Entry]) { // left by an earlier `on`
			if original, err = removeC3FromT3(original, nil); err != nil {
				return err
			}
		}
		if err := t3.WriteFile(copied, original, 0o600); err != nil {
			return err
		}
	}
	if err := setup.Save(); err != nil {
		return err
	}
	old, _ := keys.Load()
	err = keys.Issue(ctx)
	key, checkError := keys.Load()
	if err != nil {
		if key, checkError = keys.Check(ctx); checkError != nil {
			if before == nil {
				err = errors.Join(err, forgetT3Setup())
			}
			return fmt.Errorf("T3 support was not turned on: %w", err)
		}
		which := "has a new key"
		if key.SessionID == old.SessionID {
			which = "got no new key and goes on with the one it has"
		}
		fmt.Fprintf(out, "C3 %s, but: %v\n\n", which, err)
	}
	err = changeT3Settings(setup.SettingsPath(), func(data []byte) ([]byte, error) { return addC3ToT3(data, setup.Adapter) })
	if err == nil {
		err = t3.SetOn(true)
	}
	if err != nil {
		return fmt.Errorf("T3 support is only half on; `c3-broker t3 off` undoes that: %w", err)
	}
	state := askAboutT3Adapter(true)
	fmt.Fprintf(out, `T3 support is on, for T3 %s at %s.

- C3 now keeps a key to T3. A key lasts 30 days, this one until %s, and C3 renews it before it runs out.
  With it C3 can read T3's threads, and start and steer the agents in them. It is in a file only you can
  read: %s
- T3's settings have a new MCP server, %s: C3's tools for the agents. T3 now skips C3's own entries in Claude
  Code and Codex (%s), or their agents would have C3 twice.
  Nothing else in the settings changed. A copy from before: %s
- C3's broker keeps c3-t3-adapter running. Now: %s

Agents that run already get the tools at their next start. To connect a chat topic, send /t3 in it, or tell the
agent in T3: attach <topic>

`+"`c3-broker t3 off`"+` stops the adapter, revokes the key and takes C3's entries out of T3's settings again.
`, version, keys.Server, key.ExpiresAt.Local().Format(time.DateOnly), keys.Path, t3Entry, strings.Join(t3SkippedServers, ", "), copied, state)
	return nil
}

func t3Off(ctx context.Context, out io.Writer) error {
	setup, err := t3.LoadSetup()
	if err != nil {
		return err
	}
	isSetUp := setup != nil
	if !isSetUp {
		if setup, err = findT3(); err != nil {
			setup = &t3.Setup{}
		}
	}
	keys, err := setup.Keys()
	if err != nil {
		return err
	}
	// The adapter ends before its key does, or it would tell every topic that T3 refuses the key.
	if err := t3.SetOn(false); err != nil {
		return err
	}
	if _, err := keys.Load(); !isSetUp && errors.Is(err, t3.ErrNoKey) {
		askAboutT3Adapter(true)
		fmt.Fprintln(out, "T3 support is off.")
		return nil
	}
	state := askAboutT3Adapter(true)
	fmt.Fprintf(out, "The adapter: %s\n", state)
	isGone := isT3Gone(setup.Home, keys) // asked first, as T3's command makes a new T3 in a folder without one
	keyError := keys.Revoke(ctx)
	switch {
	case errors.Is(keyError, t3.ErrNoKey):
		keyError = nil
		fmt.Fprintln(out, "C3 has no key to T3 stored, so it revoked none.")
	case keyError == nil:
		fmt.Fprintln(out, "C3's key to T3 is revoked.")
	case isGone:
		keyError = fmt.Errorf("C3's key to T3 may still work: %w\nThe T3 that made it is no longer in %s. Delete %s, and the key's secret is gone. If that T3 is somewhere else now, its list of sessions may still show the key, as C3",
			keyError, setup.Home, keys.Path)
	default:
		keyError = fmt.Errorf("C3's key to T3 may still work: %w", keyError)
	}
	var settingsError error
	if isSetUp {
		path := setup.SettingsPath()
		_, missing := os.Stat(path)
		settingsError = restoreT3Settings(path)
		switch {
		case errors.Is(missing, os.ErrNotExist):
			fmt.Fprintf(out, "There is no %s, so C3 took nothing out of it. If T3 was moved, its settings still have C3's entries: `c3-broker t3 on` and then `off`, both with T3's new T3CODE_HOME, take them out.\n", path)
		case settingsError == nil:
			fmt.Fprintf(out, "C3's entries are out of %s. Your other settings there are as they were.\n", path)
		default:
			settingsError = fmt.Errorf("C3's entries are still in T3's settings (%s under %s, and %s under %s): %w",
				t3Entry, t3ServersKey, strings.Join(t3SkippedServers, ", "), t3SkippedKey, settingsError)
		}
	}
	if err := errors.Join(keyError, settingsError); err != nil {
		return fmt.Errorf("not all of it is undone, so run `c3-broker t3 off` again afterwards: %w", err)
	}
	return forgetT3Setup()
}

// isT3Gone tells whether the T3 that made C3's key is no longer in its folder: deleted, moved, or another one
// is there now.
func isT3Gone(home string, keys *t3.Keys) bool {
	name, err := os.ReadFile(filepath.Join(home, "userdata", "environment-id"))
	if errors.Is(err, os.ErrNotExist) {
		return true
	}
	key, keyError := keys.Load()
	return err == nil && keyError == nil && strings.TrimSpace(string(name)) != key.EnvironmentID
}

func t3Status(ctx context.Context, out io.Writer) error {
	setup, err := t3.LoadSetup()
	if err != nil {
		return err
	}
	if setup == nil {
		fmt.Fprintln(out, "T3 support is off. `c3-broker t3 on` turns it on.")
		return nil
	}
	if t3.IsOn() {
		fmt.Fprintln(out, "T3 support is on.")
	} else {
		fmt.Fprintln(out, "T3 support is off, but not all of it is undone: run `c3-broker t3 off` again.")
	}
	fmt.Fprintf(out, "Adapter: %s\n", askAboutT3Adapter(false))
	if t3.IsOn() {
		fmt.Fprintf(out, "T3's settings: %s\n", t3SettingsState(setup.SettingsPath()))
	}
	keys, err := setup.Keys()
	if err != nil {
		return err
	}
	if version, err := keys.CheckServer(ctx); err != nil {
		fmt.Fprintf(out, "T3 in %s: %v\n", setup.Home, err)
	} else {
		fmt.Fprintf(out, "T3 in %s: version %s at %s\n", setup.Home, version, keys.Server)
	}
	if key, err := keys.Check(ctx); err != nil {
		fmt.Fprintf(out, "Key: %v\n", err)
	} else {
		fmt.Fprintf(out, "Key: works, until %s; C3 renews it a week before\n", key.ExpiresAt.Local().Format(time.DateOnly))
	}
	return nil
}

// t3SettingsState looks whether C3's entries are still there: T3 can overwrite them with what it had in mind.
func t3SettingsState(path string) string {
	data, _, err := readT3Settings(path)
	if err != nil {
		return err.Error()
	}
	settings, err := parseT3Settings(data)
	if err != nil {
		return err.Error()
	}
	if !runsC3(settings.servers[t3Entry]) {
		return "C3's tools are missing, so agents in T3 don't have them; `c3-broker t3 on` puts them back"
	}
	for _, name := range t3SkippedServers {
		if !slices.Contains(settings.skipped, name) {
			return "T3 no longer skips " + name + ", so an agent can have C3 twice; `c3-broker t3 on` puts that back"
		}
	}
	return "C3's entries are there"
}

// runsC3 tells C3's own entry from another program's under the same name.
func runsC3(entry json.RawMessage) bool { return bytes.Contains(entry, []byte("c3-t3-adapter")) }

func t3SettingsCopy() (string, error) {
	folder, err := t3.StateFolder()
	return filepath.Join(folder, "settings-before.json"), err
}

func restoreT3Settings(path string) error {
	copied, err := t3SettingsCopy()
	if err != nil {
		return err
	}
	before, _, err := readT3Settings(copied)
	if err != nil {
		return err
	}
	return changeT3Settings(path, func(data []byte) ([]byte, error) { return removeC3FromT3(data, before) })
}

func forgetT3Setup() error {
	copied, err := t3SettingsCopy()
	if err != nil {
		return err
	}
	var none *t3.Setup
	return errors.Join(none.Save(), os.RemoveAll(copied))
}

var t3BrokerLimit = 10 * time.Second

// askAboutT3Adapter returns the broker's words about the adapter. A broker that hangs must not keep `off` from
// revoking the key.
func askAboutT3Adapter(isRestart bool) string {
	answer := make(chan string, 1)
	go func() { answer <- askBrokerAboutT3Adapter(isRestart) }()
	select {
	case state := <-answer:
		return state
	case <-time.After(t3BrokerLimit):
		return fmt.Sprintf("unknown, C3's broker didn't answer within %v", t3BrokerLimit)
	}
}

func askBrokerAboutT3Adapter(isRestart bool) string {
	conn, err := dialBroker()
	if err != nil {
		return "not running, as C3's broker isn't; the broker starts it"
	}
	defer conn.Close()
	var reply ipc.T3AdapterReply
	if err = conn.WriteJSON(ipc.T3AdapterReq{Op: ipc.OpT3Adapter, Restart: isRestart}); err == nil {
		var raw []byte
		if raw, err = conn.ReadFrame(); err == nil {
			err = json.Unmarshal(raw, &reply)
		}
	}
	if err != nil || reply.Op != ipc.OpT3AdapterReply {
		return "unknown to the running broker, which is older than this command; `c3-broker restart` starts the new one"
	}
	return reply.State
}

var errT3Saved = errors.New("T3 saved its settings meanwhile")

// changeT3Settings lets change make the new content from the current one (nil: there is no file). T3 can save
// its settings at any time too, so the content is looked at again right before the new file takes its place.
func changeT3Settings(path string, change func([]byte) ([]byte, error)) error {
	if real, err := filepath.EvalSymlinks(path); err == nil {
		path = real
	}
	for range 5 {
		data, mode, err := readT3Settings(path)
		if err != nil {
			return err
		}
		changed, err := change(data)
		if err != nil || bytes.Equal(changed, data) {
			return err
		}
		err = t3.ReplaceFile(path, changed, mode, func() error {
			if now, _, err := readT3Settings(path); err != nil || !bytes.Equal(now, data) {
				return errT3Saved
			}
			return nil
		})
		if !errors.Is(err, errT3Saved) {
			return err
		}
	}
	return fmt.Errorf("%s keeps changing", path)
}

func readT3Settings(path string) ([]byte, os.FileMode, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0o600, nil
	}
	if err != nil {
		return nil, 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, err
	}
	return data, info.Mode().Perm(), nil
}

// t3Settings is T3's settings file with only the two settings C3 changes taken apart.
type t3Settings struct {
	all     map[string]json.RawMessage
	servers map[string]json.RawMessage
	skipped []string
}

func parseT3Settings(data []byte) (*t3Settings, error) {
	settings := &t3Settings{all: map[string]json.RawMessage{}}
	if len(data) > 0 && json.Unmarshal(data, &settings.all) != nil || settings.all == nil {
		return nil, errors.New("C3 can't read T3's settings file as plain JSON, so it left it alone. T3 itself allows comments and spare commas there, which C3 would lose; take them out and try again")
	}
	for key, value := range map[string]any{t3ServersKey: &settings.servers, t3SkippedKey: &settings.skipped} {
		if raw := settings.all[key]; raw != nil && json.Unmarshal(raw, value) != nil {
			return nil, fmt.Errorf("%s in T3's settings isn't what C3 expects, so it left the file alone", key)
		}
	}
	return settings, nil
}

func (s *t3Settings) put(key string, value any) error {
	raw, err := encodeT3Settings(value)
	s.all[key] = raw
	return err
}

func encodeT3Settings(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	err := encoder.Encode(value)
	return out.Bytes(), err
}

func addC3ToT3(data []byte, adapter string) ([]byte, error) {
	settings, err := parseT3Settings(data)
	if err != nil {
		return nil, err
	}
	entry, err := encodeT3Settings(map[string]any{"transport": map[string]any{
		"type": "stdio", "command": adapter, "args": []string{"mcp"}, "env": t3EntryEnvironment()}})
	if err != nil {
		return nil, err
	}
	if settings.servers == nil {
		settings.servers = map[string]json.RawMessage{}
	}
	settings.servers[t3Entry] = entry
	for _, name := range t3SkippedServers {
		if !slices.Contains(settings.skipped, name) {
			settings.skipped = append(settings.skipped, name)
		}
	}
	if err := errors.Join(settings.put(t3ServersKey, settings.servers), settings.put(t3SkippedKey, settings.skipped)); err != nil {
		return nil, err
	}
	return encodeT3Settings(settings.all)
}

// t3EntryEnvironment names C3's folders where this shell has others than the usual ones: an agent such as
// Codex starts its MCP servers without them, and the entry would look for the adapter in the wrong place.
func t3EntryEnvironment() []map[string]string {
	environment := []map[string]string{}
	for _, name := range []string{"XDG_RUNTIME_DIR", "XDG_STATE_HOME"} {
		if value := os.Getenv(name); value != "" {
			environment = append(environment, map[string]string{"name": name, "value": value})
		}
	}
	return environment
}

// removeC3FromT3 takes out what addC3ToT3 put in, whatever else has changed since. The copy from before
// tells what was there already.
func removeC3FromT3(data, copied []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil // the file is gone
	}
	before, beforeError := parseT3Settings(copied)
	settings, err := parseT3Settings(data)
	if err := errors.Join(beforeError, err); err != nil {
		return nil, err
	}
	delete(settings.servers, t3Entry)
	if entry := before.servers[t3Entry]; entry != nil && settings.servers != nil {
		settings.servers[t3Entry] = entry
	}
	settings.skipped = slices.DeleteFunc(settings.skipped, func(name string) bool {
		return slices.Contains(t3SkippedServers, name) && !slices.Contains(before.skipped, name)
	})
	for key, value := range map[string]any{t3ServersKey: settings.servers, t3SkippedKey: settings.skipped} {
		isEmpty := key == t3ServersKey && len(settings.servers) == 0 || key == t3SkippedKey && len(settings.skipped) == 0
		if isEmpty && before.all[key] == nil {
			delete(settings.all, key)
		} else if settings.all[key] != nil { // T3 leaves empty ones out itself
			err = errors.Join(err, settings.put(key, value))
		}
	}
	if err != nil {
		return nil, err
	}
	return encodeT3Settings(settings.all)
}
