//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

// TestMain also plays T3's command: `c3-broker t3` starts this binary, which passes its arguments to the
// stand-in for T3 and prints what that says.
func TestMain(m *testing.M) {
	server := os.Getenv("C3_TEST_T3")
	if server == "" || len(os.Args) < 2 || os.Args[1] != "auth" {
		os.Exit(m.Run())
	}
	arguments, _ := json.Marshal(append([]string{os.Getenv("T3CODE_HOME")}, os.Args[1:]...))
	response, err := http.Post(server+"/command", "application/json", bytes.NewReader(arguments))
	if err != nil || response.StatusCode != http.StatusOK {
		os.Exit(1)
	}
	_, _ = io.Copy(os.Stdout, response.Body)
}

const t3TestSecret = "k3yk3yk3y"

// standInT3 is T3's server, command and folder, as far as `c3-broker t3` uses them.
type standInT3 struct {
	home     string
	keys     []string // the sessions T3 accepts, by number
	made     int
	isBroken bool // makes no keys
	homes    []string
}

func newStandInT3(t *testing.T) *standInT3 {
	t.Helper()
	stand := &standInT3{home: t.TempDir()}
	server := httptest.NewServer(stand)
	t.Cleanup(server.Close)
	bin, self := t.TempDir(), ""
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(
		os.Symlink(self, filepath.Join(bin, "t3")),
		os.WriteFile(filepath.Join(bin, "c3-t3-adapter"), []byte("#!/bin/sh\n"), 0o700),
		t3.WriteFile(filepath.Join(stand.home, "userdata", "server-runtime.json"), []byte(`{"origin":"`+server.URL+`"}`), 0o600),
	); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	t.Setenv("C3_TEST_T3", server.URL)
	t.Setenv("GORACE", "atexit_sleep_ms=0")
	t.Setenv("T3CODE_HOME", stand.home)
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir()) // no broker there
	return stand
}

func (s *standInT3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/.well-known/t3/environment":
		fmt.Fprint(w, `{"environmentId":"one","serverVersion":"0.1.17","orchestrationProtocolVersion":2,"capabilities":{}}`)
	case "/api/auth/session":
		for _, key := range s.keys {
			if r.Header.Get("Authorization") == "Bearer p."+t3TestSecret+key {
				fmt.Fprint(w, `{"authenticated":true,"scopes":["orchestration:read","orchestration:operate"]}`)
				return
			}
		}
		fmt.Fprint(w, `{"authenticated":false}`)
	case "/command":
		var arguments []string
		_ = json.NewDecoder(r.Body).Decode(&arguments)
		s.homes = append(s.homes, arguments[0])
		switch arguments[3] {
		case "issue":
			if s.isBroken {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			s.made++
			key := fmt.Sprint(s.made)
			s.keys = append(s.keys, key)
			fmt.Fprintf(w, `{"token":"p.%s%s","sessionId":"%s","expiresAt":%q}`, t3TestSecret, key, key, time.Now().Add(30*24*time.Hour).Format(time.RFC3339))
		case "revoke":
			if at := slices.Index(s.keys, arguments[4]); at >= 0 {
				s.keys = slices.Delete(s.keys, at, at+1)
				fmt.Fprintln(w, "Revoked session "+arguments[4]+".")
			}
		}
	}
}

func (s *standInT3) settingsPath() string { return filepath.Join(s.home, "userdata", "settings.json") }

func (s *standInT3) writeSettings(t *testing.T, content string) {
	t.Helper()
	if err := os.WriteFile(s.settingsPath(), []byte(content), 0o640); err != nil {
		t.Fatal(err)
	}
}

func (s *standInT3) readSettings(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(s.settingsPath())
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func parsedJSON(t *testing.T, text string) (value map[string]any) {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil {
		t.Fatalf("%v in %s", err, text)
	}
	return value
}

const madeUpT3Settings = `{"defaultRuntimeMode": "auto", "automaticGitFetchInterval": 12345678901234567890,
	"promptNote": "a < b && c > d", "providerInstances": {"claude": {"driver": "claudeAgent"}}`

func TestT3SettingsAreRestoredWhateverElseChanged(t *testing.T) {
	for name, rest := range map[string]string{
		"neither setting":     `}`,
		"both empty":          `, "mcpServers": {}, "disabledAgentMcpServers": []}`,
		"others' entries":     `, "mcpServers": {"notes": {"command": "notes-mcp"}}, "disabledAgentMcpServers": ["old"]}`,
		"one skipped already": `, "disabledAgentMcpServers": ["c3_codex", "old"]}`,
		"C3's name taken":     `, "mcpServers": {"c3_t3": {"command": "something-else"}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			original := madeUpT3Settings + rest
			var changed []byte
			for range 2 { // `t3 on` can be run again
				from := []byte(original)
				if changed != nil {
					from = changed
				}
				var err error
				if changed, err = addC3ToT3(from, "/bin/c3-t3-adapter"); err != nil {
					t.Fatal(err)
				}
			}
			now := parsedJSON(t, string(changed))
			entry := now["mcpServers"].(map[string]any)["c3_t3"].(map[string]any)["transport"].(map[string]any)
			if entry["type"] != "stdio" || entry["command"] != "/bin/c3-t3-adapter" || !reflect.DeepEqual(entry["args"], []any{"mcp"}) {
				t.Errorf("the entry is %v", entry)
			}
			for _, name := range t3SkippedServers {
				if skipped := now["disabledAgentMcpServers"].([]any); !slices.Contains(skipped, any(name)) {
					t.Errorf("%s isn't skipped: %v", name, skipped)
				}
			}
			before := parsedJSON(t, original)
			for _, settings := range []map[string]any{now, before} {
				delete(settings, "mcpServers")
				delete(settings, "disabledAgentMcpServers")
			}
			if !reflect.DeepEqual(now, before) {
				t.Errorf("other settings changed: %v, were %v", now, before)
			}

			restored, err := removeC3FromT3(changed, []byte(original))
			if err != nil || !reflect.DeepEqual(parsedJSON(t, string(restored)), parsedJSON(t, original)) {
				t.Errorf("restored %s, %v, from %s", restored, err, original)
			}

			owner := parsedJSON(t, string(changed)) // changes other settings in between
			owner["defaultRuntimeMode"] = "full-access"
			owner["mcpServers"].(map[string]any)["mail"] = map[string]any{"command": "mail-mcp"}
			owner["disabledAgentMcpServers"] = append([]any{"mine"}, owner["disabledAgentMcpServers"].([]any)...)
			text, _ := json.Marshal(owner)
			restored, err = removeC3FromT3(text, []byte(original))
			if err != nil {
				t.Fatal(err)
			}
			want := parsedJSON(t, original)
			want["defaultRuntimeMode"] = "full-access"
			servers, _ := want["mcpServers"].(map[string]any)
			if servers == nil {
				servers = map[string]any{}
			}
			servers["mail"] = map[string]any{"command": "mail-mcp"}
			skipped, _ := want["disabledAgentMcpServers"].([]any)
			want["mcpServers"], want["disabledAgentMcpServers"] = servers, append([]any{"mine"}, skipped...)
			if got := parsedJSON(t, string(restored)); !reflect.DeepEqual(got, want) {
				t.Errorf("after the owner's changes: %v, want %v", got, want)
			}
		})
	}
}

func TestT3SettingsC3CannotReadAreLeftAlone(t *testing.T) {
	for name, broken := range map[string]string{
		"a comment":            "{\n  // mine\n  \"mcpServers\": {}\n}",
		"cut off":              `{"mcpServers": {`,
		"a list":               `[]`,
		"null":                 `null`,
		"servers as a list":    `{"mcpServers": []}`,
		"skipped as an object": `{"disabledAgentMcpServers": {}}`,
	} {
		t.Run(name, func(t *testing.T) {
			stand := newStandInT3(t)
			stand.writeSettings(t, broken)
			if err := t3On(t.Context(), io.Discard); err == nil || !strings.Contains(err.Error(), "left") {
				t.Errorf("on: %v", err)
			}
			if now := stand.readSettings(t); now != broken || stand.made != 0 || t3.IsOn() {
				t.Errorf("the file is %s, %d keys made, on: %v", now, stand.made, t3.IsOn())
			}

			stand.writeSettings(t, `{}`)
			if err := t3On(t.Context(), io.Discard); err != nil {
				t.Fatal(err)
			}
			stand.writeSettings(t, broken)
			err := t3Off(t.Context(), io.Discard)
			if err == nil || !strings.Contains(err.Error(), "c3_t3") || stand.readSettings(t) != broken {
				t.Errorf("off: %v; the file is %s", err, stand.readSettings(t))
			}
			if len(stand.keys) != 0 || t3.IsOn() {
				t.Errorf("the key works on: %v, on: %v", stand.keys, t3.IsOn())
			}
			stand.writeSettings(t, `{"mcpServers": {"c3_t3": {}}}`)
			if err := t3Off(t.Context(), io.Discard); err != nil || stand.readSettings(t) != "{}\n" {
				t.Errorf("off again: %v; the file is %s", err, stand.readSettings(t))
			}
		})
	}
}

func TestT3OnAndOff(t *testing.T) {
	stand := newStandInT3(t)
	original := madeUpT3Settings + `}`
	stand.writeSettings(t, original)
	var out bytes.Buffer
	if err := t3On(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	folder, _ := t3.StateFolder()
	copied, err := os.ReadFile(filepath.Join(folder, "settings-before.json"))
	if err != nil || string(copied) != original {
		t.Errorf("the copy: %s, %v", copied, err)
	}
	for _, name := range []string{"settings-before.json", "token.json", "setup.json", "on"} {
		if info, err := os.Stat(filepath.Join(folder, name)); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("%s: %v, %v", name, info, err)
		}
	}
	if info, _ := os.Stat(stand.settingsPath()); info.Mode().Perm() != 0o640 {
		t.Errorf("T3's settings have mode %v now", info.Mode())
	}
	for _, fact := range []string{"30 days", "`c3-broker t3 off`", "0.1.17", "c3_t3", "plugin:c3:c3, c3_codex", "broker isn't"} {
		if !strings.Contains(out.String(), fact) {
			t.Errorf("it doesn't say %q:\n%s", fact, &out)
		}
	}
	if err := errors.Join(t3Status(t.Context(), &out), t3On(t.Context(), &out)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(stand.keys, []string{"2"}) {
		t.Errorf("after a second `on` T3 accepts the keys %v", stand.keys)
	}
	if err := t3Off(t.Context(), &out); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(parsedJSON(t, stand.readSettings(t)), parsedJSON(t, original)) || len(stand.keys) != 0 {
		t.Errorf("after `off` the settings are %s, the keys %v", stand.readSettings(t), stand.keys)
	}
	if left, err := os.ReadDir(folder); err != nil || len(left) != 0 {
		t.Errorf("after `off` there is %v, %v", left, err)
	}
	if err := errors.Join(t3Off(t.Context(), &out), t3Status(t.Context(), &out)); err != nil {
		t.Errorf("off when it is off: %v", err)
	}
	if strings.Contains(out.String(), t3TestSecret) {
		t.Errorf("the key is in the output:\n%s", &out)
	}
	for _, home := range stand.homes {
		if home != stand.home {
			t.Errorf("T3's command ran for %q", home)
		}
	}
}

func TestT3OnWithoutAKeyChangesNothing(t *testing.T) {
	stand := newStandInT3(t)
	stand.writeSettings(t, `{}`)
	stand.isBroken = true
	err := t3On(t.Context(), io.Discard)
	folder, _ := t3.StateFolder()
	left, _ := os.ReadDir(folder)
	if err == nil || stand.readSettings(t) != `{}` || len(left) != 0 {
		t.Errorf("%v; the settings are %s, left: %v", err, stand.readSettings(t), left)
	}
}
