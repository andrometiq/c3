package t3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

const day = 24 * time.Hour

// everyForm prints a value in the ways a log or an error could.
func everyForm(value any) string {
	var out bytes.Buffer
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%t", "%p", "%T", "%10.3s"} {
		fmt.Fprintf(&out, verb+"\n", value)
	}
	fmt.Fprintln(&out, value)
	data, err := json.Marshal(value)
	fmt.Fprintln(&out, string(data), err)
	slog.New(slog.NewTextHandler(&out, nil)).Info("m", "value", value)
	slog.New(slog.NewJSONHandler(&out, nil)).Info("m", "value", value)
	return out.String()
}

// requireNoKey fails if any of the values shows a key in some form.
func requireNoKey(t *testing.T, values ...any) {
	t.Helper()
	for _, value := range values {
		out := everyForm(value)
		if strings.Contains(out, secret) || strings.Contains(out, fmt.Sprintf("%x", secret)) || strings.Contains(out, fmt.Sprintf("%X", secret)) {
			t.Errorf("the key is in %T: %s", value, out)
		}
	}
}

func stored(t *testing.T, keys *Keys) Key {
	t.Helper()
	key, err := keys.Load()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestNothingPrintsTheKey(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	key := stored(t, fake.keys)
	hidden := struct{ key Key }{key}
	requireNoKey(t, key.Token, &key.Token, key, &key, hidden, &hidden, []Token{key.Token}, map[string]Token{"a": key.Token},
		struct{ conn struct{ token *Token } }{struct{ token *Token }{&key.Token}}, fmt.Errorf("with %v and %+v", key.Token, key), *fake.keys)
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		if got := fmt.Sprintf(verb, key.Token); got != "[token]" {
			t.Errorf("%s prints %s", verb, got)
		}
	}
	if data, err := json.Marshal(key); err != nil || !strings.Contains(string(data), `"Token":"[token]"`) {
		t.Errorf("in JSON: %s, %v", data, err)
	}
	if !strings.Contains(key.Token.secret(), secret) {
		t.Error("the search looked for something the key doesn't hold")
	}
}

func TestIssueAsksForTwoScopesAndStoresTheKeyForTheOwnerOnly(t *testing.T) {
	fake := newFakeT3(t)
	folder := filepath.Dir(fake.keys.Path)
	if err := os.MkdirAll(folder, 0o755); err != nil {
		t.Fatal(err)
	}
	fake.giveKey(30 * day)
	want := []string{"auth", "session", "issue", "--scope", "orchestration:operate", "--scope", "orchestration:read", "--ttl", "30d", "--label", "C3", "--json"}
	if !slices.Equal(fake.arguments()[0], want) {
		t.Errorf("T3's command got %q", fake.arguments()[0])
	}
	entries, _ := os.ReadDir(folder)
	if len(entries) != 1 || entries[0].Name() != "token.json" {
		t.Errorf("the folder holds %v", entries)
	}
	if runtime.GOOS != "windows" {
		for path, mode := range map[string]os.FileMode{folder: 0o700, fake.keys.Path: 0o600} {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != mode {
				t.Errorf("%s: %v, %v", path, info.Mode(), err)
			}
		}
	}
	if key := stored(t, fake.keys); key.SessionID != sessionID(1) || key.Token.secret() != token(1) || time.Until(key.ExpiresAt) < 29*day {
		t.Errorf("stored %v", key)
	}
}

func TestAKeyOthersCouldReadIsNotUsed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows has no such modes")
	}
	for name, open := range map[string]func(path string) error{
		"file open to the group":   func(path string) error { return os.Chmod(path, 0o640) },
		"file open to all":         func(path string) error { return os.Chmod(path, 0o604) },
		"folder open to the group": func(path string) error { return os.Chmod(filepath.Dir(path), 0o750) },
		"file is a link": func(path string) error {
			return errors.Join(os.Rename(path, path+".real"), os.Symlink(path+".real", path))
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			if err := open(fake.keys.Path); err != nil {
				t.Fatal(err)
			}
			if _, err := fake.keys.Load(); err == nil || !strings.Contains(err.Error(), "open to others") {
				t.Errorf("loaded with %v", err)
			}
			fake.giveKey(30 * day) // the way out that the error names
			if key := stored(t, fake.keys); key.SessionID != sessionID(2) {
				t.Errorf("then stored %v", key)
			}
			if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue", "issue", "revoke 1"}) {
				t.Errorf("T3's command did %v", commands)
			}
		})
	}
}

// The connection can outlive a revoke for a moment, and a renewal can fall into it.
func TestRenewingARevokedKeyMakesNoNewOne(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	fake.set(func() { fake.sessions[0].isRevoked = true })
	key := stored(t, fake.keys)
	if kept, err := fake.keys.renew(t.Context(), key); err != ErrKeyRefused || kept.SessionID != key.SessionID {
		t.Errorf("renewed to %v, %v", kept, err)
	}
	if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue"}) {
		t.Errorf("T3's command did %v", commands)
	}
}

func TestRevokeForgetsTheKeyOnlyOnceT3Agreed(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	key := stored(t, fake.keys)
	key.Replaced = []string{"00000000-0000-4000-8000-000000000077"}
	if err := fake.keys.save(key); err != nil {
		t.Fatal(err)
	}
	fake.answers(func(_ string, w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	})
	if err := fake.keys.Revoke(t.Context()); err == nil || stored(t, fake.keys).SessionID != key.SessionID {
		t.Errorf("a failed revoke: %v", err)
	}
	fake.answers(nil)
	if err := fake.keys.Revoke(t.Context()); err != nil || !fake.isRevoked(1) {
		t.Errorf("revoke: %v", err)
	}
	if commands := fake.commandNames(); !slices.Equal(commands[2:], []string{"revoke 77", "revoke 1"}) {
		t.Errorf("T3's command did %v", commands)
	}
	if _, err := os.Stat(fake.keys.Path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the file: %v", err)
	}
	if err := fake.keys.Revoke(t.Context()); err != ErrNoKey {
		t.Errorf("a second revoke: %v", err)
	}
}

func TestBeingToldToStopLeavesNoUnknownKey(t *testing.T) {
	fake := newFakeT3(t)
	ctx, cancel := context.WithCancel(t.Context())
	fake.answers(func(name string, _ http.ResponseWriter, _ *http.Request) bool {
		if name == "issue" {
			cancel()
		}
		return false
	})
	if err := fake.keys.Issue(ctx); err != nil {
		t.Fatal(err)
	}
	if key := stored(t, fake.keys); key.SessionID != sessionID(1) {
		t.Errorf("stored %v", key)
	}
}
