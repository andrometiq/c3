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
	"sync/atomic"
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
	if kept, err := fake.keys.renew(t.Context(), key); !errors.Is(err, ErrKeyRefused) || kept.SessionID != key.SessionID {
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
	if commands := fake.commandNames(); !slices.Equal(commands[4:], []string{"revoke 77", "list", "revoke 1"}) {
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

// T3 cuts scopes down to the names that old clients know, and has the full list in permissions.
func TestAKeyWithOtherRightsThanAskedForIsRefused(t *testing.T) {
	const two = `["orchestration:read","orchestration:operate"]`
	for answer, want := range map[string]error{
		`{"authenticated":true,"scopes":` + two + `,"permissions":["orchestration:read","orchestration:operate","settings:write"]}`: errRights,
		`{"authenticated":true,"scopes":["orchestration:read","orchestration:operate","settings:write"]}`:                           errRights,
		`{"authenticated":true,"scopes":` + two + `,"permissions":[]}`:                                                              errRights,
		`{"authenticated":true,"scopes":["orchestration:read"]}`:                                                                    errRights,
		`{"authenticated":true,"scopes":` + two + `,"permissions":["orchestration:operate","orchestration:read"]}`:                  nil,
		`{"authenticated":true,"scopes":` + two + `}`:                                                                               nil,
	} {
		fake := newFakeT3(t)
		fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
			fmt.Fprint(w, answer)
			return true
		})
		if err := fake.keys.Server.checkKey(t.Context(), Token{func() string { return secret }}); err != want {
			t.Errorf("%s: %v, want %v", answer, err, want)
		}
	}
}

// T3's command says "No active session found" and succeeds when it looks into another T3 than the server's.
func TestRevokeIsDoneOnlyWhenTheKeyNoLongerWorks(t *testing.T) {
	for name, test := range map[string]struct {
		says         string // instead of revoking the key; "": it revokes it
		isDown, isOK bool
	}{
		"revoked":                               {"", false, true},
		"revoked, T3 down":                      {"", true, true},
		"not found, T3 still accepts it":        {"No active session found for x.", false, false},
		"said to be revoked, T3 still accepts":  {"Revoked session " + sessionID(1) + ".", false, false},
		"not found, T3 down":                    {"No active session found for x.", true, false},
		"another session revoked, with T3 down": {"Revoked session " + sessionID(2) + ".", true, false},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			fake.set(func() { fake.isDown = test.isDown })
			fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
				if name == "revoke" && test.says != "" {
					fmt.Fprintln(w, test.says)
				}
				return name == "revoke" && test.says != ""
			})
			err := fake.keys.Revoke(t.Context())
			_, missing := os.Stat(fake.keys.Path)
			if (err == nil) != test.isOK || errors.Is(missing, os.ErrNotExist) != test.isOK {
				t.Errorf("ended with %v, the file: %v", err, missing)
			}
		})
	}
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
		if name == "/api/auth/session" {
			fmt.Fprint(w, `{"authenticated":true,"scopes":[],"permissions":["settings:write"]}`)
		}
		return name == "/api/auth/session"
	})
	if err := fake.keys.Revoke(t.Context()); err == nil || stored(t, fake.keys).SessionID != sessionID(1) {
		t.Errorf("a key T3 still accepts, for other rights: %v", err)
	}
	fake.answers(nil)
	fake.set(func() { fake.sessions[0].isRevoked = true })
	if err := fake.keys.Revoke(t.Context()); err != nil {
		t.Errorf("a key the owner had revoked in T3 already: %v", err)
	}
}

// Of a replaced key only the session's name is left, so T3 can't be asked with it.
func TestAReplacedKeyIsForgottenOnlyWhenItIsSurelyGone(t *testing.T) {
	for name, test := range map[string]struct {
		list   string
		isDown bool
		isGone bool
	}{
		"the command sees the key in use, not the old one": {`[{"sessionId":"` + sessionID(1) + `"}]`, false, true},
		"it sees both":                              {`[{"sessionId":"` + sessionID(1) + `"},{"sessionId":"` + sessionID(77) + `"}]`, false, false},
		"it looks into another T3":                  {`[{"sessionId":"` + sessionID(5) + `"}]`, false, false},
		"it sees the key in use, T3 doesn't answer": {`[{"sessionId":"` + sessionID(1) + `"}]`, true, false},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			key := stored(t, fake.keys)
			key.Replaced = []string{sessionID(77)}
			if err := fake.keys.save(key); err != nil {
				t.Fatal(err)
			}
			fake.set(func() { fake.isDown = test.isDown })
			fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
				if name == "list" {
					fmt.Fprintln(w, test.list)
				}
				return name == "list"
			})
			_, err := fake.keys.renew(t.Context(), key)
			if left := stored(t, fake.keys).Replaced; (err == nil) != test.isGone || (len(left) == 0) != test.isGone {
				t.Errorf("left %v, %v", left, err)
			}
			if err != nil && !strings.Contains(err.Error(), "t3 auth session revoke "+sessionID(77)) {
				t.Errorf("doesn't say what to run: %v", err)
			}
		})
	}
}

// With an old key it can't be sure of, Revoke still ends the one in use, and keeps the file for the rest.
func TestRevokeEndsTheKeyInUseEvenIfAnOldOneIsUnsure(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	key := stored(t, fake.keys)
	key.Replaced = []string{sessionID(77)}
	if err := fake.keys.save(key); err != nil {
		t.Fatal(err)
	}
	fake.answers(func(name string, _ http.ResponseWriter, _ *http.Request) bool { return name == "list" })
	if err := fake.keys.Revoke(t.Context()); err == nil || !fake.isRevoked(1) || !slices.Equal(stored(t, fake.keys).Replaced, []string{sessionID(77)}) {
		t.Errorf("ended with %v; revoked: %v", err, fake.isRevoked(1))
	}
	fake.answers(nil) // the way out: a new key, which T3's command and T3 both know
	fake.giveKey(30 * day)
	if err := fake.keys.Revoke(t.Context()); err != nil || !fake.isRevoked(2) {
		t.Errorf("then ended with %v", err)
	}
}

// beside runs other in the middle of the first command called name, giving it 300 ms before going on.
func beside(fake *fakeT3, name string, other func()) (ended chan bool) {
	ended = make(chan bool)
	var begun atomic.Bool
	fake.answers(func(called string, _ http.ResponseWriter, _ *http.Request) bool {
		if called == name && !begun.Swap(true) {
			go func() { other(); close(ended) }()
			select {
			case <-ended:
			case <-time.After(300 * time.Millisecond):
			}
		}
		return false
	})
	return ended
}

func TestARevokeDuringARenewalLeavesNoLiveKey(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	key, other := stored(t, fake.keys), *fake.keys
	var off error
	ended := beside(fake, "issue", func() { off = other.Revoke(t.Context()) })
	_, _ = fake.keys.renew(t.Context(), key)
	<-ended
	if _, err := other.Load(); off != nil || err != ErrNoKey || !fake.isRevoked(1) || !fake.isRevoked(2) {
		t.Errorf("revoke: %v, the file: %v", off, err)
	}
}

func TestAnIssueDuringARetriedRevokeKeepsTheOwnersKey(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	key, other := stored(t, fake.keys), *fake.keys
	key.Replaced = []string{sessionID(77)}
	if err := fake.keys.save(key); err != nil {
		t.Fatal(err)
	}
	var on error
	ended := beside(fake, "revoke", func() { on = other.Issue(t.Context()) })
	_, _ = fake.keys.renew(t.Context(), key)
	<-ended
	if left := stored(t, fake.keys); on != nil || left.SessionID != sessionID(2) || fake.isRevoked(2) || !fake.isRevoked(1) {
		t.Errorf("issue: %v, the file: %v", on, left)
	}
}

func TestRenewStopsWhenTheStoredKeyIsAnotherOrGone(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	old := stored(t, fake.keys)
	fake.giveKey(6 * day)
	if key, err := fake.keys.renew(t.Context(), old); err != nil || key.SessionID != sessionID(2) {
		t.Errorf("with another key stored: %v, %v", key, err)
	}
	if err := os.Remove(fake.keys.Path); err != nil {
		t.Fatal(err)
	}
	if key, err := fake.keys.renew(t.Context(), old); err != ErrNoKey || key.SessionID != "" {
		t.Errorf("with none stored: %v, %v", key, err)
	}
	if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue", "issue", "revoke 1"}) {
		t.Errorf("T3's command did %v", commands)
	}
}

func TestTheWaitForAnotherProcessEnds(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	usual := lockLimit
	lockLimit = 100 * time.Millisecond
	t.Cleanup(func() { lockLimit = usual })
	lock, err := lockFolder(t.Context(), filepath.Dir(fake.keys.Path))
	if err != nil {
		t.Fatal(err)
	}
	key := stored(t, fake.keys)
	kept, renewError := fake.keys.renew(t.Context(), key)
	for name, err := range map[string]error{"issue": fake.keys.Issue(t.Context()), "revoke": fake.keys.Revoke(t.Context()), "renew": renewError} {
		if err == nil || !strings.Contains(err.Error(), "waits 100ms at most") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if kept.SessionID != key.SessionID || len(fake.commandNames()) != 1 {
		t.Errorf("kept %v; T3's command did %v", kept, fake.commandNames())
	}
	_ = lock.Close()
	if err := fake.keys.Revoke(t.Context()); err != nil {
		t.Errorf("once it is free: %v", err)
	}
}

// crash leaves a second key in the temporary file, as a crash before the rename does.
func (f *fakeT3) crash() {
	f.t.Helper()
	other := *f.keys
	other.Path = filepath.Join(f.t.TempDir(), "elsewhere", "token.json")
	if err := errors.Join(other.Issue(f.t.Context()), os.MkdirAll(filepath.Dir(f.keys.Path), 0o700), os.Rename(other.Path, f.keys.Path+".tmp")); err != nil {
		f.t.Fatal(err)
	}
}

func TestAKeyLeftByACrashIsRevokedToo(t *testing.T) {
	for name, change := range map[string]func(*Keys) error{
		"issue":  func(k *Keys) error { return k.Issue(t.Context()) },
		"revoke": func(k *Keys) error { return k.Revoke(t.Context()) },
		"renew": func(k *Keys) error {
			key, _ := k.Load()
			_, err := k.renew(t.Context(), key)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			fake.crash()
			if err := change(fake.keys); err != nil {
				t.Fatal(err)
			}
			if !fake.isRevoked(2) || fake.isRevoked(1) != (name != "renew") {
				t.Errorf("revoked: %v and %v", fake.isRevoked(1), fake.isRevoked(2))
			}
			if _, err := os.Stat(fake.keys.Path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the temporary file: %v", err)
			}
		})
	}
	fake := newFakeT3(t)
	fake.crash()
	if err := fake.keys.Revoke(t.Context()); err != nil || !fake.isRevoked(1) {
		t.Errorf("with nothing else stored: %v", err)
	}
	if err := fake.keys.Revoke(t.Context()); err != ErrNoKey {
		t.Errorf("and again: %v", err)
	}
}

func TestAnUnreadableKeyIsNamedAsOneThatMayStillWork(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	if err := os.WriteFile(fake.keys.Path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(context.Context) error{"revoke": fake.keys.Revoke, "issue": fake.keys.Issue} {
		if err := change(t.Context()); err == nil || !strings.Contains(err.Error(), `may still work: "t3 auth session list"`) {
			t.Errorf("%s: %v", name, err)
		}
		if name == "issue" {
			if key := stored(t, fake.keys); key.SessionID != sessionID(2) {
				t.Errorf("then stored %v", key)
			}
			break // the file is whole again
		}
	}
	if err := os.WriteFile(fake.keys.Path+".tmp", []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := fake.keys.Issue(t.Context()); err == nil || !strings.Contains(err.Error(), "token.json.tmp can't be read") {
		t.Errorf("a damaged temporary file: %v", err)
	}
	if err := fake.keys.Issue(t.Context()); err != nil {
		t.Errorf("and again: %v", err)
	}
	if err := os.WriteFile(fake.keys.Path+".tmp", []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := fake.keys.Revoke(t.Context()); err == nil || !strings.Contains(err.Error(), "token.json.tmp can't be read") || !fake.isRevoked(4) {
		t.Errorf("revoke beside a damaged temporary file: %v", err)
	}
	if err := fake.keys.Revoke(t.Context()); err != ErrNoKey {
		t.Errorf("and again: %v", err)
	}
}

func TestAKeyThatRunsOutTooSoonIsNotTaken(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	fake.set(func() { fake.lifetime = 5 * day })
	key, err := fake.keys.renew(t.Context(), stored(t, fake.keys))
	if err == nil || key.SessionID != sessionID(1) || fake.isRevoked(1) || !fake.isRevoked(2) {
		t.Errorf("renewed to %v, %v", key, err)
	}
}

// What T3's command prints as an error can hold the key; the fake's does.
func TestTheCommandsErrorOutputGoesNowhere(t *testing.T) {
	fake := newFakeT3(t)
	fake.answers(func(_ string, w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(http.StatusInternalServerError)
		return true
	})
	path, usual := filepath.Join(t.TempDir(), "stderr"), os.Stderr
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	os.Stderr = file
	err = fake.keys.Issue(t.Context())
	os.Stderr = usual
	_ = file.Close()
	if printed, _ := os.ReadFile(path); err == nil || len(printed) != 0 {
		t.Errorf("ended with %v and printed %q", err, printed)
	}
}
