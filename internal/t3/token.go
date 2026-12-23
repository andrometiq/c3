package t3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"
)

const renewBefore = 7 * 24 * time.Hour // of a key's 30 days

var (
	// ErrKeyRefused doesn't say which: T3 answers both alike. C3 makes no new key by itself.
	ErrKeyRefused = errors.New("t3: T3 no longer accepts C3's key: it was revoked or ran out")
	// ErrNoKey means C3 was given no key, or gave it back.
	ErrNoKey = errors.New("t3: C3 has no key to T3")
)

// Token is T3's bearer key. The secret sits in a function, so nothing that prints a value reaches it,
// not even through an unexported field, where fmt doesn't ask Format.
type Token struct{ secret func() string }

func (Token) Format(state fmt.State, _ rune) { _, _ = io.WriteString(state, "[token]") }
func (Token) MarshalText() ([]byte, error)   { return []byte("[token]"), nil }

// header is the only way the key leaves C3's own file: to T3, on a request.
func (t Token) header() http.Header {
	if t.secret == nil {
		return http.Header{}
	}
	return http.Header{"Authorization": {"Bearer " + t.secret()}}
}

// Key is the token with what it takes to renew and revoke it.
type Key struct {
	Token     Token
	SessionID string // T3's name for the key; not a secret
	ExpiresAt time.Time
	Replaced  []string // sessions this key took over from, not revoked yet
}

// storedKey is the key in the open: the file's form, and part of what T3's command answers.
type storedKey struct {
	Token, SessionID string
	ExpiresAt        time.Time
	Replaced         []string
}

// sessionIDShape keeps anything but a session's name off a command line. A token has a dot.
var sessionIDShape = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_:-]*$`)

func parseKey(data []byte) (Key, error) {
	var stored storedKey
	if json.Unmarshal(data, &stored) != nil || stored.Token == "" || stored.ExpiresAt.IsZero() || !sessionIDShape.MatchString(stored.SessionID) {
		return Key{}, errUnreadable
	}
	return Key{Token{func() string { return stored.Token }}, stored.SessionID, stored.ExpiresAt, stored.Replaced}, nil
}

// Keys keeps C3's one key to T3 in a file only the owner can read. T3's own command makes and revokes
// it. One process at a time may change it.
type Keys struct {
	Path    string // token.json; nothing in its folder is for others
	Server  Server
	Command string // T3's command
}

// Load returns the stored key, but not one other users could have read.
func (k *Keys) Load() (Key, error) {
	for _, path := range []string{filepath.Dir(k.Path), k.Path} {
		info, err := os.Lstat(path)
		if err == nil && runtime.GOOS != "windows" && (info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o077 != 0) {
			return Key{}, fmt.Errorf("t3: %s is open to others (%v), so C3 won't use its key; make a new one", path, info.Mode())
		}
	}
	return k.read()
}

func (k *Keys) read() (Key, error) {
	data, err := os.ReadFile(k.Path)
	if errors.Is(err, os.ErrNotExist) {
		err = ErrNoKey
	}
	if err != nil {
		return Key{}, err
	}
	return parseKey(data)
}

// save fails only while the old file still stands: after the rename nothing can.
func (k *Keys) save(key Key) error {
	folder, temporary := filepath.Dir(k.Path), k.Path+".tmp"
	data, err := json.Marshal(storedKey{key.Token.secret(), key.SessionID, key.ExpiresAt, key.Replaced})
	if err = errors.Join(err, os.MkdirAll(folder, 0o700), os.Chmod(folder, 0o700)); err != nil {
		return err
	}
	_ = os.Remove(temporary) // left by a crash
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(temporary)
	_, err = file.Write(data)
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := os.Rename(temporary, k.Path); err != nil {
		return err
	}
	if opened, err := os.Open(folder); err == nil { // the old key is revoked next, so make sure of the new one
		_, _ = opened.Sync(), opened.Close()
	}
	return nil
}

// Issue gives C3 a new key on the owner's word, whatever became of the one before, which is revoked.
func (k *Keys) Issue(ctx context.Context) error {
	old, _ := k.read()
	key, err := k.replace(ctx, old)
	if err == nil {
		_, err = k.revokeReplaced(ctx, key)
	}
	return err
}

// Revoke gives the key back; ErrNoKey if there is none. The file stays until T3 has agreed, so a failure
// can be tried again.
func (k *Keys) Revoke(ctx context.Context) error {
	key, err := k.read()
	if err == nil {
		err = k.revoke(ctx, append(key.Replaced, key.SessionID)...)
	}
	if err == nil {
		err = os.Remove(k.Path)
	}
	return err
}

// renew replaces a key near its end. It returns the key to use from now on, which can be a new one even
// beside an error. Only a key T3 still accepts is replaced: a revoked one must stay revoked.
func (k *Keys) renew(ctx context.Context, key Key) (Key, error) {
	if time.Until(key.ExpiresAt) < renewBefore {
		if err := k.Server.checkKey(ctx, key.Token); err != nil {
			return key, err
		}
		fresh, err := k.replace(ctx, key)
		if err != nil {
			return key, err
		}
		key = fresh
	}
	return k.revokeReplaced(ctx, key)
}

// replace makes a key, sees that T3 accepts it, and stores it. If that fails, the old one stays in use
// and the new one is revoked.
func (k *Keys) replace(ctx context.Context, old Key) (Key, error) {
	ctx = context.WithoutCancel(ctx) // being told to stop must not leave a key nobody knows of
	answer, err := k.run(ctx, "issue", "--scope", scopes[0], "--scope", scopes[1], "--ttl", "30d", "--label", "C3", "--json")
	if err != nil {
		return Key{}, err
	}
	key, err := parseKey(answer)
	if err != nil {
		return Key{}, fmt.Errorf(`%w: the new key, which "t3 auth session list" shows as C3`, err)
	}
	if key.Replaced = old.Replaced; old.SessionID != "" {
		key.Replaced = append(key.Replaced, old.SessionID)
	}
	if err = k.Server.checkKey(ctx, key.Token); err == nil {
		err = k.save(key)
	}
	if err != nil {
		// Not wrapped: T3 refusing the new key says nothing about the old one.
		return Key{}, errors.Join(fmt.Errorf("t3: the new key was not stored: %v", err), k.revoke(ctx, key.SessionID))
	}
	return key, nil
}

// revokeReplaced leaves the sessions in the file when it fails, for the next check to try again.
func (k *Keys) revokeReplaced(ctx context.Context, key Key) (Key, error) {
	if len(key.Replaced) == 0 {
		return key, nil
	}
	if err := k.revoke(ctx, key.Replaced...); err != nil {
		return key, err
	}
	key.Replaced = nil
	return key, k.save(key)
}

func (k *Keys) revoke(ctx context.Context, sessions ...string) error {
	for _, session := range sessions {
		if _, err := k.run(ctx, "revoke", session); err != nil {
			return err
		}
	}
	return nil
}

// run calls "t3 auth session". The key comes back through a pipe; what T3 prints never goes into an error.
func (k *Keys) run(ctx context.Context, arguments ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var output bytes.Buffer
	command := exec.CommandContext(ctx, k.Command, append([]string{"auth", "session"}, arguments...)...)
	command.Stdout, command.WaitDelay = &output, 5*time.Second
	if err := command.Run(); err != nil {
		return nil, fmt.Errorf(`t3: "t3 auth session %s": %w`, arguments[0], err)
	}
	return output.Bytes(), nil
}

// redact takes the key out of what T3 says.
func (t Token) redact(text string) string { return strings.ReplaceAll(text, t.secret(), "[token]") }
