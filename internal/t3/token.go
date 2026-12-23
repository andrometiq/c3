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
	"slices"
	"time"
)

const renewBefore = 7 * 24 * time.Hour // of a key's 30 days

var (
	lockLimit    = 2 * time.Minute // how long C3 waits for another process that changes the key
	commandLimit = time.Minute     // and for T3's command
)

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
	Token         Token
	SessionID     string // T3's name for the key; not a secret
	EnvironmentID string // T3's name for itself: the T3 that made the key
	ExpiresAt     time.Time
	Replaced      []string // sessions this key took over from, not revoked yet
}

// storedKey is the key in the open: the file's form, and part of what T3's command answers.
type storedKey struct {
	Token, SessionID, EnvironmentID string
	ExpiresAt                       time.Time
	Replaced                        []string
}

// sessionIDShape keeps anything but a session's name off a command line. A token has a dot.
var sessionIDShape = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_:-]*$`)

// parseKey takes the key at the start of data. T3's command can print more after it, such as why it failed.
func parseKey(data []byte) (Key, error) {
	var stored storedKey
	if json.NewDecoder(bytes.NewReader(data)).Decode(&stored) != nil || stored.Token == "" || stored.ExpiresAt.IsZero() || !sessionIDShape.MatchString(stored.SessionID) {
		return Key{}, errUnreadable
	}
	return Key{Token{func() string { return stored.Token }}, stored.SessionID, stored.EnvironmentID, stored.ExpiresAt, stored.Replaced}, nil
}

// Keys keeps C3's one key to T3 in a file only the owner can read. T3's own command makes and revokes
// it. A lock on the folder lets one process at a time change it.
type Keys struct {
	Path    string // token.json; nothing in its folder is for others
	Server  Server
	Command string // T3's command
	Home    string // T3's folder, for the command and to find the server; empty in tests
}

// checkKey asks about a key, but only the T3 that made it: any other says that it doesn't know the key, which
// would read as revoked.
func (k *Keys) checkKey(ctx context.Context, key Key) error {
	environment, err := k.Server.environmentID(ctx)
	if err != nil {
		return err
	}
	if environment != key.EnvironmentID {
		return k.otherT3()
	}
	return k.Server.checkKey(ctx, key.Token)
}

func (k *Keys) otherT3() error {
	return fmt.Errorf("%w; give C3 the T3CODE_HOME of the one that did, or, if that no longer exists, delete %s", errOtherT3, k.Path)
}

// Load returns the stored key, but not one other users could have read.
func (k *Keys) Load() (Key, error) {
	for _, path := range []string{filepath.Dir(k.Path), k.Path} {
		info, err := os.Lstat(path)
		if err == nil && (info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o077 != 0) {
			return Key{}, fmt.Errorf("t3: %s is open to others (%v), so C3 won't use its key; make a new one", path, info.Mode())
		}
	}
	return readKey(k.Path)
}

func readKey(path string) (Key, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Key{}, ErrNoKey
	}
	key, unreadable := parseKey(data)
	if err != nil || unreadable != nil {
		return Key{}, fmt.Errorf(`t3: %s can't be read, so a key in it may still work: end every one that "t3 auth session list" shows as C3 with "t3 auth session revoke", then make a new key`, path)
	}
	return key, nil
}

// readAll takes along a key that a crash left in the temporary file. A key can come beside an error.
func (k *Keys) readAll() (Key, error) {
	key, err := readKey(k.Path)
	switch left, leftError := readKey(k.Path + ".tmp"); {
	case errors.Is(leftError, ErrNoKey):
	case errors.Is(err, ErrNoKey):
		return left, leftError
	case leftError != nil:
		err = errors.Join(err, leftError)
	case left.SessionID != key.SessionID && !slices.Contains(key.Replaced, left.SessionID):
		key.Replaced = append(key.Replaced, left.SessionID)
	}
	return key, err
}

// locked does work while no other process changes the key. Each step of the work has a time limit of its own.
func (k *Keys) locked(ctx context.Context, work func() error) error {
	folder := filepath.Dir(k.Path)
	if err := errors.Join(os.MkdirAll(folder, 0o700), os.Chmod(folder, 0o700)); err != nil {
		return err
	}
	lock, err := lockFolder(ctx, folder)
	if err != nil {
		return fmt.Errorf("t3: C3 can't have %s to itself and waits %v at most, so nothing was changed; if another C3 process is changing the key, try again: %w", folder, lockLimit, err)
	}
	defer lock.Close() // unlocks
	return work()
}

// save fails only while the old file still stands: after the rename nothing can.
func (k *Keys) save(key Key) error {
	folder, temporary := filepath.Dir(k.Path), k.Path+".tmp"
	data, _ := json.Marshal(storedKey{key.Token.secret(), key.SessionID, key.EnvironmentID, key.ExpiresAt, key.Replaced})
	_ = os.Remove(temporary) // left by a crash; readAll took its key along
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer os.Remove(temporary)
	_, err = file.Write(data)
	if err = errors.Join(err, file.Sync(), file.Close()); err == nil {
		err = os.Rename(temporary, k.Path)
	}
	opened, _ := os.Open(folder)
	_, _ = opened.Sync(), opened.Close() // the old key is revoked next, so make sure of the new one
	return err
}

// Issue gives C3 a new key on the owner's word, whatever became of the one before, which is revoked. When
// only that fails, the error comes beside a stored new key.
func (k *Keys) Issue(ctx context.Context) error {
	return k.locked(ctx, func() error {
		old, readError := k.readAll()
		if errors.Is(readError, ErrNoKey) {
			readError = nil
		}
		key, err := k.replace(ctx, old)
		if readError != nil && key.SessionID != old.SessionID {
			readError = fmt.Errorf(`t3: C3 has a new key, session %s, but couldn't read what was stored before, so an older key may still work: end any other that "t3 auth session list" shows as C3 with "t3 auth session revoke"`, key.SessionID)
		}
		return errors.Join(err, readError)
	})
}

// Revoke gives the key back; ErrNoKey if there is none. The file stays until none of its keys works any
// more, so a failure can be tried again.
func (k *Keys) Revoke(ctx context.Context) error {
	return k.locked(ctx, func() error {
		key, readError := k.readAll()
		if key.SessionID == "" {
			return readError
		}
		key, err := k.revokeReplaced(ctx, key) // first, as isGone needs a key that works
		if err = errors.Join(err, k.revoke(ctx, key)); err == nil {
			err = errors.Join(os.RemoveAll(k.Path+".tmp"), os.RemoveAll(k.Path))
		}
		return errors.Join(readError, err)
	})
}

// renew replaces a key near its end, but only one T3 still accepts: a revoked key must stay revoked. It
// returns the key to use from now on. That can be a new one even beside an error, and it is what another
// process stored meanwhile, or none.
func (k *Keys) renew(ctx context.Context, used Key) (key Key, err error) {
	key = used
	err = k.locked(ctx, func() (err error) {
		var readError error
		if key, readError = k.readAll(); key.SessionID != used.SessionID {
			return readError
		}
		if time.Until(key.ExpiresAt) < renewBefore {
			if err = k.checkKey(ctx, key); err == nil {
				key, err = k.replace(ctx, key)
			}
		} else {
			key, err = k.revokeReplaced(ctx, key)
		}
		return errors.Join(readError, err)
	})
	return key, err
}

// replace makes a key, sees that T3 accepts it, stores it, and revokes the old one. If the new one can't be
// stored, it is revoked instead, and the old one stays in use.
func (k *Keys) replace(ctx context.Context, old Key) (Key, error) {
	environment, err := k.Server.environmentID(ctx)
	if err != nil {
		return old, err
	}
	if old.SessionID != "" && old.EnvironmentID != environment { // its session can't be ended here
		return old, k.otherT3()
	}
	ctx = context.WithoutCancel(ctx) // being told to stop must not leave a key nobody knows of
	answer, failed := k.run(ctx, "issue", "--scope", scopes[0], "--scope", scopes[1], "--ttl", "30d", "--label", "C3", "--json")
	key, err := parseKey(answer) // one it printed before it failed is as good, and nobody else knows of it
	if err != nil && failed != nil {
		return old, fmt.Errorf(`%w; if T3 made a key before that, "t3 auth session list" shows it as C3`, failed)
	}
	if err != nil {
		return old, fmt.Errorf(`%w: the new key, which "t3 auth session list" shows as C3`, err)
	}
	key.EnvironmentID = environment
	if key.Replaced = old.Replaced; old.SessionID != "" {
		key.Replaced = append(key.Replaced, old.SessionID)
	}
	switch err = k.checkKey(ctx, key); {
	case errors.Is(err, ErrKeyRefused):
		err = fmt.Errorf("t3: the new key was not stored: the T3 at %s doesn't know it, so T3's command made it in another T3; give C3 the T3CODE_HOME that this one runs with", k.Server)
		if k.end(ctx, key.SessionID) != nil { // the refusal by this T3 doesn't tell whether that worked
			err = errors.Join(err, fmt.Errorf(`t3: it may still work in the other T3; before you change T3CODE_HOME, run "t3 auth session revoke %s"`, key.SessionID))
		}
		return old, err
	case err == nil && time.Until(key.ExpiresAt) < renewBefore:
		err = errors.New("T3 lets it run out too soon to be renewed in time")
	}
	if err == nil {
		err = k.save(key)
	}
	if err != nil {
		// Not wrapped: T3 refusing the new key says nothing about the old one.
		return old, errors.Join(fmt.Errorf("t3: the new key was not stored: %v", err), k.revoke(ctx, key))
	}
	return k.revokeReplaced(ctx, key)
}

// revokeReplaced leaves the sessions it isn't sure of in the file, for the next check to try again.
func (k *Keys) revokeReplaced(ctx context.Context, key Key) (Key, error) {
	var kept []string
	var failures []error
	for _, old := range key.Replaced {
		if err := k.end(ctx, old); err != nil && !k.isGone(ctx, old, key) {
			kept, failures = append(kept, old), append(failures, err)
		}
	}
	if len(kept) < len(key.Replaced) {
		key.Replaced = kept
		failures = append(failures, k.save(key))
	}
	return key, errors.Join(failures...)
}

// isGone: T3's command finds no such session, and is known to look into the T3 that C3 is connected to,
// because the key in use is active in both. T3 doesn't tell a revoked session from one it never had.
func (k *Keys) isGone(ctx context.Context, old string, key Key) bool {
	active, err := k.run(ctx, "list", "--json")
	has := func(session string) bool { return bytes.Contains(active, []byte(`"`+session+`"`)) }
	return err == nil && has(key.SessionID) && !has(old) && k.checkKey(ctx, key) == nil
}

// revoke ends a key and asks T3 itself whether that worked. If T3 can't say, its command's word must do.
func (k *Keys) revoke(ctx context.Context, key Key) error {
	err := k.end(ctx, key.SessionID)
	switch answer := k.checkKey(ctx, key); {
	case errors.Is(answer, ErrKeyRefused):
		return nil
	case answer == nil || errors.Is(answer, errRights):
		return errors.Join(errors.New("t3: T3 still accepts the key"), err)
	case errors.Is(answer, errOtherT3) && err != nil:
		return errors.Join(answer, err)
	}
	return err
}

// end revokes a session. T3's command also succeeds when it finds none, which is an error here.
func (k *Keys) end(ctx context.Context, session string) error {
	answer, err := k.run(ctx, "revoke", session)
	if err == nil && bytes.Contains(answer, []byte("Revoked session "+session)) {
		return nil
	}
	return errors.Join(err, fmt.Errorf(`t3: a key of C3 may still work; run "t3 auth session revoke %s" with the T3CODE_HOME that T3 runs with`, session))
}

// run calls "t3 auth session". The key comes back through a pipe; what T3 prints never goes into an error,
// but is returned beside one.
func (k *Keys) run(ctx context.Context, arguments ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, commandLimit)
	defer cancel()
	var output bytes.Buffer
	command := exec.CommandContext(ctx, k.Command, append([]string{"auth", "session"}, arguments...)...)
	command.Stdout, command.WaitDelay = &output, 5*time.Second
	if k.Home != "" {
		command.Env = append(os.Environ(), "T3CODE_HOME="+k.Home)
	}
	err := command.Run()
	if err != nil {
		err = fmt.Errorf(`t3: "t3 auth session %s": %w`, arguments[0], err)
	}
	return output.Bytes(), err
}
