// Package c3dir says where C3's own folders and files are on this machine, and
// holds the lock that lets only one broker run. The broker, the adapters and the
// tools share it, so it imports none of them.
package c3dir

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// runtimeDir returns the per-user runtime directory for the broker's socket
// + pidfile. CRITICAL: must be deterministic across all broker invocations,
// regardless of the calling process's env.
//
// 2026-05-09 incident: two brokers spawned with different
// XDG_RUNTIME_DIR (one from a shell with the env set, one from a codex-side
// spawn without). The env-fallback `/tmp/c3-$UID.sock` was used by one
// while the other used `/run/user/$UID/c3.sock` — two listen sockets,
// two pollers, both 409'd against Telegram, and adapters scattered between
// them depending on each adapter's own env. Symptom: messages delivered to
// the wrong broker → fallback fired despite a valid claim on the other one.
//
// Resolution: XDG_RUNTIME_DIR if it is a folder, else `/run/user/$UID` (the
// systemd-logind convention on every modern Linux distro) even when the env
// doesn't name it. Only then `/tmp/c3-$UID/`.
func runtimeDir() (string, error) {
	if runtime.GOOS == "windows" {
		base := os.Getenv("LOCALAPPDATA")
		if base == "" {
			if home, err := os.UserHomeDir(); err == nil {
				base = filepath.Join(home, "AppData", "Local")
			} else {
				base = os.TempDir()
			}
		}
		dir := filepath.Join(base, "c3")
		if err := os.MkdirAll(dir, 0700); err != nil {
			return "", fmt.Errorf("create runtime directory %s: %w", dir, err)
		}
		return dir, nil
	}
	if dir := UserRuntime(); dir != "" {
		return dir, nil
	}
	// Last resort: a per-uid tmp dir. /tmp is attacker-writable, so never
	// follow a pre-planted symlink or accept a path owned/configured by someone
	// else. A failure here is fatal to path resolution; silently returning the
	// target would hand the broker socket, pid file, and caps file to an
	// untrusted filesystem object.
	uid := os.Getuid()
	tmp := fmt.Sprintf("/tmp/c3-%d", uid)
	return validateOrCreatePrivateRuntimeDir(tmp, uint32(uid))
}

// UserRuntime is the folder the system itself gives this user for sockets, or ""
// when there is none.
func UserRuntime() string {
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		// Use env if set, but check that it exists.
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x
		}
	}
	// Independent probe of the canonical Linux per-user runtime dir.
	canonical := fmt.Sprintf("/run/user/%d", os.Getuid())
	if st, err := os.Stat(canonical); err == nil && st.IsDir() {
		return canonical
	}
	return ""
}

// State is the folder for what C3 keeps between runs: $XDG_STATE_HOME/c3, else
// ~/.local/state/c3. Without a home folder it returns the error and also the
// path, which is then relative, for callers that go on without one.
func State() (string, error) {
	if x := os.Getenv("XDG_STATE_HOME"); x != "" {
		return filepath.Join(x, "c3"), nil
	}
	home, err := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", "c3"), err
}

// T3State is the folder for what C3 stores about T3, inside State.
func T3State() (string, error) {
	state, err := State()
	if err != nil {
		return "", err
	}
	return filepath.Join(state, "t3"), nil
}

// ValidateOrCreatePrivateDir is validateOrCreatePrivateRuntimeDir for this
// process's user: it creates path as a 0700 directory, or accepts an existing
// one only when it is a real directory (not a symlink) owned by this user with
// mode 0700. Adapters use it for their own sockets' directories. Not for
// Windows, where ownership metadata is unsupported and it always fails.
func ValidateOrCreatePrivateDir(path string) (string, error) {
	return validateOrCreatePrivateRuntimeDir(path, uint32(os.Getuid()))
}

func validateOrCreatePrivateRuntimeDir(path string, uid uint32) (string, error) {
	if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return "", fmt.Errorf("create private runtime directory %s: %w", path, err)
	}
	st, err := os.Lstat(path)
	if err != nil {
		return "", fmt.Errorf("inspect private runtime directory %s: %w", path, err)
	}
	if !st.IsDir() {
		return "", fmt.Errorf("private runtime path %s is not a directory (symlinks are not allowed)", path)
	}
	ownerUID, ok := runtimeDirOwnerUID(st)
	if !ok {
		return "", fmt.Errorf("private runtime path %s has unsupported ownership metadata", path)
	}
	if ownerUID != uid {
		return "", fmt.Errorf("private runtime path %s is owned by uid %d, want %d", path, ownerUID, uid)
	}
	if mode := st.Mode().Perm(); mode != 0700 {
		return "", fmt.Errorf("private runtime path %s has mode %04o, want 0700", path, mode)
	}
	return path, nil
}

// SocketPath returns the broker's listening socket path. Deterministic
// across invocations (see runtimeDir for why this matters).
func SocketPath() (string, error) {
	dir, err := runtimeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "c3.sock"), nil
}

// PidFilePath returns the broker's flock pid-file path. Same dir as the
// socket — single source of truth, no env-fork-induced split.
func PidFilePath() (string, error) {
	dir, err := runtimeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "c3-broker.pid"), nil
}

// CapsFilePath returns the broker's capabilities-marker file path.
// Written by the broker at daemon startup with one capability per line
// (e.g. "sighup-reload\n"). The /c3:reload-config slash command reads
// this file to decide whether the running broker supports SIGHUP-driven
// config reload — sending SIGHUP to a pre-2026-05-15 broker terminates
// the process (Go's default handler) and indirectly kills the MCP
// adapter via CC's recycle behavior, so the slash command refuses to
// fire when the capability isn't advertised.
func CapsFilePath() (string, error) {
	dir, err := runtimeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "c3-broker.caps"), nil
}

func ensureParentDir(path string) error {
	dir := filepath.Dir(path)
	return os.MkdirAll(dir, 0700)
}
