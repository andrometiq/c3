// Package agyhandoff stores volatile, RAM-backed runtime rendezvous files
// mapping an Antigravity CLI owner key (agy_<boot8>_<pid>_<starttime>) to the
// live language-server endpoint needed by `agy agentapi send-message`.
//
// Files live under <runtimeDir>/c3/agy-live/<ownerKey>.json (tmpfs on Linux,
// mode 0700 dir / 0600 files) so CSRF tokens never touch persistent disk.
// Both Write and Read enforce strict validation on owner key, conversation ID,
// loopback-only LS address, non-empty CSRF token, and optional executable path.
package agyhandoff

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/osutil"
)

// LiveEndpoint is the volatile hook -> adapter handoff payload for live push.
type LiveEndpoint struct {
	ConversationID string `json:"conversation_id"`
	LSAddress      string `json:"ls_address"`
	CSRFToken      string `json:"csrf_token"`
	AgentAPIExe    string `json:"agentapi_exe,omitempty"`
	UnixNano       int64  `json:"unix_nano"`
}

var (
	dirOverrideMu sync.RWMutex
	dirOverride   string
)

// SetDirForTesting overrides the agy-live directory for tests and returns a
// restore function.
func SetDirForTesting(dir string) func() {
	dirOverrideMu.Lock()
	prev := dirOverride
	dirOverride = dir
	dirOverrideMu.Unlock()
	return func() {
		dirOverrideMu.Lock()
		dirOverride = prev
		dirOverrideMu.Unlock()
	}
}

func currentDirOverride() string {
	dirOverrideMu.RLock()
	defer dirOverrideMu.RUnlock()
	return dirOverride
}

// Dir returns <runtimeDir>/c3/agy-live (or the test override directory).
func Dir() (string, error) {
	if override := currentDirOverride(); override != "" {
		return override, nil
	}
	base, err := runtimeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(base, "c3", "agy-live"), nil
}

// runtimeDir mirrors internal/broker/paths.go's deterministic runtime-dir
// resolution: $XDG_RUNTIME_DIR -> /run/user/$UID -> validated 0700 /tmp/c3-$UID.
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
			return "", fmt.Errorf("agyhandoff: create runtime dir: %w", err)
		}
		return dir, nil
	}
	uid := os.Getuid()
	if x := os.Getenv("XDG_RUNTIME_DIR"); x != "" {
		if st, err := os.Stat(x); err == nil && st.IsDir() {
			return x, nil
		}
	}
	canonical := fmt.Sprintf("/run/user/%d", uid)
	if st, err := os.Stat(canonical); err == nil && st.IsDir() {
		return canonical, nil
	}
	tmp := fmt.Sprintf("/tmp/c3-%d", uid)
	return ensurePrivateDir(tmp, uint32(uid))
}

func ensurePrivateDir(path string, uid uint32) (string, error) {
	if err := os.Mkdir(path, 0700); err != nil && !os.IsExist(err) {
		return "", fmt.Errorf("agyhandoff: create private dir %s: %w", path, err)
	}
	if err := validatePrivateDir(path, uid); err != nil {
		return "", err
	}
	return path, nil
}

func validatePrivateDir(path string, uid uint32) error {
	st, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("agyhandoff: inspect dir %s: %w", path, err)
	}
	if !st.IsDir() {
		return fmt.Errorf("agyhandoff: %s is not a directory (symlinks are not allowed)", path)
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	ownerUID, ok := fileOwnerUID(st)
	if !ok {
		return fmt.Errorf("agyhandoff: %s has unsupported ownership metadata", path)
	}
	if ownerUID != uid {
		return fmt.Errorf("agyhandoff: %s owned by uid %d, want %d", path, ownerUID, uid)
	}
	if mode := st.Mode().Perm(); mode != 0700 {
		return fmt.Errorf("agyhandoff: %s has mode %04o, want 0700", path, mode)
	}
	return nil
}

func ensureStoreDir() (string, error) {
	uid := uint32(os.Getuid())
	if override := currentDirOverride(); override != "" {
		return ensurePrivateDir(override, uid)
	}
	base, err := runtimeDir()
	if err != nil {
		return "", err
	}
	c3Dir, err := ensurePrivateDir(filepath.Join(base, "c3"), uid)
	if err != nil {
		return "", err
	}
	return ensurePrivateDir(filepath.Join(c3Dir, "agy-live"), uid)
}

// ParseOwnerKey validates and parses an owner key of the form
// agy_<8-hex-boot>_<pid>_<starttime>.
func ParseOwnerKey(key string) (boot8 string, pid int, startTime int64, ok bool) {
	if key == "" || key != filepath.Base(key) || key == "." || key == ".." {
		return "", 0, 0, false
	}
	if strings.ContainsAny(key, `/\`) {
		return "", 0, 0, false
	}
	rest, hasPrefix := strings.CutPrefix(key, "agy_")
	if !hasPrefix {
		return "", 0, 0, false
	}
	parts := strings.Split(rest, "_")
	if len(parts) != 3 {
		return "", 0, 0, false
	}
	boot := parts[0]
	if len(boot) != 8 {
		return "", 0, 0, false
	}
	for i := 0; i < len(boot); i++ {
		c := boot[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return "", 0, 0, false
		}
	}
	p, err := strconv.Atoi(parts[1])
	if err != nil || p <= 1 || strconv.Itoa(p) != parts[1] {
		return "", 0, 0, false
	}
	st, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || st < 0 || strconv.FormatInt(st, 10) != parts[2] {
		return "", 0, 0, false
	}
	return boot, p, st, true
}

// ValidateConversationID checks that id is safe to use as a filename stem and
// CLI positional argument (no path separators, whitespace, control chars, or
// leading dash).
func ValidateConversationID(id string) error {
	if id == "" {
		return errors.New("agyhandoff: empty conversation_id")
	}
	if id == "." || id == ".." || id != filepath.Base(id) || strings.ContainsAny(id, `/\`) {
		return fmt.Errorf("agyhandoff: unsafe conversation_id %q", id)
	}
	if strings.HasPrefix(id, "-") {
		return errors.New("agyhandoff: conversation_id must not start with '-'")
	}
	for _, r := range id {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return errors.New("agyhandoff: conversation_id contains whitespace or control character")
		}
	}
	return nil
}

// ValidateLSAddress ensures addr is a valid host:port targeting loopback only
// (localhost or loopback IP with port 1..65535). Rejects 0.0.0.0, ::, remote
// IPs, and non-localhost hostnames.
func ValidateLSAddress(addr string) error {
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("agyhandoff: invalid ls_address: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 || strconv.Itoa(port) != portStr {
		return fmt.Errorf("agyhandoff: invalid ls_address port %q", portStr)
	}
	if strings.EqualFold(host, "localhost") {
		return nil
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("agyhandoff: ls_address host %q is not loopback", host)
	}
	return nil
}

// ValidateAgentAPIExe checks an optional executable path: empty is allowed;
// otherwise it must be an absolute path without control characters or newlines.
func ValidateAgentAPIExe(exe string) error {
	if exe == "" {
		return nil
	}
	if !filepath.IsAbs(exe) {
		return fmt.Errorf("agyhandoff: agentapi_exe must be an absolute path")
	}
	for _, r := range exe {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("agyhandoff: agentapi_exe contains control character")
		}
	}
	return nil
}

// Validate checks every field of a LiveEndpoint. Error messages never include
// CSRFToken.
func Validate(ep LiveEndpoint) error {
	if err := ValidateConversationID(ep.ConversationID); err != nil {
		return err
	}
	if err := ValidateLSAddress(ep.LSAddress); err != nil {
		return err
	}
	if ep.CSRFToken == "" {
		return errors.New("agyhandoff: empty csrf_token")
	}
	if strings.ContainsAny(ep.CSRFToken, "\x00\r\n") {
		return errors.New("agyhandoff: csrf_token contains invalid control character")
	}
	if err := ValidateAgentAPIExe(ep.AgentAPIExe); err != nil {
		return err
	}
	return nil
}

// Path returns the validated path <dir>/<ownerKey>.json.
func Path(ownerKey string) (string, error) {
	if _, _, _, ok := ParseOwnerKey(ownerKey); !ok {
		return "", fmt.Errorf("agyhandoff: invalid owner key %q", ownerKey)
	}
	dir, err := Dir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, ownerKey+".json"), nil
}

// Write validates ownerKey and ep, ensures the private 0700 directory, and
// atomically writes the JSON payload with mode 0600.
func Write(ownerKey string, ep LiveEndpoint) error {
	if _, _, _, ok := ParseOwnerKey(ownerKey); !ok {
		return fmt.Errorf("agyhandoff: invalid owner key %q", ownerKey)
	}
	if err := Validate(ep); err != nil {
		return err
	}
	dir, err := ensureStoreDir()
	if err != nil {
		return err
	}
	path := filepath.Join(dir, ownerKey+".json")
	data, err := json.Marshal(ep)
	if err != nil {
		return fmt.Errorf("agyhandoff: marshal: %w", err)
	}
	tmp, err := os.CreateTemp(dir, ownerKey+".*.tmp")
	if err != nil {
		return fmt.Errorf("agyhandoff: temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("agyhandoff: chmod: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("agyhandoff: write: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("agyhandoff: close: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return fmt.Errorf("agyhandoff: rename: %w", err)
	}
	return nil
}

// Read validates ownerKey, checks directory and file ownership/permissions
// (rejecting symlinks and non-private permissions), parses the payload, and
// validates every field before returning. Any failure collapses to (zero, false).
func Read(ownerKey string) (LiveEndpoint, bool) {
	if _, _, _, ok := ParseOwnerKey(ownerKey); !ok {
		return LiveEndpoint{}, false
	}
	dir, err := Dir()
	if err != nil {
		return LiveEndpoint{}, false
	}
	uid := uint32(os.Getuid())
	if err := validatePrivateDir(dir, uid); err != nil {
		return LiveEndpoint{}, false
	}
	path := filepath.Join(dir, ownerKey+".json")
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() {
		return LiveEndpoint{}, false
	}
	if runtime.GOOS != "windows" {
		ownerUID, ok := fileOwnerUID(st)
		if !ok || ownerUID != uid {
			return LiveEndpoint{}, false
		}
		if st.Mode().Perm()&0077 != 0 {
			return LiveEndpoint{}, false
		}
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return LiveEndpoint{}, false
	}
	var ep LiveEndpoint
	if err := json.Unmarshal(data, &ep); err != nil {
		return LiveEndpoint{}, false
	}
	if err := Validate(ep); err != nil {
		return LiveEndpoint{}, false
	}
	return ep, true
}

// PruneDead removes agy_*.json entries in the runtime handoff dir whose boot ID
// differs from the current boot, whose PID is dead or zombie, or whose
// /proc/<pid>/stat starttime no longer matches. Returns the number deleted.
func PruneDead() int {
	if runtime.GOOS != "linux" {
		return 0
	}
	dir, err := Dir()
	if err != nil {
		return 0
	}
	uid := uint32(os.Getuid())
	if err := validatePrivateDir(dir, uid); err != nil {
		return 0
	}
	boot8, ok := hostid.BootID8()
	if !ok {
		return 0
	}
	return pruneDeadInDir(dir, boot8, func(pid int) (int64, bool) {
		if osutil.IsZombie(pid) {
			return 0, false
		}
		return hostid.ProcStartTime(pid)
	})
}

func pruneDeadInDir(dir, currentBoot8 string, procStart func(pid int) (int64, bool)) int {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	deleted := 0
	for _, de := range ents {
		if de.IsDir() {
			continue
		}
		name := de.Name()
		if !strings.HasPrefix(name, "agy_") || !strings.HasSuffix(name, ".json") {
			continue
		}
		key := strings.TrimSuffix(name, ".json")
		boot8, pid, startTime, ok := ParseOwnerKey(key)
		if !ok {
			continue
		}
		dead := false
		if currentBoot8 != "" && boot8 != currentBoot8 {
			dead = true
		} else if procStart != nil {
			actualStart, alive := procStart(pid)
			if !alive || actualStart != startTime {
				dead = true
			}
		}
		if dead {
			if os.Remove(filepath.Join(dir, name)) == nil {
				deleted++
			}
		}
	}
	return deleted
}
