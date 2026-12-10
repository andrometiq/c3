package proctree

import (
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

// IsSafeAgyConversationID reports whether id is a valid, safe Antigravity
// conversation identifier (no whitespace, control chars, path separators, or
// leading dash).
func IsSafeAgyConversationID(id string) bool {
	id = strings.TrimSpace(id)
	if id == "" || len(id) > 128 || id == "." || id == ".." || strings.HasPrefix(id, "-") {
		return false
	}
	if strings.ContainsAny(id, "/\\ \t\r\n") {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

// AgyPresenceConversationID returns the conversation id whose exclusive
// presence lock ownerPID holds, read from <root>/<ownerPID>/fd and fdinfo.
// Antigravity holds an exclusive flock on <...antigravity...>/presence/<id>.lock
// for the single foreground conversation open in that agy process, even when
// the same process runs subagents or wakes another peer conversation in the
// background. Returns "" when no exclusive lock is held, when multiple
// distinct conversations are locked (ambiguous), or when procfs is absent.
func AgyPresenceConversationID(root string, ownerPID int) string {
	if ownerPID <= 1 {
		return ""
	}
	pidStr := strconv.Itoa(ownerPID)
	fdDir := filepath.Join(root, pidStr, "fd")
	entries, err := os.ReadDir(fdDir)
	if err != nil {
		return ""
	}
	found := ""
	for _, e := range entries {
		target, err := os.Readlink(filepath.Join(fdDir, e.Name()))
		if err != nil {
			continue
		}
		id, ok := agyPresenceLockConversation(target)
		if !ok || !fdHoldsExclusiveLock(filepath.Join(root, pidStr, "fdinfo", e.Name())) {
			continue
		}
		if found != "" && found != id {
			return ""
		}
		found = id
	}
	return found
}

// AgyCallerPresenceConversationID returns the exclusive presence conversation
// id held by the calling agy ancestor on Linux, or "" when unavailable.
func AgyCallerPresenceConversationID() string {
	if runtime.GOOS != "linux" {
		return ""
	}
	pid := BestEffortCallerPID()
	if pid <= 1 {
		return ""
	}
	return AgyPresenceConversationID("/proc", pid)
}

func fdHoldsExclusiveLock(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "lock:") && strings.Contains(line, " WRITE ") {
			return true
		}
	}
	return false
}

func agyPresenceLockConversation(path string) (string, bool) {
	name := filepath.Base(path)
	dir := filepath.Dir(path)
	if filepath.Base(dir) != "presence" {
		return "", false
	}
	if !strings.HasPrefix(filepath.Base(filepath.Dir(dir)), "antigravity") {
		return "", false
	}
	id, ok := strings.CutSuffix(name, ".lock")
	if !ok || !IsSafeAgyConversationID(id) {
		return "", false
	}
	return id, true
}

// AgyOwnerListeningPort checks via Linux procfs whether ownerPID owns a
// listening TCP socket on the port named by addr (e.g. "localhost:40001").
// It returns (true, true) when ownerPID listens on that port, (true, false)
// when ownerPID positively owns at least one listening TCP socket and none of
// them match addr's port (e.g. an inherited ANTIGRAVITY_LS_ADDRESS from
// another agy process), and (false, false) when ownership cannot be determined.
func AgyOwnerListeningPort(root string, ownerPID int, addr string) (known bool, owned bool) {
	if ownerPID <= 1 {
		return false, false
	}
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil || portStr == "" {
		return false, false
	}
	targetPort, err := strconv.Atoi(portStr)
	if err != nil || targetPort <= 0 || targetPort > 65535 {
		return false, false
	}
	pidStr := strconv.Itoa(ownerPID)
	entries, err := os.ReadDir(filepath.Join(root, pidStr, "fd"))
	if err != nil {
		return false, false
	}
	inodes := make(map[string]struct{})
	for _, e := range entries {
		target, err := os.Readlink(filepath.Join(root, pidStr, "fd", e.Name()))
		if err != nil {
			continue
		}
		if rest, ok := strings.CutPrefix(target, "socket:["); ok {
			if inode, ok := strings.CutSuffix(rest, "]"); ok && inode != "" {
				inodes[inode] = struct{}{}
			}
		}
	}
	if len(inodes) == 0 {
		return false, false
	}

	hasAnyListen := false
	for _, table := range []string{"tcp", "tcp6"} {
		path := filepath.Join(root, pidStr, "net", table)
		data, err := os.ReadFile(path)
		if err != nil {
			data, err = os.ReadFile(filepath.Join(root, "net", table))
			if err != nil {
				continue
			}
		}
		lines := strings.Split(string(data), "\n")
		for _, line := range lines[1:] {
			fields := strings.Fields(line)
			if len(fields) < 10 || fields[3] != "0A" { // 0A = TCP_LISTEN
				continue
			}
			if _, ok := inodes[fields[9]]; !ok {
				continue
			}
			colon := strings.LastIndexByte(fields[1], ':')
			if colon < 0 || colon+1 >= len(fields[1]) {
				continue
			}
			port, err := strconv.ParseUint(fields[1][colon+1:], 16, 16)
			if err != nil {
				continue
			}
			hasAnyListen = true
			if int(port) == targetPort {
				return true, true
			}
		}
	}
	if !hasAnyListen {
		return false, false
	}
	return true, false
}
