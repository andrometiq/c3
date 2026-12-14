package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/proctree"
)

// Antigravity starts its MCP servers before a conversation is chosen: `agy`
// then `/resume`, or a fresh `agy` whose first prompt creates the
// conversation. Its hooks (SessionStart, PreInvocation) run only on a model
// turn, so a conversation reopened from the picker stays unknown to this
// adapter until the user types in it locally, and the session cannot
// re-claim its Telegram topic. A message sent from the phone in that window
// found no attached session (the reopen bug this file fixes).
//
// Antigravity does mark the open conversation without a turn: the agy process
// holds <app data>/presence/<conversation id>.lock (an exclusive flock) for the
// conversation it is streaming, and moves it on every /resume. The adapter is
// agy's direct child, so reading its parent's open files names the
// conversation of exactly this agy process, with no hook and no guessing.
// A subagent does not move it: on agy 1.5.25 the root conversation kept the
// only lock for a whole invoke_subagent run, even with the subagent's own view
// open in the TUI.

// presencePollInterval is how often the adapter re-reads its parent's open
// presence lock. One readdir plus a readlink per descriptor: cheap.
var presencePollInterval = time.Second

// procRoot is the procfs mount the presence lookup reads. A var so tests can
// point it at a synthetic tree.
var procRoot = "/proc"

// presenceConversationID returns the conversation id whose presence lock the
// process ownerPID holds, read from <root>/<ownerPID>/fd. A presence file the
// process only has open (agy may open another conversation's lock to see
// whether it is in use) does not count: the descriptor must carry an exclusive
// lock in its fdinfo. It returns "" when there is no such lock, when the
// process holds locks for several conversations (an unknown identity is never
// guessed), or when procfs is unavailable (non-Linux).
func presenceConversationID(root string, ownerPID int) string {
	return proctree.AgyPresenceConversationID(root, ownerPID)
}

// startupParentPID is the agy process that started this adapter. A var so
// tests can stand in another owner.
var startupParentPID = os.Getppid()

// currentParentPID reads this process's parent now; replaceable in tests.
var currentParentPID = os.Getppid

// ownerPresenceConversationID is presenceConversationID for this adapter's
// parent agy process, on Linux only. Once the adapter has been reparented (agy
// is gone) it reads nothing: the new parent's files are not this session's.
func ownerPresenceConversationID() string {
	if runtime.GOOS != "linux" || currentParentPID() != startupParentPID {
		return ""
	}
	return presenceConversationID(procRoot, startupParentPID)
}

// ownerConversationDisagrees reports whether the parent agy process currently
// holds an exclusive presence lock for a DIFFERENT conversation than cid.
// Antigravity can execute turns of a peer root conversation inside another
// agy process (for example via send_message or a cross-process agentapi call)
// while keeping its exclusive presence flock on its own foreground
// conversation. When ownerConversationDisagrees returns true, cid belongs to
// a foreign conversation and must not hijack this adapter's identity, routes,
// hooks, or push endpoint.
func ownerConversationDisagrees(cid string) (string, bool) {
	cid = strings.TrimSpace(cid)
	if cid == "" {
		return "", false
	}
	ownerCID := ownerPresenceConversationID()
	if ownerCID == "" || ownerCID == cid {
		return "", false
	}
	return ownerCID, true
}

// ownerLSAddressDisagrees reports whether addr names a loopback TCP port that
// does NOT belong to this adapter's parent agy process (for example, an
// ANTIGRAVITY_LS_ADDRESS inherited when one agy session spawned another via
// tmux without clearing ANTIGRAVITY_*). Returns false when procfs ownership
// cannot be positively determined (non-Linux, non-agy parent in tests, or
// parent has not opened a listening TCP socket yet).
func ownerLSAddressDisagrees(addr string) bool {
	addr = strings.TrimSpace(addr)
	if addr == "" || runtime.GOOS != "linux" || currentParentPID() != startupParentPID {
		return false
	}
	if !isAgyProcess(procRoot, startupParentPID) {
		return false
	}
	known, owned := proctree.AgyOwnerListeningPort(procRoot, startupParentPID, addr)
	return known && !owned
}

// isAgyProcessName reports whether a process basename is an Antigravity CLI
// executable (matching headless.go, including Windows .exe suffixes).
func isAgyProcessName(name string) bool {
	s := strings.TrimSpace(name)
	if i := strings.LastIndexAny(s, "/\\"); i >= 0 {
		s = s[i+1:]
	}
	base := strings.TrimSuffix(strings.ToLower(s), ".exe")
	switch base {
	case "agy", "antigravity", "antigravity-cli":
		return true
	}
	return false
}

// isAgyProcess reports whether <root>/<pid> belongs to an Antigravity CLI
// executable, checked via comm or argv[0] in cmdline.
func isAgyProcess(root string, pid int) bool {
	if pid <= 1 {
		return false
	}
	pidDir := filepath.Join(root, strconv.Itoa(pid))
	if comm, err := os.ReadFile(filepath.Join(pidDir, "comm")); err == nil && isAgyProcessName(string(comm)) {
		return true
	}
	if cmdline, err := os.ReadFile(filepath.Join(pidDir, "cmdline")); err == nil && len(cmdline) > 0 {
		arg0, _, _ := strings.Cut(string(cmdline), "\x00")
		if isAgyProcessName(arg0) {
			return true
		}
	}
	return false
}

// processCWD returns the working directory of an Antigravity CLI process at
// <root>/<ownerPID>/cwd. Antigravity spawns plugin MCP servers with cwd set to
// the plugin folder (~/.gemini/config/plugins/c3), whereas the parent agy
// process's own cwd is the user's actual workspace. Returns "" if ownerPID is
// not an agy process or its cwd link is unavailable / not an existing directory.
func processCWD(root string, ownerPID int) string {
	if !isAgyProcess(root, ownerPID) {
		return ""
	}
	target, err := os.Readlink(filepath.Join(root, strconv.Itoa(ownerPID), "cwd"))
	if err != nil || !filepath.IsAbs(target) {
		return ""
	}
	fi, err := os.Stat(target)
	if err != nil || !fi.IsDir() {
		return ""
	}
	return target
}

// parseLsofCWD extracts the cwd path for wantPID from `lsof -a -p <pid> -d cwd -Fn`
// output. Returns "" if no matching absolute path is present.
func parseLsofCWD(out []byte, wantPID int) string {
	if wantPID <= 1 {
		return ""
	}
	inPID := false
	inCWD := false
	wantPrefix := "p" + strconv.Itoa(wantPID)
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		switch line[0] {
		case 'p':
			inPID = line == wantPrefix
			inCWD = false
		case 'f':
			if inPID {
				inCWD = line == "fcwd"
			}
		case 'n':
			if inPID && inCWD {
				path := line[1:]
				if filepath.IsAbs(path) {
					return path
				}
			}
		}
	}
	return ""
}

// ownerProcessCWD returns the parent agy process's workspace directory when
// this adapter is still a direct child of its startup parent (Linux procfs,
// macOS lsof; unsupported platforms return "").
func ownerProcessCWD() string {
	if startupParentPID <= 1 || currentParentPID() != startupParentPID {
		return ""
	}
	return platformProcessCWD(startupParentPID)
}

// presenceWatchLoop follows the conversation open in the parent agy process
// and reports each change through updateConversationMeta: the first one runs
// the resume recovery startup had to skip, later ones are conversation
// switches. A moment with no lock (between conversations, or a fresh session
// before its first prompt) changes nothing. A new id counts only when two
// consecutive polls see it: the descriptor and its lock are separate reads,
// and agy briefly locking another conversation's file to probe it is itself a
// held lock for that moment.
func (a *adapter) presenceWatchLoop(ctx context.Context) {
	if runtime.GOOS != "linux" {
		return
	}
	if headless, _ := headlessAgyRun(); headless {
		return
	}
	t := time.NewTicker(presencePollInterval)
	defer t.Stop()
	seen := "" // a new id from the previous poll, not yet acted on
	for {
		cid := ownerPresenceConversationID()
		a.pushMu.Lock()
		known := a.convID
		a.pushMu.Unlock()
		switch {
		case cid == "" || cid == known:
			seen = ""
		case cid == seen:
			seen = ""
			a.updateConversationMeta(cid, "")
		default:
			seen = cid
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
