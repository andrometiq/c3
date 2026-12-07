package main

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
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
	if ownerPID <= 1 {
		return ""
	}
	fdDir := filepath.Join(root, strconv.Itoa(ownerPID), "fd")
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
		id, ok := presenceLockConversation(target)
		if !ok || !fdHoldsExclusiveLock(filepath.Join(root, strconv.Itoa(ownerPID), "fdinfo", e.Name())) {
			continue
		}
		if found != "" && found != id {
			return ""
		}
		found = id
	}
	return found
}

// fdHoldsExclusiveLock reports whether the /proc fdinfo file at path lists a
// write (exclusive) lock on that descriptor, as Linux prints for a held flock
// or POSIX lock ("lock:\t1: FLOCK  ADVISORY  WRITE …").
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

// presenceLockConversation reports whether path is an Antigravity presence
// lock (<…antigravity…>/presence/<id>.lock) and returns its conversation id.
func presenceLockConversation(path string) (string, bool) {
	name := filepath.Base(path)
	dir := filepath.Dir(path)
	if filepath.Base(dir) != "presence" {
		return "", false
	}
	if !strings.HasPrefix(filepath.Base(filepath.Dir(dir)), "antigravity") {
		return "", false
	}
	id, ok := strings.CutSuffix(name, ".lock")
	if !ok || !isSafeConversationID(id) {
		return "", false
	}
	return id, true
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
