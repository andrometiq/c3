package main

import (
	"cmp"
	"fmt"
	"os"
	"strings"

	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/proctree"
)

// runPing is the `c3-broker ping` subcommand. Sends an OpPingThisSession
// to the running broker; the broker dispatches a one-shot "this is me"
// reply to whichever Telegram route the calling session currently
// holds (matched by CWD against the live stub registry).
//
// Usage:
//
//	c3-broker ping
//
// The matching slash command is /c3:ping (plugins/c3/commands/c3-ping.md).
//
// Matching is PID-primary (FIX 1, 2026-06-03; FIX 2, 2026-06-04): we pass our
// best-effort guess at the calling CLI session's PID (walked up the PPID chain
// via proctree.BestEffortCallerPID — the same helper /c3:sessions uses) so the
// broker can match the user's actual adapter stub even when `claude` was
// launched from a parent dir and this slash command runs from a project subdir
// (CWD-equality matching can never bridge that gap). The broker bridges the
// claude-pid → adapter-pid split via proctree.CLISessionPID. CWD is still sent
// as the broker's tertiary fallback for when the PPID walk fails (PID==0).
//
// An agent in T3 Code has no session of its own at the broker, so we name its
// thread, which comes before all of that (callerThread).
func runPing(_ []string) error {
	cwd, err := os.Getwd()
	if err != nil {
		return fmt.Errorf("getwd: %w", err)
	}
	pid := proctree.BestEffortCallerPID()
	resp, err := askToSend[ipc.PingThisSessionReplyMsg](ipc.PingThisSessionReq{
		Op:     ipc.OpPingThisSession,
		PID:    pid,
		CWD:    cwd,
		Thread: callerThread(pid),
	}, ipc.OpPingThisSessionReply)
	if err != nil {
		return err
	}
	if !resp.OK {
		return fmt.Errorf("%s", resp.Err)
	}
	fmt.Printf("Sent identification message to %s → %s.\n", resp.Channel, resp.Topic)
	if resp.SentText != "" {
		fmt.Printf("\n%s\n", resp.SentText)
	}
	return nil
}

// callerThread is the T3 thread whose agent runs this command, "" unless T3
// itself started that agent. The variable alone proves nothing: T3 gives it to its
// terminals too, and all that is started from one keeps it, in tmux as well. A CLI
// that a person started there has a session of its own.
//
// pid is the CLI above us. One with a terminal of its own has its own session, as
// its adapter doesn't stand down for T3 (hostid.StandsDownForT3). It is 0 for a CLI
// that proctree doesn't know. Then only what T3 started tells, as an agent can run
// us in a terminal.
func callerThread(pid int) string {
	thread := strings.TrimSpace(os.Getenv("T3CODE_THREAD_ID"))
	if thread == "" || !processes.IsStartedByT3(cmp.Or(pid, os.Getpid())) || pid != 0 && !processes.IsInsideT3(pid) {
		return ""
	}
	return thread
}

// processes are this computer's. Only Linux shows them there, and T3 support is for Linux only.
var processes = hostid.Proc("/proc")
