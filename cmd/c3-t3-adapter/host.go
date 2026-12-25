package main

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const threadKnownWithin = 10 * time.Second // to the broker and to T3

// T3Process, Capabilities and Thread make the runner the host of the agents' tools.
func (r *runner) T3Process(ctx context.Context, pids []int) (int, error) {
	return r.server.ProcessAmong(ctx, pids)
}

func (r *runner) Capabilities() *c3types.Capabilities {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.members {
		if caps := m.caps.Load(); caps != nil {
			return caps
		}
	}
	return nil
}

func (r *runner) Thread(ctx context.Context, id string) (agentThread, error) {
	m, err := r.connect(id)
	if err != nil {
		return nil, err
	}
	isKnown := m.waitFor(ctx, threadKnownWithin, func() bool { return m.isKnown && m.isClaimed })
	if !isKnown {
		return nil, errors.New("T3 or C3's broker doesn't answer")
	}
	return served{m}, nil
}

// waitFor waits until something holds, which it looks at under the store's lock.
func (m *member) waitFor(ctx context.Context, limit time.Duration, holds func() bool) bool {
	for end := time.Now().Add(limit); ; time.Sleep(20 * time.Millisecond) {
		var isSo bool
		if m.locked(func() { isSo = holds() }); isSo {
			return true
		}
		if ctx.Err() != nil || m.ctx.Err() != nil || time.Now().After(end) {
			return false
		}
	}
}

// served is a member as the tools see it.
type served struct{ m *member }

func (s served) Session() *adaptercore.Session { return s.m.session }
func (s served) Conn() *ipc.Conn               { return s.m.conn }
func (s served) BrokerProtocol() int           { return s.m.protocol }

func (s served) Folder() (folder string) {
	s.m.locked(func() { folder = s.m.Folder })
	return folder
}

func (s served) Route() (route string) {
	s.m.locked(func() { route = s.m.chat().Route })
	return route
}

func (s served) Turn() (isChat, isByOperator bool) {
	s.m.locked(func() {
		chat, run := s.m.chat(), s.m.currentRun()
		isChat, isByOperator = s.m.turnOf(chat, run) != deskTurn && !s.m.isPrivate(chat, run), s.m.isPersonal(run)
	})
	return isChat, isByOperator
}

func (s served) IsShared() (isShared bool) {
	s.m.locked(func() { isShared = s.m.isShared(s.m.chat(), s.m.currentRun()) })
	return isShared
}

func (s served) IsRunning(ctx context.Context) bool {
	return s.m.waitFor(ctx, callProofLimit, func() bool {
		run := s.m.currentRun()
		return s.m.isCurrent && s.m.stopped != run && s.m.runs[run].Status == "running" && s.m.isAgentIn(run)
	})
}

// isAgentIn says whether a run shows something that only its agent makes. T3 calls a run "running" before it
// has started the agent, and writes some items itself.
func (c *conversation) isAgentIn(run string) bool {
	for _, item := range c.items {
		if item.RunID == run && slices.Contains([]string{"assistant_message", "reasoning", "proposed_plan", "todo_list", "user_input_request",
			"file_change", "command_execution", "file_search", "web_search", "subagent", "dynamic_tool"}, item.Type) {
			return true
		}
	}
	return false
}

func (s served) IsAgentGivenID() (isGiven bool) {
	s.m.locked(func() {
		driver := s.m.agents[s.m.runs[s.m.currentRun()].ProviderThreadID].Driver
		isGiven = slices.Contains([]string{"claudeAgent", "acpRegistry", "antigravity", "fx", "kiro", "pi", "muse"}, driver)
	})
	return isGiven
}

// toolNames are the ways in which T3 shows a tool of C3's: Claude's and Codex's.
func toolNames(tool string) []string {
	return []string{"mcp__" + t3.ToolServer + "__" + tool, t3.ToolServer + "." + tool}
}

func (s served) HasToolCall(ctx context.Context, id, tool string) bool {
	names := toolNames(tool)
	return s.m.waitFor(ctx, callProofLimit, func() bool {
		run := s.m.currentRun()
		if !s.m.isCurrent || !isAtWork(s.m.runs[run]) { // a call left over from a run that ended
			return false
		}
		for _, item := range s.m.items {
			if id != "" && item.RunID == run && item.NativeItemRef.NativeID == id && item.Type == "dynamic_tool" && item.Status == "running" && slices.Contains(names, item.ToolName) {
				return true
			}
		}
		return false
	})
}

func (s served) Replying() func() error {
	s.m.hasTools.Store(true)
	var chat *chatState
	var answered string
	s.m.locked(func() { chat = s.m.chat(); answered = chat.Pending })
	return func() error {
		return s.m.change(func() {
			if chat.Replied, s.m.isChanged = s.m.currentRun(), true; chat.Pending == answered {
				chat.Pending = ""
			}
		})
	}
}

func (s served) Attached(ctx context.Context, _ ipc.AttachedMsg) string {
	mode, said, err := s.m.settleAccess(ctx, nil, false)
	if errors.Is(err, errFull) {
		s.m.locked(func() { said = s.m.whyFull() })
		return said + " C3 lowers it before the first message from the chat goes in."
	}
	if mode == fullMode {
		return "This thread has full access and keeps it here."
	}
	return said
}

func (s served) Detached() { s.m.giveUp() }
