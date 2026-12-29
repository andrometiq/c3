package main

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const threadKnownWithin = 10 * time.Second // to the broker and to T3

// T3Process, Capabilities and Thread make the runner the host of the agents' tools.
func (r *runner) T3Process(ctx context.Context, pids []int) (int, error) {
	return r.server.ProcessAmong(ctx, pids)
}

func (r *runner) Capabilities() (caps *c3types.Capabilities) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.members {
		if m.locked(func() { caps = m.caps["telegram"] }); caps != nil {
			return caps
		}
	}
	return nil
}

func (r *runner) knownMember(ctx context.Context, id string) (*member, error) {
	m, err := r.connect(id)
	if err != nil {
		return nil, err
	}
	isKnown := m.waitFor(ctx, threadKnownWithin, func() bool { return m.isKnown && m.isClaimed })
	if !isKnown {
		return nil, errors.New("T3 or C3's broker doesn't answer")
	}
	return m, nil
}

func (r *runner) Thread(ctx context.Context, id string) (agentThread, error) {
	m, err := r.knownMember(ctx, id)
	if err != nil {
		return nil, err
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

func (s served) Talk() (now talk) {
	s.m.locked(func() {
		run := s.m.currentRun()
		only, isBound := s.m.boundTo(run)
		now = talk{Output: s.m.Output, IsBound: isBound, IsByOperator: s.m.isPersonal(run), IsTyped: !s.m.isAskedFor(run) || s.m.holds(run, isTyped, map[string]bool{})}
		if only != nil {
			now.Only = only.Route
		}
		last := s.m.lastAsker(run)
		for _, chat := range s.m.Chats {
			isAsking := s.m.turnOf(chat, run) != deskTurn && !s.m.isPrivate(chat, run)
			now.Chats = append(now.Chats, talker{chatState: &chatState{Route: chat.Route, Name: chat.Name, Notice: chat.Notice, HasGuests: chat.HasGuests, isLeaving: chat.isLeaving}, // the rest needs the lock
				IsAsking: isAsking, IsOpen: isAsking && !s.m.isReplied(chat, run), IsLast: chat == last, IsShared: s.m.isShared(chat, run)})
		}
	})
	return now
}

// lastAsker is the chat whose message came last into a run, or the first that the run is a turn of. One with guests that
// aren't to read what the agent says isn't it.
func (c *conversation) lastAsker(run string) (last *chatState) {
	var came int64
	for _, item := range c.items {
		if chat := c.chatOfID(item.MessageID); item.RunID == run && item.Type == "user_message" && item.Ordinal > came && chat != nil && !c.isPrivate(chat, run) {
			last, came = chat, item.Ordinal
		}
	}
	for _, chat := range c.Chats {
		if last == nil && c.turnOf(chat, run) != deskTurn && !c.isPrivate(chat, run) {
			last = chat
		}
	}
	return last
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

func (s served) DiscardHookReply() {
	s.m.locked(func() {
		run := s.m.currentRun()
		if n := s.m.hookReplyCount[run]; n > 1 {
			s.m.hookReplyCount[run] = n - 1
		} else {
			delete(s.m.hookReplyCount, run)
		}
	})
}

func (s served) Replying(route string, hasText bool) func() error {
	s.m.hasTools.Store(true)
	s.m.tellWork()
	answered := map[*chatState]string{} // by a reply that goes there, also for another chat; the last message of each
	var run string
	var last int64
	s.m.locked(func() {
		run = s.m.currentRun()
		last = s.m.lastItem(run)
		for _, chat := range s.m.Chats {
			if chat.Route == route || s.m.target(chat, run).Route == route && s.m.turnOf(chat, run) != deskTurn {
				if answered[chat] = chat.Pending; s.m.isUnread(chat.Pending) {
					answered[chat] = "" // the agent answers what it had before
				}
			}
		}
	})
	return func() error {
		return s.m.change(func() {
			hookApproved := false
			if n := s.m.hookReplyCount[run]; n > 0 {
				hookApproved = true
				if n > 1 {
					s.m.hookReplyCount[run] = n - 1
				} else {
					delete(s.m.hookReplyCount, run)
				}
			}
			directAt := max(last, s.m.lastItem(run))
			for chat, pending := range answered {
				if !s.m.has(chat) {
					continue
				}
				chat.SpokeRun, s.m.isChanged = run, true
				if hasText {
					if hookApproved {
						chat.DirectReplied, chat.DirectRepliedAt = run, directAt
					}
					if chat.Replied, chat.RepliedAt = run, last; chat.Pending == pending {
						chat.Pending = ""
					}
				}
			}
		})
	}
}

func (s served) SetOutput(route string) error {
	isThere := false
	err := s.m.change(func() {
		if isThere = route == "" || s.m.chatAt(route) != nil; isThere {
			s.m.Output, s.m.isChanged = route, true
		}
	})
	if !isThere {
		return errElsewhere
	}
	return err
}

func (m *member) attached(ctx context.Context) (mode, said string) {
	mode, said, err := m.settleAccess(ctx, nil, false)
	switch {
	case errors.Is(err, errFull):
		m.locked(func() { said = m.whyFull() })
		said += " C3 lowers it before the first message from the chat goes in."
	case mode == fullMode:
		said = "This thread has full access and keeps it here."
	}
	if mode == "" {
		m.locked(func() {
			if m.Access == nil || !m.Access.IsInDoubt {
				mode = m.view.thread.RuntimeMode
			}
		})
	}
	return mode, said
}

func (s served) Attached(ctx context.Context, _ ipc.AttachedMsg) string {
	_, said := s.m.attached(ctx)
	return said
}

// process is one process, which a later one with its number isn't.
type process struct {
	pid int
	key string
}

func (s served) NoteTools(hash string, pid int) {
	var old process
	if hash != toolsHash() {
		old.pid = pid
		old.key, _ = hostid.ProcessKey(pid)
	}
	s.m.locked(func() { s.m.oldTools = old })
}

// hasOldTools says whether the agent that called last still lives and has the tools of an older C3. After a start of C3's
// own nobody knows, until the next call.
func (m *member) hasOldTools() bool {
	var old process
	m.locked(func() { old = m.oldTools })
	key, isAlive := hostid.ProcessKey(old.pid)
	return isAlive && key == old.key
}
