package main

import (
	"context"
	"errors"
	"fmt"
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

func (s served) Turn() (isChat, isByOperator bool) {
	s.m.locked(func() {
		run := s.m.currentRun()
		isChat, isByOperator = s.m.turnOf(run) != deskTurn, s.m.isPersonal(run)
	})
	return isChat, isByOperator
}

func (s served) HasToolCall(ctx context.Context, id, tool string) bool {
	names := []string{"mcp__" + t3.ToolServer + "__" + tool, t3.ToolServer + "." + tool} // Claude's and Codex's way
	return s.m.waitFor(ctx, callProofLimit, func() bool {
		for _, item := range s.m.items {
			if id != "" && item.NativeItemRef.NativeID == id && item.Type == "dynamic_tool" && item.Status == "running" && slices.Contains(names, item.ToolName) {
				return true
			}
		}
		return false
	})
}

func (s served) Replied() error {
	s.m.hasTools.Store(true)
	return s.m.change(func() { s.m.conversation.Replied, s.m.isChanged = s.m.currentRun(), true })
}

func (s served) Attached(ctx context.Context, _ ipc.AttachedMsg) string {
	thread := s.m.known()
	err := s.m.askBeforeActing(ctx, thread, handover{ID: fmt.Sprint("attach:", time.Now().UnixNano())})
	switch {
	case thread.RuntimeMode != "full-access":
		return ""
	case err != nil:
		return "This thread has full access. C3 sets it to Auto before the first message from the chat."
	}
	return nowAutoText
}

func (s served) Detached() { s.m.giveUp() }
