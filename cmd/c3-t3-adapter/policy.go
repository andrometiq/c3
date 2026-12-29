package main

import (
	"context"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

var (
	policyWriteTimeout = 2 * time.Second
	policyAckTimeout   = 5 * time.Second
)

// allowAgyPolicyLocked reports whether T3 Antigravity auto-policy
// (owner-configured agy_allow_commands / agy_allow_read_roots) may apply to
// this thread right now. Requires an active owner-started turn (isOwners),
// live stream, Auto mode, non-guest chats, no bound active run, and no pending
// non-owner work. Caller holds the store's lock.
func (m *member) allowAgyPolicyLocked() bool {
	if !m.isCurrent || m.nonOwnerSending > 0 || m.view.thread.RuntimeMode != "auto" ||
		m.view.thread.ArchivedAt != "" || m.view.thread.DeletedAt != "" ||
		len(m.Chats) == 0 ||
		!slices.ContainsFunc(m.Chats, func(chat *chatState) bool { return !chat.isLeaving }) ||
		slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests) ||
		m.hasNonOwnerWork() {
		return false
	}
	for id, run := range m.runs {
		if isAtWork(run) {
			if _, isBound := m.boundTo(id); isBound {
				return false
			}
		}
	}
	working := m.latest(isAtWork)
	if working == "" {
		return false
	}
	return m.isOwners(working)
}

// syncPolicy sends OpT3Policy asynchronously with a short write timeout
// whenever allowAgyPolicyLocked changes (or retries after a failed write).
// Safe to call from any goroutine including listen.
func (m *member) syncPolicy() {
	if !m.canT3Policy || m.conn == nil {
		return
	}
	m.policyMu.Lock()
	defer m.policyMu.Unlock()
	var allow bool
	m.locked(func() { allow = m.allowAgyPolicyLocked() })
	if m.policyTold != nil && *m.policyTold == allow {
		return
	}
	m.policySeq++
	seq := m.policySeq
	ctx, cancel := context.WithTimeout(m.ctx, policyWriteTimeout)
	defer cancel()
	if m.conn.WriteJSONContext(ctx, ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: seq, AllowAgyPolicy: allow}) == nil {
		v := allow
		m.policyTold = &v
	}
}

// syncPolicyFalseAndWait ensures the broker has stored t3AgyPolicy=false and
// acknowledged it via OpT3PolicyAck before dispatching a non-owner (guest or
// board-page) message to T3. Must NOT be called from the listen goroutine.
// Fails closed with t3.ErrDown if the broker does not acknowledge in time.
func (m *member) syncPolicyFalseAndWait(ctx context.Context) error {
	if !m.canT3Policy || m.conn == nil {
		return nil
	}
	m.policyMu.Lock()
	if m.policyTold != nil && !*m.policyTold && m.policyAckedSeq >= m.policySeq && !m.policyAckedVal {
		m.policyMu.Unlock()
		return nil
	}
	m.policySeq++
	seq := m.policySeq
	wait := make(chan struct{})
	if m.policyWaiters == nil {
		m.policyWaiters = map[uint64]chan struct{}{}
	}
	m.policyWaiters[seq] = wait
	writeCtx, cancel := context.WithTimeout(ctx, policyWriteTimeout)
	err := m.conn.WriteJSONContext(writeCtx, ipc.T3PolicyMsg{Op: ipc.OpT3Policy, Seq: seq, AllowAgyPolicy: false})
	cancel()
	if err != nil {
		delete(m.policyWaiters, seq)
		m.policyMu.Unlock()
		return t3.ErrDown
	}
	v := false
	m.policyTold = &v
	m.policyMu.Unlock()

	timer := time.NewTimer(policyAckTimeout)
	defer timer.Stop()
	select {
	case <-wait:
		m.policyMu.Lock()
		acked := m.policyAckedSeq >= seq && !m.policyAckedVal
		m.policyMu.Unlock()
		if !acked {
			return t3.ErrDown
		}
		return nil
	case <-ctx.Done():
	case <-m.ctx.Done():
	case <-timer.C:
	}
	m.policyMu.Lock()
	delete(m.policyWaiters, seq)
	m.policyMu.Unlock()
	return t3.ErrDown
}

func (m *member) notePolicyAck(seq uint64, allow bool) {
	m.policyMu.Lock()
	defer m.policyMu.Unlock()
	if seq > m.policyAckedSeq {
		m.policyAckedSeq = seq
		m.policyAckedVal = allow
	}
	for wSeq, ch := range m.policyWaiters {
		if wSeq <= seq {
			close(ch)
			delete(m.policyWaiters, wSeq)
		}
	}
}

func (m *member) failPolicyWaiters() {
	m.policyMu.Lock()
	defer m.policyMu.Unlock()
	for wSeq, ch := range m.policyWaiters {
		close(ch)
		delete(m.policyWaiters, wSeq)
	}
}
