package main

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/t3"
)

const modelPickAgents = `{"instanceId":"claude","driver":"claudeAgent","displayName":"Claude","enabled":true,"status":"ready","models":[{"slug":"small","name":"Small","capabilities":{"optionDescriptors":[{"id":"effort","label":"Effort","type":"select","options":[{"id":"high","label":"High"}]}]}},{"slug":"large","name":"Large"}]},
	{"instanceId":"agy","driver":"antigravity","displayName":"Antigravity","enabled":true,"status":"ready","models":[{"slug":"g4","name":"Neon"}]},
	{"instanceId":"codex","driver":"codex","displayName":"Codex","enabled":true,"status":"ready","models":[{"slug":"sol","name":"Sol"}]}`

func modelPickChat(t *testing.T) (*fakeT3, *fakeBroker, *adapter) {
	t.Helper()
	server, chat, adapter := connectedChat(t)
	server.set(func() {
		server.hasQueue = true
		server.providers = modelPickAgents
	})
	return server, chat, adapter
}

func pickAgent(chat *fakeBroker, id int64, agent, model string) {
	chat.set(func() { chat.taps = []string{otherAgent, agent, model} })
	chat.push(message(id, "/model"))
}

func TestModelPickDuringTurnAndSwitchAtEnd(t *testing.T) {
	server, chat, adapter := modelPickChat(t)
	server.tell(`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small","options":[{"id":"effort","value":"high"}]}}`)
	waitForThread(t, adapter, "options", func(thread t3.Thread) bool { return len(thread.ModelSelection.Options) == 1 })

	// Start a turn, and queue a second message in T3 (not steered, e.g. a guest or queued turn).
	chat.push(message(1, "first"))
	waitForTexts(t, server, 1)
	server.tell(runIs("run:2", 2, "queued", "typed:2"), `message.updated {"id":"typed:2","runId":"run:2","createdBy":"user","text":"queued"}`)
	settle()

	pickAgent(chat, 2, "Antigravity", "Neon")
	eventually(t, "deferred line", func() bool {
		return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
	})
	if slices.Contains(server.kinds(), "thread.model-selection.set") {
		t.Fatalf("switched while turn was active: %v", server.kinds())
	}

	// A message written during the turn still goes to the old agent.
	chat.push(message(3, "during turn"))
	waitForTexts(t, server, 2)
	if slices.Contains(server.kinds(), "thread.model-selection.set") {
		t.Fatalf("switched during turn: %v", server.kinds())
	}

	// End run:1 while run:2 is still queued: must NOT switch ahead of T3's queue.
	server.set(func() { server.endTurn("completed", false) })
	settle()
	if slices.Contains(server.kinds(), "thread.model-selection.set") {
		t.Fatalf("switched while a run waited in T3's queue: %v", server.kinds())
	}

	// Once run:2 also ends, the switch runs with options settled at the switch.
	server.tell(runIs("run:2", 2, "completed", "typed:2"))
	eventually(t, "switched after queue cleared", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity). Back to the default: Effort (was High).")
	})
	if got := adapter.members[threadID].known().ModelSelection; got.InstanceID != "agy" || got.Model != "g4" {
		t.Fatalf("thread model = %+v, want agy/g4", got)
	}

	// Next message after the switch goes to the new agent with the chat rules.
	chat.push(message(4, "after switch"))
	texts := waitForTexts(t, server, 3)
	if !strings.Contains(texts[2], "CHANNEL CAPABILITIES") || !strings.Contains(texts[2], askedForTools) {
		t.Errorf("new agent didn't get rules/antigravity sheet: %q", texts[2])
	}
}

func TestModelPickMessageAtSameMomentAsTurnEnd(t *testing.T) {
	t.Run("switches before handing over the message", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		m := adapter.members[threadID]
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})

		// Hold handing while BOTH the turn ends and a new message is pushed, so deliverNext sees both at once.
		m.handing.Lock()
		server.set(func() { server.endTurn("completed", false) })
		eventually(t, "run ended in view", func() (done bool) { m.locked(func() { done = m.canSwitch() }); return done })
		chat.push(message(3, "right at the end"))
		eventually(t, "message pushed", func() (pushed bool) { m.locked(func() { pushed = len(m.pushed) > 0 }); return pushed })
		m.handing.Unlock()

		texts := waitForTexts(t, server, 2)
		kinds := server.kinds()
		setAt := slices.Index(kinds, "thread.model-selection.set")
		lastDispatch := len(kinds) - 1
		for lastDispatch >= 0 && kinds[lastDispatch] != "message.dispatch" {
			lastDispatch--
		}
		if setAt < 0 || setAt > lastDispatch {
			t.Fatalf("expected switch before dispatch, got %v", kinds)
		}
		if !strings.Contains(texts[1], askedForTools) {
			t.Errorf("message went to old agent instead of Antigravity: %q", texts[1])
		}
		waitForEmptyQueue(t, chat)
		if count := len(server.texts()); count != 2 {
			t.Errorf("expected 2 dispatched messages, got %d", count)
		}
	})

	t.Run("if switch still refused, message goes to present agent and reason told once", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		m := adapter.members[threadID]
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})

		server.refuses(func(command map[string]any) error {
			if command["type"] == "thread.model-selection.set" {
				return &t3.CallError{Reason: "Cannot switch while background commands are running."}
			}
			return nil
		})
		m.handing.Lock()
		server.set(func() { server.endTurn("completed", false) })
		eventually(t, "run ended in view", func() (done bool) { m.locked(func() { done = m.canSwitch() }); return done })
		chat.push(message(3, "still goes in"))
		eventually(t, "message pushed", func() (pushed bool) { m.locked(func() { pushed = len(m.pushed) > 0 }); return pushed })
		m.handing.Unlock()

		waitForTexts(t, server, 2)
		waitForEmptyQueue(t, chat)
		const bgLine = "Neon (Antigravity) takes over once the background work ends. /stop ends it."
		eventually(t, "background reason told", func() bool { return slices.Contains(chat.received(), bgLine) })
		settle()
		if n := countLines(chat.received(), bgLine); n != 1 {
			t.Errorf("background reason told %d times, want 1: %q", n, chat.received())
		}
	})
}

func TestModelPickBackgroundWorkRefusalThenSucceeds(t *testing.T) {
	server, chat, _ := modelPickChat(t)
	var blocking atomic.Bool
	blocking.Store(true)
	var tries atomic.Int32
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.model-selection.set" {
			tries.Add(1)
			if blocking.Load() {
				return &t3.CallError{Reason: "Thread has active background commands or subagents."}
			}
		}
		return nil
	})

	pickAgent(chat, 1, "Antigravity", "Neon")
	const bgLine = "Neon (Antigravity) takes over once the background work ends. /stop ends it."
	eventually(t, "background wait line", func() bool { return slices.Contains(chat.received(), bgLine) })
	// Wait for at least one retry while still refused; must never repeat the notice.
	eventually(t, "retried at least once", func() bool { return tries.Load() >= 2 })
	if n := countLines(chat.received(), bgLine); n != 1 {
		t.Fatalf("background wait line repeated %d times: %q", n, chat.received())
	}

	// Background work ends; switch succeeds automatically.
	blocking.Store(false)
	eventually(t, "switched after background work", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
	})
	if n := countLines(chat.received(), bgLine); n != 1 {
		t.Errorf("background wait line repeated %d times: %q", n, chat.received())
	}
}

func TestModelPickOutlivesAdapterRestart(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	server.set(func() {
		server.hasQueue = true
		server.providers = modelPickAgents
	})
	first := startAdapter(t, server, folder)
	chat.push(message(1, "first"))
	waitForTexts(t, server, 1)
	waitForEmptyQueue(t, chat)

	pickAgent(chat, 2, "Antigravity", "Neon")
	eventually(t, "deferred", func() bool {
		return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
	})
	waitForEmptyQueue(t, chat)
	first.stop()

	// The turn completes while the adapter is down.
	server.set(func() { server.endTurn("completed", false) })
	second := startAdapter(t, server, folder)
	eventually(t, "switched after restart", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
	})
	if got := second.members[threadID].known().ModelSelection; got.InstanceID != "agy" || got.Model != "g4" {
		t.Errorf("after restart, thread has %+v", got)
	}
}

func TestModelPickReplacedOrDropped(t *testing.T) {
	t.Run("second pick replaces first", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "first pick", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		pickAgent(chat, 3, "Codex", "Sol")
		eventually(t, "second pick", func() bool {
			return slices.Contains(chat.received(), "Sol (Codex) takes over when this turn ends.")
		})

		server.set(func() { server.endTurn("completed", false) })
		eventually(t, "switched to second pick", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Sol (Codex).")
		})
		if got := adapter.members[threadID].known().ModelSelection; got.InstanceID != "codex" || got.Model != "sol" {
			t.Errorf("got %+v, want codex/sol", got)
		}
		if slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).") {
			t.Errorf("first pick was also applied: %q", chat.received())
		}
	})

	t.Run("model of present agent drops pick", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		chat.push(message(3, "/model Large"))
		eventually(t, "present agent model drops pending", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Large. The switch to Neon (Antigravity) is off.")
		})

		server.set(func() { server.endTurn("completed", false) })
		settle()
		if got := adapter.members[threadID].known().ModelSelection; got.InstanceID != "claude" || got.Model != "large" {
			t.Errorf("got %+v, want claude/large", got)
		}
	})

	t.Run("changed agent in T3 meanwhile", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		server.tell(`thread.provider-switched {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"codex","model":"sol"}}`)
		eventually(t, "dropped on T3 agent change", func() bool {
			return slices.Contains(chat.received(), "This thread changed its agent in T3 meanwhile, so the switch to Neon (Antigravity) is off.")
		})
		server.set(func() { server.endTurn("completed", false) })
		settle()
		if slices.Contains(server.kinds(), "thread.model-selection.set") {
			t.Errorf("sent switch after T3 changed agent: %v", server.kinds())
		}
		if got := adapter.members[threadID].known().ModelSelection.InstanceID; got != "codex" {
			t.Errorf("agent = %q, want codex", got)
		}
	})

	t.Run("changed model in T3 meanwhile", func(t *testing.T) {
		server, chat, _ := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		server.tell(`thread.model-selection-updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"large"}}`)
		eventually(t, "dropped on T3 model change", func() bool {
			return slices.Contains(chat.received(), "This thread changed its model in T3 meanwhile, so the switch to Neon (Antigravity) is off.")
		})
		server.set(func() { server.endTurn("completed", false) })
		settle()
		if slices.Contains(server.kinds(), "thread.model-selection.set") {
			t.Errorf("sent switch after T3 changed model: %v", server.kinds())
		}
	})

	t.Run("archived meanwhile", func(t *testing.T) {
		server, chat, _ := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		server.tell(`thread.archived {"id":"thread:1","runtimeMode":"auto","archivedAt":"2026-01-01T00:00:00Z","modelSelection":{"instanceId":"claude","model":"small"}}`)
		eventually(t, "dropped on archive", func() bool {
			return slices.Contains(chat.received(), "The switch to Neon (Antigravity) was dropped because the thread was archived.")
		})
		server.set(func() { server.endTurn("completed", false) })
		settle()
		if slices.Contains(server.kinds(), "thread.model-selection.set") {
			t.Errorf("sent switch after archive: %v", server.kinds())
		}
	})

	t.Run("chat let go drops pick silently", func(t *testing.T) {
		server, chat, adapter := modelPickChat(t)
		m := adapter.members[threadID]
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		before := len(chat.received())
		m.setRoute(nil, nil)
		m.locked(func() {
			if m.PendingModel != nil {
				t.Errorf("PendingModel not dropped on let go: %+v", m.PendingModel)
			}
		})
		server.set(func() { server.endTurn("completed", false) })
		settle()
		if slices.Contains(server.kinds(), "thread.model-selection.set") || len(chat.received()) != before {
			t.Errorf("after let go: kinds=%v, lines=%q", server.kinds(), chat.received())
		}
	})

	t.Run("picked agent no longer ready", func(t *testing.T) {
		server, chat, _ := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)

		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		server.set(func() {
			server.providers = strings.Replace(modelPickAgents, `"instanceId":"agy","driver":"antigravity","displayName":"Antigravity","enabled":true,"status":"ready"`, `"instanceId":"agy","driver":"antigravity","displayName":"Antigravity","enabled":true,"status":"ready","availability":"unavailable"`, 1)
			server.endTurn("completed", false)
		})
		eventually(t, "not ready line", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) isn't ready in T3 any more, so this thread keeps its agent.")
		})
		if slices.Contains(server.kinds(), "thread.model-selection.set") {
			t.Errorf("sent switch for unavailable agent: %v", server.kinds())
		}
	})
}

func TestModelPickFullAccessLoweredAtSwitch(t *testing.T) {
	t.Run("full access yes ended at switch, not at tap", func(t *testing.T) {
		a := withMode(t, "codex", fullMode)
		a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "antigravity") })
		a.kept()
		a.says("during")

		a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
		a.chat.push(message(100, "/model"))
		eventually(t, "deferred", func() bool {
			return slices.Contains(a.chat.received(), "Big (Other) takes over when this turn ends.")
		})
		// During the turn, the owner's yes to full access is still intact.
		if a.stage() != accessKept {
			t.Fatalf("yes ended at tap: %q", a.stage())
		}

		// When the turn ends, the switch runs and ends the yes so the next message lowers full access.
		a.endTurn()
		eventually(t, "switched", func() bool {
			return slices.Contains(a.chat.received(), "This thread now uses Big (Other).")
		})
		if a.stage() != "" {
			t.Errorf("yes survived switch: %q", a.stage())
		}
		a.says("to other")
		a.began("to other", "auto")
	})

	t.Run("registry agent lowered from Auto at switch, not at tap", func(t *testing.T) {
		a := withMode(t, "codex", "auto")
		a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "acpRegistry") })
		a.says("during")

		a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
		a.chat.push(message(100, "/model"))
		eventually(t, "deferred", func() bool {
			return slices.Contains(a.chat.received(), "Big (Other) takes over when this turn ends.")
		})
		a.took("during") // not lowered at tap

		a.endTurn()
		eventually(t, "lowered and switched", func() bool {
			got := a.chat.received()
			return slices.Contains(got, "This thread now uses Big (Other).") && slices.Contains(got, nowSupervisedText+asksOwner)
		})
		a.took("during", "approval-required", "thread.model-selection.set")
	})
}

func TestModelPickOwnSwitchNotMistakenForT3Change(t *testing.T) {
	const agyUpdated = `thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"agy","model":"g4"}}`

	startPending := func(t *testing.T) (*fakeT3, *fakeBroker, *adapter) {
		t.Helper()
		server, chat, adapter := modelPickChat(t)
		chat.push(message(1, "first"))
		waitForTexts(t, server, 1)
		pickAgent(chat, 2, "Antigravity", "Neon")
		eventually(t, "deferred", func() bool {
			return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
		})
		return server, chat, adapter
	}

	t.Run("event arrives before switch reply", func(t *testing.T) {
		server, chat, adapter := startPending(t)
		m := adapter.members[threadID]
		var once atomic.Bool
		server.set(func() {
			server.onDispatch = func(command map[string]any) {
				if command["type"] == "thread.model-selection.set" && !once.Swap(true) {
					server.tell(agyUpdated)
					for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
						var seen bool
						if m.locked(func() { seen = m.view.thread.ModelSelection.InstanceID == "agy" }); seen {
							break
						}
					}
				}
			}
			server.endTurn("completed", false)
		})
		eventually(t, "switched", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
		})
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, "is off") {
				t.Errorf("false drop line: %q", line)
			}
		}
		m.locked(func() {
			if m.PendingModel != nil {
				t.Errorf("PendingModel not cleared: %+v", m.PendingModel)
			}
		})
	})

	t.Run("reply lost after T3 applied switch", func(t *testing.T) {
		server, chat, adapter := startPending(t)
		m := adapter.members[threadID]
		var once atomic.Bool
		server.set(func() {
			server.after = func(command map[string]any) error {
				if command["type"] == "thread.model-selection.set" && !once.Swap(true) {
					server.add(agyUpdated)
					return t3.ErrDown
				}
				return nil
			}
			server.endTurn("completed", false)
		})
		eventually(t, "switched after lost reply", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
		})
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, "is off") {
				t.Errorf("false drop line: %q", line)
			}
		}
		if got := m.known().ModelSelection; got.InstanceID != "agy" || got.Model != "g4" {
			t.Errorf("thread model = %+v, want agy/g4", got)
		}
		m.locked(func() {
			if m.PendingModel != nil {
				t.Errorf("PendingModel not cleared: %+v", m.PendingModel)
			}
		})
	})

	t.Run("same-agent model event arrives before reply while pick waits", func(t *testing.T) {
		server, chat, adapter := startPending(t)
		m := adapter.members[threadID]
		server.set(func() {
			server.onDispatch = func(command map[string]any) {
				if command["type"] == "thread.model-selection.set" {
					server.tell(`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"large"}}`)
					for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
						var seen bool
						if m.locked(func() { seen = m.view.thread.ModelSelection.Model == "large" }); seen {
							break
						}
					}
				}
			}
		})
		chat.push(message(3, "/model large"))
		eventually(t, "same-agent switch", func() bool {
			return slices.Contains(chat.received(), "This thread now uses Large. The switch to Neon (Antigravity) is off.")
		})
		settle()
		for _, line := range chat.received() {
			if strings.Contains(line, "changed its model in T3 meanwhile") {
				t.Errorf("false T3-change line: %q", line)
			}
		}
	})
}

func TestModelPickPermanentRefusalNotRetried(t *testing.T) {
	for name, reason := range map[string]string{
		"activated and active": "Provider instance agy cannot be activated: no active subscription.",
		"return substring":     "Cannot return provider configuration.",
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, adapter := modelPickChat(t)
			m := adapter.members[threadID]
			var tries atomic.Int32
			server.refuses(func(command map[string]any) error {
				if command["type"] == "thread.model-selection.set" {
					tries.Add(1)
					return &t3.CallError{Reason: reason}
				}
				return nil
			})
			pickAgent(chat, 1, "Antigravity", "Neon")
			eventually(t, "refusal reported", func() bool {
				return slices.Contains(chat.received(), "T3 refused the model: "+reason)
			})
			settle()
			if got := tries.Load(); got != 1 {
				t.Errorf("tries = %d, want 1", got)
			}
			for _, line := range chat.received() {
				if strings.Contains(line, "takes over") {
					t.Errorf("permanent refusal deferred: %q", line)
				}
			}
			m.locked(func() {
				if m.PendingModel != nil {
					t.Errorf("PendingModel set on permanent refusal: %+v", m.PendingModel)
				}
			})
		})
	}
}

func TestModelPickConnectionLostKeepsPending(t *testing.T) {
	server, chat, adapter := modelPickChat(t)
	m := adapter.members[threadID]
	chat.push(message(1, "first"))
	waitForTexts(t, server, 1)
	pickAgent(chat, 2, "Antigravity", "Neon")
	eventually(t, "deferred", func() bool {
		return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
	})
	var dropped atomic.Bool
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.model-selection.set" && dropped.CompareAndSwap(false, true) {
			return t3.ErrLost
		}
		return nil
	})
	server.tell(`run.completed {"id":"run:1","status":"completed"}`)
	eventually(t, "switched after ErrLost retry", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
	})
	m.locked(func() {
		if m.PendingModel != nil {
			t.Errorf("PendingModel still set: %+v", m.PendingModel)
		}
	})
}

func TestModelPickActiveTurnRefusalWhileIdleDeferred(t *testing.T) {
	server, chat, adapter := modelPickChat(t)
	m := adapter.members[threadID]
	var refusedOnce atomic.Bool
	server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.model-selection.set" && refusedOnce.CompareAndSwap(false, true) {
			return &t3.CallError{Reason: "Thread thread:1 has an active turn. Wait for it to finish, then retry."}
		}
		return nil
	})
	pickAgent(chat, 1, "Antigravity", "Neon")
	eventually(t, "deferred on active turn refusal", func() bool {
		return slices.Contains(chat.received(), "Neon (Antigravity) takes over when this turn ends.")
	})
	eventually(t, "switched on retry", func() bool {
		return slices.Contains(chat.received(), "This thread now uses Neon (Antigravity).")
	})
	m.locked(func() {
		if m.PendingModel != nil {
			t.Errorf("PendingModel still set: %+v", m.PendingModel)
		}
	})
}

func countLines(lines []string, want string) (n int) {
	for _, line := range lines {
		if line == want {
			n++
		}
	}
	return n
}
