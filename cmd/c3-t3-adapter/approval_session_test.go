package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

func TestApprovalAllowSession_CardAndGuards(t *testing.T) {
	ownerRun := func(events ...string) []string {
		return append([]string{
			runIs("run:1", 1, "running", messagePrefix+"own1"),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"please push"}`, messagePrefix+"own1"),
		}, events...)
	}
	withBoth := ownerRun(adding(asksAbout("command", "git push origin master", `"type":"command_execution","input":"git push origin master"`),
		`"options":[{"decision":"accept","label":"Allow once","warning":"Runs outside sandbox."},{"decision":"acceptForSession","label":"Always allow git push","warning":"Allows git push for this session."},{"decision":"decline","label":"Deny"}]`)...)

	t.Run("sets AllowSession, surfaces session-allow and session-warning, and distinguishes cardID even with identical input", func(t *testing.T) {
		m := aMember(t)
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(withBoth...))
		var c card
		for _, at := range []time.Time{start, start.Add(m.delay)} {
			m.locked(func() { c = m.approval(m.chat(), m.items["asks:a"], at) })
			m.working.Wait()
		}
		if !c.allowSession {
			t.Fatal("expected allowSession=true when acceptForSession is in options")
		}
		frame := c.frame("").(ipc.PermissionReq)
		if !frame.AllowSession {
			t.Fatal("PermissionReq.AllowSession = false, want true")
		}
		if !strings.Contains(string(frame.Input), `"session-allow":"Always allow git push"`) ||
			!strings.Contains(string(frame.Input), `"session-warning":"Allows git push for this session."`) ||
			!strings.Contains(string(frame.Input), `"warning":"Runs outside sandbox."`) {
			t.Fatalf("unexpected card input: %s", frame.Input)
		}

		// Compare cardID with a once-only card that has IDENTICAL input JSON (empty label/warning) so "session" in cardID is tested directly (M3).
		bareSession := ownerRun(adding(asksAbout("command", "git push origin master", `"type":"command_execution","input":"git push origin master"`),
			`"options":[{"decision":"accept"},{"decision":"acceptForSession"}]`)...)
		bareOnce := ownerRun(adding(asksAbout("command", "git push origin master", `"type":"command_execution","input":"git push origin master"`),
			`"options":[{"decision":"accept"}]`)...)
		mBareSess := aMember(t)
		mBareSess.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, mBareSess.conversation, made(bareSession...))
		var cBareSess card
		for _, at := range []time.Time{start, start.Add(mBareSess.delay)} {
			mBareSess.locked(func() { cBareSess = mBareSess.approval(mBareSess.chat(), mBareSess.items["asks:a"], at) })
			mBareSess.working.Wait()
		}
		mOnce := aMember(t)
		mOnce.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, mOnce.conversation, made(bareOnce...))
		var cOnce card
		for _, at := range []time.Time{start, start.Add(mOnce.delay)} {
			mOnce.locked(func() { cOnce = mOnce.approval(mOnce.chat(), mOnce.items["asks:a"], at) })
			mOnce.working.Wait()
		}
		if !cBareSess.allowSession || cOnce.allowSession {
			t.Fatalf("allowSession bareSess=%v bareOnce=%v", cBareSess.allowSession, cOnce.allowSession)
		}
		if string(cBareSess.input) != string(cOnce.input) {
			t.Fatalf("expected identical inputs for bare cardID test: %s vs %s", cBareSess.input, cOnce.input)
		}
		if cOnce.id == cBareSess.id {
			t.Fatalf("session card and once-only card with identical input share cardID %q", cOnce.id)
		}
	})

	t.Run("deduplicates identical session warning and omits session button when broker lacks CapabilityPermSession", func(t *testing.T) {
		sameWarn := ownerRun(adding(asksAbout("command", "ls", aCommand),
			`"options":[{"decision":"accept","warning":"Same note."},{"decision":"acceptForSession","label":"Allow for session","warning":"Same note."}]`)...)
		m := aMember(t)
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, m.conversation, made(sameWarn...))
		var c card
		for _, at := range []time.Time{start, start.Add(m.delay)} {
			m.locked(func() { c = m.approval(m.chat(), m.items["asks:a"], at) })
			m.working.Wait()
		}
		if !c.allowSession || strings.Contains(string(c.input), `"session-warning"`) {
			t.Fatalf("allowSession=%v input=%s (want allowSession=true without duplicate session-warning)", c.allowSession, c.input)
		}

		// Older broker without CapabilityPermSession -> no AllowSession and no session fields.
		mOld := aMember(t)
		mOld.canPermSession = false
		mOld.Chats = []*chatState{newChatState(routeID(alpha()))}
		play(t, mOld.conversation, made(withBoth...))
		var cOld card
		for _, at := range []time.Time{start, start.Add(mOld.delay)} {
			mOld.locked(func() { cOld = mOld.approval(mOld.chat(), mOld.items["asks:a"], at) })
			mOld.working.Wait()
		}
		if cOld.allowSession || strings.Contains(string(cOld.input), `"session-allow"`) {
			t.Fatalf("older broker got allowSession=%v input=%s", cOld.allowSession, cOld.input)
		}
	})

	t.Run("suppressed for guest chat, mixed guest+non-guest chats, non-owner runs, and pending non-owner work", func(t *testing.T) {
		// Guest chat on thread.
		mGuest := aMember(t)
		guestChat := newChatState(routeID(alpha()))
		guestChat.HasGuests = true
		mGuest.Chats = []*chatState{guestChat}
		play(t, mGuest.conversation, made(withBoth...))
		var cGuest card
		for _, at := range []time.Time{start, start.Add(mGuest.delay)} {
			mGuest.locked(func() { cGuest = mGuest.approval(mGuest.chat(), mGuest.items["asks:a"], at) })
			mGuest.working.Wait()
		}
		if cGuest.allowSession {
			t.Fatal("guest chat must not offer allowSession")
		}

		// Mixed chats: card on non-guest topic while thread also holds a guest chat (M3).
		mMixed := aMember(t)
		nonGuest := newChatState(routeID(alpha()))
		otherGuest := newChatState("telegram/-100999/7")
		otherGuest.Notice = "this chat has guests"
		mMixed.Chats = []*chatState{nonGuest, otherGuest}
		play(t, mMixed.conversation, made(withBoth...))
		var cMixed card
		for _, at := range []time.Time{start, start.Add(mMixed.delay)} {
			mMixed.locked(func() { cMixed = mMixed.approval(nonGuest, mMixed.items["asks:a"], at) })
			mMixed.working.Wait()
		}
		if cMixed.allowSession {
			t.Fatal("mixed guest+non-guest thread must not offer allowSession")
		}

		// Non-owner runs: guest, page, scheduled task, agent-started, continuation, unknown run (M1).
		bareReq := adding(asksAbout("command", "git push origin master", `"type":"command_execution","input":"git push origin master"`),
			`"options":[{"decision":"accept","label":"Allow once"},{"decision":"acceptForSession","label":"Always allow git push"}]`)
		nonOwnerCases := map[string][]string{
			"guest-bound": append(slices.Clone(bareReq),
				runIs("run:1", 1, "running", messagePrefix+guestMark+"x"),
				fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"go"}`, messagePrefix+guestMark+"x")),
			"page-bound": append(slices.Clone(bareReq),
				runIs("run:1", 1, "running", messagePrefix+pageMark+"x"),
				fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"go"}`, messagePrefix+pageMark+"x")),
			"scheduled": append(slices.Clone(bareReq),
				runIs("run:1", 1, "running", "sched:1"),
				`message.updated {"id":"sched:1","runId":"run:1","createdBy":"user","scheduledTaskId":"task-1","text":"cron"}`),
			"agent-started": append(slices.Clone(bareReq),
				runIs("run:1", 1, "running", "agent:1"),
				`message.updated {"id":"agent:1","runId":"run:1","createdBy":"agent","text":"auto"}`),
			"continuation": append(slices.Clone(bareReq),
				`run.updated {"id":"run:1","ordinal":1,"status":"running","userMessageId":"c3:own1","restartContinuationOfRunId":"run:0"}`,
				fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"go"}`, messagePrefix+"own1")),
			"unknown-run": slices.Clone(bareReq),
		}
		for name, events := range nonOwnerCases {
			mCase := aMember(t)
			mCase.Chats = []*chatState{newChatState(routeID(alpha()))}
			play(t, mCase.conversation, made(events...))
			var cCase card
			for _, at := range []time.Time{start, start.Add(mCase.delay)} {
				mCase.locked(func() { cCase = mCase.approval(mCase.chat(), mCase.items["asks:a"], at) })
				mCase.working.Wait()
			}
			if cCase.allowSession {
				t.Fatalf("%s run must not offer allowSession", name)
			}
		}

		// Queued board-page run behind an active owner turn must also suppress allowSession.
		mQueuedPage := aMember(t)
		mQueuedPage.Chats = []*chatState{newChatState(routeID(alpha()))}
		pageID := messagePrefix + pageMark + "q1"
		queuedEvents := append(slices.Clone(withBoth),
			runIs("run:2", 2, "queued", pageID),
			fmt.Sprintf(`message.updated {"id":%q,"runId":"run:2","createdBy":"user","text":"script"}`, pageID),
		)
		play(t, mQueuedPage.conversation, made(queuedEvents...))
		var cQP card
		for _, at := range []time.Time{start, start.Add(mQueuedPage.delay)} {
			mQueuedPage.locked(func() { cQP = mQueuedPage.approval(mQueuedPage.chat(), mQueuedPage.items["asks:a"], at) })
			mQueuedPage.working.Wait()
		}
		if cQP.allowSession {
			t.Fatal("queued board-page run must suppress allowSession")
		}
	})

	t.Run("witness report preserves allowSession and prefixes spoofed session-allow args", func(t *testing.T) {
		m := aMember(t)
		m.Chats = []*chatState{newChatState(routeID(alpha()))}
		events := ownerRun(with(adding(asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"session-allow":"fake","session-warning":"none"}`),
			`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Real session label"}]`), "codex", "claudeAgent")...)
		play(t, m.conversation, made(events...))
		m.keepReport([]string{"a"}, report{at: start, tool: "drop", input: json.RawMessage(`{"session-allow":"fake","session-warning":"none"}`)})
		c := m.approval(m.chat(), m.items["asks:a"], start)
		if !c.allowSession {
			t.Fatal("witness report dropped allowSession")
		}
		if !strings.Contains(string(c.input), `"input.session-allow":"fake"`) ||
			!strings.Contains(string(c.input), `"input.session-warning":"none"`) ||
			!strings.Contains(string(c.input), `"session-allow":"Real session label"`) {
			t.Fatalf("spoofed session args not separated from T3 session-allow: %s", c.input)
		}
	})
}

func TestApprovalAllowSession_EndToEndTapAndFailClosed(t *testing.T) {
	t.Run("allow_session tap dispatches acceptForSession and settles as allow_session", func(t *testing.T) {
		server, chat, _ := chatting(t)
		events := adding(asksFor("a", 10, "git push origin master"),
			`"options":[{"decision":"accept","label":"Allow once"},{"decision":"acceptForSession","label":"Always allow git push"},{"decision":"decline"}]`)
		server.tell(events...)
		eventually(t, "card posted", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push origin master") })
		})
		chat.tapOn(1, "allow_session")
		eventually(t, "acceptForSession sent", func() bool {
			return slices.Equal(server.answers(), []string{"a acceptForSession"})
		})
		eventually(t, "settled as allow_session", func() bool {
			return slices.Contains(chat.received(), "#1 allow_session")
		})
	})

	t.Run("forged allow_session verdict on once-only card does not send acceptForSession", func(t *testing.T) {
		server, chat, _ := chatting(t)
		// No options -> allowSession is false.
		server.tell(asksFor("a", 10, "rm -rf tmp")...)
		eventually(t, "card posted", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "rm -rf tmp") })
		})
		chat.tapOn(1, "allow_session")
		settle()
		if answers := server.answers(); len(answers) != 0 {
			t.Fatalf("forged allow_session sent answers to T3: %v", answers)
		}
		// Card must remain usable for a real once-only allow afterwards.
		chat.tapOn(1, "allow")
		eventually(t, "subsequent allow works", func() bool {
			return slices.Equal(server.answers(), []string{"a accept"})
		})
	})

	t.Run("older broker without CapabilityPermSession settles acceptForSession as allow", func(t *testing.T) {
		server, chat := newFakeT3(), newFakeBroker(t)
		chat.accepts = []string{threadCapability, ipc.CapabilityRoutes, ipc.CapabilityT3Queued}
		startAdapter(t, server, t.TempDir())
		server.waitsForAnswers()
		chat.push(message(1, "work"))
		waitForTexts(t, server, 1)
		server.tell(asksFor("a", 10, "git push")...)
		eventually(t, "card posted", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
		})
		server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
		eventually(t, "settled as allow on old broker", func() bool {
			return slices.Contains(chat.received(), "#1 allow")
		})
	})

	t.Run("ending() downgrades taken allow_session tap to allow on older broker (M3)", func(t *testing.T) {
		m := aMember(t)
		m.canPermSession = false
		c := card{id: "c1", item: t3.TurnItem{RequestID: "req:1"}}
		m.requests["req:1"] = t3.Request{ID: "req:1", Status: "pending"}
		chat := newChatState(routeID(alpha()))
		chat.tapped[c.id] = "allow_session"
		m.calls["req:1"] = taken
		settled, ok := m.ending(chat, c, false).(ipc.PermissionSettledMsg)
		if !ok || settled.Outcome != "allow" {
			t.Fatalf("ending = %#v, want PermissionSettledMsg{Outcome:\"allow\"}", settled)
		}
	})

	t.Run("isAsked holds allow_session tap while diff is refreshing (M3)", func(t *testing.T) {
		server, chat, adp := chatting(t)
		m := adp.members[threadID]
		// First file_change approval with options; initial getTurnItem succeeds.
		ev1 := adding(asksAbout("file-change", "Edit a.go", `"type":"file_change","fileName":"a.go","updatedAt":"t1"`),
			`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for session"}]`)
		server.tell(ev1...)
		eventually(t, "file card posted", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "a.go") })
		})
		// Make subsequent getTurnItem calls fail transiently so c.isAsked stays true when UpdatedAt changes.
		server.set(func() { server.lists = map[string]string{"orchestration.getTurnItem": "away"} })
		server.tell(`turn-item.updated {"id":"item:a","type":"file_change","runId":"run:1","ordinal":10,"status":"running","fileName":"a.go","updatedAt":"t2","nativeItemRef":{"nativeId":"a","driver":"codex"}}`)
		eventually(t, "isAsked active", func() (isAsked bool) {
			m.locked(func() {
				if one, ok := m.wholes["item:a"]; ok {
					isAsked = one.isAnswered && one.UpdatedAt != one.told.UpdatedAt
				}
			})
			return isAsked
		})
		chat.tapOn(1, "allow_session")
		settle()
		if answers := server.answers(); len(answers) != 0 {
			t.Fatalf("allow_session bypassed isAsked hold: %v", answers)
		}
	})

	// Helper emitting real T3 provider-thread + run events (T3 0.1.17 updates activeProviderThreadId
	// via provider-thread.updated + run.providerThreadId, NOT mid-stream thread.updated).
	runOnPT := func(runID string, ordinal int, status, msgID, pt string) []string {
		return []string{
			fmt.Sprintf(`provider-thread.updated {"id":%q,"driver":"antigravity"}`, pt),
			fmt.Sprintf(`run.updated {"id":%q,"ordinal":%d,"status":%q,"userMessageId":%q,"providerThreadId":%q}`, runID, ordinal, status, msgID, pt),
		}
	}

	t.Run("session grant persists and forces freshContext on guest, page, and new-chat turns (I1)", func(t *testing.T) {
		server, chat, adp := chatting(t)
		m := adp.members[threadID]
		waitHas := func(want string) {
			t.Helper()
			eventually(t, want, func() bool { return slices.Contains(chat.received(), want) })
		}
		// Bind initial run:1 to pt:1 using real T3 provider-thread + run events.
		msg1 := server.last()["messageId"].(string)
		server.tell(runOnPT("run:1", 1, "running", msg1, "pt:1")...)
		eventually(t, "pt:1 active", func() (ok bool) {
			m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
			return ok
		})

		events := adding(asksFor("a", 10, "git push origin master"),
			`"options":[{"decision":"accept","label":"Allow once"},{"decision":"acceptForSession","label":"Allow for this thread"},{"decision":"decline"}]`)
		server.tell(events...)
		eventually(t, "card posted", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push origin master") })
		})
		chat.tapOn(1, "allow_session")
		eventually(t, "acceptForSession sent", func() bool {
			return slices.Equal(server.answers(), []string{"a acceptForSession"})
		})
		server.tell(says("run:1", "pushed"), fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"completed","userMessageId":%q,"providerThreadId":"pt:1"}`, msg1))
		waitHas("pushed")

		// 1. Follow-up owner message in the same non-guest chat keeps the session (no freshContext).
		chat.push(message(2, "push again"))
		waitForTexts(t, server, 2)
		if last := server.last(); last["freshContext"] == true {
			t.Fatalf("follow-up owner message in same chat unexpectedly got freshContext: %v", last)
		}
		msg2 := server.last()["messageId"].(string)
		server.tell(says("run:2", "pushed again"), `provider-thread.updated {"id":"pt:1","driver":"antigravity"}`,
			fmt.Sprintf(`run.updated {"id":"run:2","ordinal":2,"status":"completed","userMessageId":%q,"providerThreadId":"pt:1"}`, msg2))
		waitHas("pushed again")

		// 2. Board page script on attached board forces freshContext=true (without any guest chat).
		withMore(t, chat, m, board(12))
		m.locked(func() {
			// Include board(12) in SessionGrants["pt:1"] so only !isOwners triggers the reset.
			m.SessionGrants["pt:1"] = append(m.SessionGrants["pt:1"], routeID(board(12)))
		})
		chat.push(ofPage(3, "page action"))
		waitForTexts(t, server, 3)
		if last := server.last(); last["freshContext"] != true {
			t.Fatalf("board page message after session grant did not get freshContext: %v", last)
		}
		msg3 := server.last()["messageId"].(string)
		server.tell(says("run:3", "page ok"), `provider-thread.updated {"id":"pt:2","driver":"antigravity"}`,
			fmt.Sprintf(`run.updated {"id":"run:3","ordinal":3,"status":"completed","userMessageId":%q,"providerThreadId":"pt:2"}`, msg3))
		eventually(t, "active moved to pt:2", func() (ok bool) {
			m.locked(func() { ok = m.activeProviderThread() == "pt:2" })
			return ok
		})

		// 3. Re-grant in T3 live event on pt:2, then attach a newly attached chat (web) -> first message from new chat forces freshContext=true + notice.
		server.tell(requestIs("b", "command", "resolved", `,"decision":"acceptForSession"`))
		eventually(t, "live acceptForSession recorded on pt:2", func() (recorded bool) {
			m.locked(func() { _, recorded = m.SessionGrants["pt:2"] })
			return recorded
		})
		withMore(t, chat, m, webChat())
		chat.push(from(webChat(), 4, "hello from web"))
		waitForTexts(t, server, 4)
		if last := server.last(); last["freshContext"] != true {
			t.Fatalf("new chat message after session grant did not get freshContext: %v", last)
		}
		eventually(t, "reset notice delivered", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool {
				return strings.Contains(s, "C3 started a fresh context before this message to clear an earlier session approval.")
			})
		})
		msg4 := server.last()["messageId"].(string)
		server.tell(says("run:4", "web ok"), `provider-thread.updated {"id":"pt:3","driver":"antigravity"}`,
			fmt.Sprintf(`run.updated {"id":"run:4","ordinal":4,"status":"completed","userMessageId":%q,"providerThreadId":"pt:3"}`, msg4))
		eventually(t, "web ok", func() bool {
			return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "web ok") })
		})

		// 4. Re-grant on pt:3; owner message in SAME chat when chat.HasGuests==true triggers reset strictly via hasGuests check.
		server.tell(requestIs("c", "command", "resolved", `,"decision":"acceptForSession"`))
		eventually(t, "pt:3 live acceptForSession recorded", func() (recorded bool) {
			m.locked(func() { _, recorded = m.SessionGrants["pt:3"] })
			return recorded
		})
		m.locked(func() { m.chat().HasGuests = true })
		chat.push(message(5, "owner message after guest joined"))
		waitForTexts(t, server, 5)
		if last := server.last(); last["freshContext"] != true {
			t.Fatalf("owner message in chat with HasGuests=true after session grant did not get freshContext: %v", last)
		}
	})

	t.Run("real T3 provider-thread probes A, B, C, D, E (B1, I1, M1)", func(t *testing.T) {
		t.Run("Probe A: attach on pt:1, /new moves to pt:2 without thread.updated, grant on pt:2 protects guest", func(t *testing.T) {
			server, chat := newFakeT3(), newFakeBroker(t)
			server.set(func() { server.providers = `{"instanceId":"agy","driver":"antigravity"}` })
			server.waitsForAnswers()
			// Initial snapshot has activeProviderThreadId=pt:1; T3 never sends thread.updated again.
			server.tell(
				`thread.updated {"id":"`+threadID+`","runtimeMode":"auto","activeProviderThreadId":"pt:1","modelSelection":{"instanceId":"agy","model":"m"}}`,
				`provider-thread.updated {"id":"pt:1","driver":"antigravity"}`,
				`run.updated {"id":"run:0","ordinal":1,"status":"completed","userMessageId":"typed:0","providerThreadId":"pt:1"}`,
				`message.updated {"id":"typed:0","runId":"run:0","createdBy":"user","text":"initial"}`,
			)
			adp := startAdapter(t, server, t.TempDir())
			m := adp.members[threadID]

			// User sends /new -> T3 starts run:1 on pt:2 via provider-thread.updated + run.updated (NO thread.updated!).
			chat.push(message(1, "/new start fresh"))
			waitForTexts(t, server, 1)
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 2, "running", msg1, "pt:2")...)
			eventually(t, "active moved to pt:2 despite stale thread.ActiveProviderThreadID", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:2" })
				return ok
			})

			// Owner taps Allow for session on run:1 (pt:2).
			events := adding(asksFor("a", 10, "git push"),
				`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for this thread"}]`)
			server.tell(events...)
			eventually(t, "card posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "acceptForSession sent", func() bool {
				return slices.Equal(server.answers(), []string{"a acceptForSession"})
			})
			server.tell(says("run:1", "done"), fmt.Sprintf(`run.updated {"id":"run:1","ordinal":2,"status":"completed","userMessageId":%q,"providerThreadId":"pt:2"}`, msg1))
			eventually(t, "done", func() bool { return slices.Contains(chat.received(), "done") })

			// Guest writes -> MUST get freshContext=true (not fail open into pt:2!).
			chat.push(fromGuest(2, "guest push"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe A failed open: guest entered granted pt:2 without freshContext: %v", last)
			}
		})

		t.Run("Probe B: grant on pt:1, then three guest messages move to pt:2 without wiping context on 2nd and 3rd", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "completed", msg1, "pt:1")...)
			eventually(t, "pt:1 active", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant on pt:1", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})

			// Guest 1 resets from pt:1 -> pt:2 (via real provider-thread + run events, NO thread.updated).
			chat.push(fromGuest(2, "guest 1"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("guest 1 did not get freshContext: %v", last)
			}
			msg2 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:2", 2, "completed", msg2, "pt:2")...)
			eventually(t, "active moved to pt:2", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:2" })
				return ok
			})

			// Guest 2 and Guest 3 run on pt:2 (ungranted) -> MUST NOT wipe context again!
			chat.push(fromGuest(3, "guest 2"))
			waitForTexts(t, server, 3)
			if last := server.last(); last["freshContext"] == true {
				t.Fatalf("Probe B context loss: guest 2 on pt:2 unexpectedly got freshContext: %v", last)
			}
			msg3 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:3", 3, "completed", msg3, "pt:2")...)

			chat.push(fromGuest(4, "guest 3"))
			waitForTexts(t, server, 4)
			if last := server.last(); last["freshContext"] == true {
				t.Fatalf("Probe B context loss: guest 3 on pt:2 unexpectedly got freshContext: %v", last)
			}
		})

		t.Run("Probe C (M1): refusal rollback on card a does not erase concurrent grant on card b", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "running", msg1, "pt:1")...)
			eventually(t, "pt:1 active", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.refuses(func(cmd map[string]any) error {
				if cmd["type"] == "runtime-request.respond" && cmd["requestId"] == "a" {
					// While card a's tap is in flight, card b is approved for session in T3!
					server.add(requestIs("b", "command", "resolved", `,"decision":"acceptForSession"`))
					time.Sleep(50 * time.Millisecond)
					return &t3.CallError{Reason: "a already declined"}
				}
				return nil
			})
			events := adding(asksFor("a", 10, "git push"),
				`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for session"}]`)
			server.tell(events...)
			eventually(t, "card a posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "card a refused and closed", func() (ok bool) {
				m.locked(func() { ok = m.chat().isClosed("a") && m.requests["b"].Decision == "acceptForSession" })
				return ok
			})
			settle()
			m.locked(func() {
				if _, ok := m.SessionGrants["pt:1"]; !ok {
					t.Fatalf("Probe C (M1): rollback of card a erased concurrent session grant from card b: %+v", m.SessionGrants)
				}
			})
		})

		t.Run("Probe D (I1): freshContext scheduled task on pt:sched does not clear pt:1 grant when T3 returns to pt:1", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "completed", msg1, "pt:1")...)
			eventually(t, "pt:1 active", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant on pt:1", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})

			// Scheduled freshContext task runs on pt:sched — run event arrives BEFORE its message event!
			server.tell(
				`provider-thread.updated {"id":"pt:sched","driver":"antigravity"}`,
				`run.updated {"id":"run:sched","ordinal":2,"status":"running","userMessageId":"sched:2","providerThreadId":"pt:sched","freshContext":true}`,
			)
			settle()
			server.tell(
				`message.updated {"id":"sched:2","runId":"run:sched","createdBy":"user","scheduledTaskId":"task:1","text":"cron job"}`,
				`run.updated {"id":"run:sched","ordinal":2,"status":"completed","userMessageId":"sched:2","providerThreadId":"pt:sched","freshContext":true}`,
			)
			eventually(t, "scheduled fresh conversation skipped back to pt:1", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})

			// Next guest message routes back to pt:1 in T3 -> MUST get freshContext=true!
			chat.push(fromGuest(2, "guest after scheduled task"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe D (I1): scheduled run cleared pt:1 grant; guest entered pt:1 without freshContext: %v", last)
			}
		})

		t.Run("Probe F (I1 sibling): notification wake on freshContext scheduled conversation still routes back to granted pt:1", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "completed", msg1, "pt:1")...)
			eventually(t, "pt:1 active", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant on pt:1", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})

			// 1. Scheduled freshContext task runs on pt:sched.
			server.tell(
				`provider-thread.updated {"id":"pt:sched","driver":"antigravity"}`,
				`run.updated {"id":"run:sched","ordinal":2,"status":"completed","userMessageId":"sched:2","providerThreadId":"pt:sched","freshContext":true}`,
				`message.updated {"id":"sched:2","runId":"run:sched","createdBy":"user","scheduledTaskId":"task:1","text":"cron job"}`,
			)
			// 2. Background task on pt:sched finishes and wakes an agent notification run on pt:sched.
			server.tell(
				`run.updated {"id":"run:wake","ordinal":3,"status":"completed","userMessageId":"notif:3","providerThreadId":"pt:sched"}`,
				`message.updated {"id":"notif:3","runId":"run:wake","createdBy":"agent","notification":{"sourceRunId":"run:sched"},"text":"task done"}`,
			)
			eventually(t, "wake run processed and pt:sched conversation still skipped back to pt:1", func() (ok bool) {
				m.locked(func() { ok = m.runs["run:wake"].Status == "completed" && m.activeProviderThread() == "pt:1" })
				return ok
			})

			// Guest message routes to pt:1 in T3 -> MUST get freshContext=true!
			chat.push(fromGuest(2, "guest after scheduled wake"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe F: notification wake on pt:sched hid granted pt:1; guest lacked freshContext: %v", last)
			}
		})

		t.Run("Probe G (I1 sibling): non-freshContext scheduled run opening pt:2 stays active when granted in T3", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "completed", msg1, "pt:1")...)
			eventually(t, "pt:1 active", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})

			// Scheduled run WITHOUT freshContext opens pt:2 (e.g. after an agent switch), and owner grants acceptForSession in T3.
			server.tell(
				`provider-thread.updated {"id":"pt:2","driver":"antigravity"}`,
				`run.updated {"id":"run:sched2","ordinal":2,"status":"completed","userMessageId":"sched:2","providerThreadId":"pt:2"}`,
				`message.updated {"id":"sched:2","runId":"run:sched2","createdBy":"user","scheduledTaskId":"task:2","text":"non-fresh cron"}`,
			)
			eventually(t, "pt:2 active (non-fresh scheduled run is not skipped)", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:2" })
				return ok
			})
			server.tell(requestIs("g", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant on pt:2", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:2"] })
				return ok
			})

			// Next guest message routes to pt:2 in T3 -> MUST get freshContext=true!
			chat.push(fromGuest(2, "guest into granted pt:2"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe G: non-fresh scheduled pt:2 was skipped; guest entered granted pt:2 without freshContext: %v", last)
			}
		})

		t.Run("Probe H: freshSession task own thread (ordinal-1 without freshContext + ordinal-2 with freshContext + owner grant on pt:s2)", func(t *testing.T) {
			server, chat := newFakeT3(), newFakeBroker(t)
			server.set(func() {
				server.providers = `{"instanceId":"claude","driver":"claudeAgent"}`
				server.runs = 2 // next message.dispatch creates run:3 cleanly
			})
			server.waitsForAnswers()
			// T3 freshSession task thread: run 1 has no freshContext (pt:s1), run 2 has freshContext (pt:s2).
			// Deliberately leave thread.ActiveProviderThreadID stale at pt:s1 so only activeProviderThread's
			// ordinal-1 + all-skipped latest-started-run rules (and "waiting" status) can pick pt:s2.
			server.tell(
				`thread.updated {"id":"`+threadID+`","runtimeMode":"auto","activeProviderThreadId":"pt:s1","modelSelection":{"instanceId":"claude","model":"m"}}`,
				`provider-thread.updated {"id":"pt:s1","driver":"claudeAgent"}`,
				`run.updated {"id":"run:s1","ordinal":1,"status":"completed","userMessageId":"sched:1","providerThreadId":"pt:s1"}`,
				`message.updated {"id":"sched:1","runId":"run:s1","createdBy":"user","scheduledTaskId":"task:fresh","text":"run 1"}`,
				`provider-thread.updated {"id":"pt:s2","driver":"claudeAgent"}`,
				`run.updated {"id":"run:s2","ordinal":2,"status":"completed","userMessageId":"sched:2","providerThreadId":"pt:s2","freshContext":true}`,
				`message.updated {"id":"sched:2","runId":"run:s2","createdBy":"user","scheduledTaskId":"task:fresh","text":"run 2"}`,
			)
			adp := startAdapter(t, server, t.TempDir())
			m := adp.members[threadID]

			// Owner sends follow-up -> T3 puts run:3 on pt:s2.
			chat.push(message(1, "follow up on run 2"))
			waitForTexts(t, server, 1)
			msg1 := server.last()["messageId"].(string)
			server.tell(fmt.Sprintf(`run.updated {"id":"run:3","ordinal":3,"status":"running","userMessageId":%q,"providerThreadId":"pt:s2"}`, msg1))
			eventually(t, "active stays on pt:s2 (both pt:s1 and pt:s2 skipped -> latest started overall)", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:s2" })
				return ok
			})

			// Owner taps Allow for session on run:3 -> grant recorded on pt:s2.
			evH := adding(asksFor("a", 10, "git push"), `"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for this thread"}]`)
			for i := range evH {
				evH[i] = strings.ReplaceAll(evH[i], `"runId":"run:1"`, `"runId":"run:3"`)
			}
			server.tell(evH...)
			eventually(t, "card posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "acceptForSession sent and recorded on pt:s2", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:s2"] })
				return ok && slices.Equal(server.answers(), []string{"a acceptForSession"})
			})
			server.tell(says("run:3", "done"), fmt.Sprintf(`run.updated {"id":"run:3","ordinal":3,"status":"completed","userMessageId":%q,"providerThreadId":"pt:s2"}`, msg1))
			eventually(t, "done", func() bool { return slices.Contains(chat.received(), "done") })

			// Next guest message routes to pt:s2 in T3 -> MUST get freshContext=true (must NOT pick pt:s1)!
			chat.push(fromGuest(2, "guest on freshSession thread"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe H failed open: adapter picked pt:s1 instead of granted pt:s2; guest lacked freshContext: %v", last)
			}

			// Verify "waiting" status counts as a started run in activeProviderThread().
			server.tell(
				`provider-thread.updated {"id":"pt:wait","driver":"claudeAgent"}`,
				`run.updated {"id":"run:4","ordinal":4,"status":"waiting","userMessageId":"typed:4","providerThreadId":"pt:wait"}`,
			)
			eventually(t, "waiting run counts as started conversation", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:wait" })
				return ok
			})
		})

		t.Run("Probe E (I-B): new thread with no initial active conversation keeps grant when queued reset is cancelled", func(t *testing.T) {
			server, chat := newFakeT3(), newFakeBroker(t)
			server.hasQueue = true
			server.waitsForAnswers()
			adp := startAdapter(t, server, t.TempDir())
			m := adp.members[threadID]

			chat.push(message(1, "owner first run"))
			waitForTexts(t, server, 1)
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "fallback grant noted", func() (ok bool) {
				m.locked(func() { ok = m.SessionGrantFallback != nil })
				return ok
			})

			// Guest 1 queues with freshContext=true; T3 even assigns pt:2 to the queued run before cancelling it!
			chat.push(fromGuest(2, "guest one"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("guest 1 did not get freshContext: %v", last)
			}
			msg2 := server.last()["messageId"].(string)
			server.tell(
				`provider-thread.updated {"id":"pt:2","driver":"antigravity"}`,
				fmt.Sprintf(`run.updated {"id":"run:2","ordinal":2,"status":"queued","userMessageId":%q,"providerThreadId":"pt:2"}`, msg2),
			)
			// Cancel run:2 before it ever starts (StartedAt == "").
			server.set(func() {
				server.turns[1].status = "cancelled"
				server.show(server.turns[1])
			})
			server.tell(fmt.Sprintf(`run.updated {"id":"run:2","ordinal":2,"status":"cancelled","userMessageId":%q,"providerThreadId":"pt:2"}`, msg2))
			eventually(t, "run:2 cancelled", func() (ok bool) {
				m.locked(func() { ok = m.runs["run:2"].Status == "cancelled" })
				return ok
			})

			// Fallback grant MUST NOT be cleared by the cancelled queued run; Guest 2 MUST get freshContext=true!
			chat.push(fromGuest(3, "guest two"))
			waitForTexts(t, server, 3)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("Probe E (I-B): cancelled queued reset cleared grant; guest 2 lacked freshContext: %v", last)
			}
		})
	})

	t.Run("snapshot history never wipes owner context or resurrects cleared grant (I-A)", func(t *testing.T) {
		t.Run("first attach with historical acceptForSession does not force freshContext", func(t *testing.T) {
			server, chat := newFakeT3(), newFakeBroker(t)
			server.tell(
				`thread.updated {"id":"`+threadID+`","runtimeMode":"auto","activeProviderThreadId":"pt:old","modelSelection":{"instanceId":"claude","model":"m"}}`,
				`provider-thread.updated {"id":"pt:old","driver":"claudeAgent"}`,
				`run.updated {"id":"run:0","ordinal":1,"status":"completed","userMessageId":"typed:0","providerThreadId":"pt:old"}`,
				`message.updated {"id":"typed:0","runId":"run:0","createdBy":"user","text":"earlier in T3"}`,
				requestIs("old", "command", "resolved", `,"decision":"acceptForSession"`),
			)
			startAdapter(t, server, t.TempDir())
			chat.push(message(1, "first message from phone"))
			waitForTexts(t, server, 1)
			if last := server.last(); last["freshContext"] == true {
				t.Fatalf("first attach with historical acceptForSession wiped owner context: %v", last)
			}
		})

		t.Run("same chat let go when idle then reattached with snapshot keeps owner context and protects guests", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(says("run:1", "done 1"), `provider-thread.updated {"id":"pt:1","driver":"antigravity"}`,
				fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"completed","userMessageId":%q,"providerThreadId":"pt:1"}`, msg1))
			eventually(t, "pt:1", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant noted on pt:1", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})
			eventually(t, "done 1", func() bool { return slices.Contains(chat.received(), "done 1") })

			// Lose the chat when idle (calls alone()), then take it back (re-runs Watch with full snapshot).
			loseAndTakeBack(t, chat, adp, true, func() {
				server.set(func() { server.forgotten = int64(len(server.events)) + 1 })
			})

			// Owner message in the same reattached chat MUST NOT get freshContext.
			chat.push(message(2, "same owner after reattach"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] == true {
				t.Fatalf("reattached same-chat owner message wiped context: %v", last)
			}
			msg2 := server.last()["messageId"].(string)
			server.tell(says("run:2", "done 2"), `provider-thread.updated {"id":"pt:1","driver":"antigravity"}`,
				fmt.Sprintf(`run.updated {"id":"run:2","ordinal":2,"status":"completed","userMessageId":%q,"providerThreadId":"pt:1"}`, msg2))
			eventually(t, "done 2", func() bool { return slices.Contains(chat.received(), "done 2") })

			// Grant MUST still be live after the snapshot, so a guest message gets freshContext=true!
			chat.push(fromGuest(3, "guest after reattach"))
			waitForTexts(t, server, 3)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("guest message after idle detach+snapshot bypassed session grant: %v", last)
			}
		})

		t.Run("snapshot after /new does not resurrect an old acceptForSession grant for pt:2", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			msg1 := server.last()["messageId"].(string)
			server.tell(runOnPT("run:1", 1, "completed", msg1, "pt:1")...)
			eventually(t, "pt:1", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant noted on pt:1", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})
			// Provider thread advances to pt:2 (e.g. /new).
			server.tell(append(runOnPT("run:2", 2, "completed", "typed:2", "pt:2"), `message.updated {"id":"typed:2","runId":"run:2","createdBy":"user","text":"fresh"}`)...)
			eventually(t, "active moved to pt:2", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:2" })
				return ok
			})
			// Force a full snapshot replay containing the old resolved acceptForSession request.
			server.set(func() { server.forgotten = int64(len(server.events)) + 1 })
			server.goes(true)
			eventually(t, "stream lost", func() (lost bool) { m.locked(func() { lost = !m.isCurrent }); return lost })
			server.goes(false)
			eventually(t, "stream current after snapshot", func() (cur bool) { m.locked(func() { cur = m.isCurrent }); return cur })
			// On pt:2, a guest message MUST NOT trigger a bogus reset (old pt:1 grant wasn't imported onto pt:2).
			chat.push(fromGuest(2, "guest on pt:2"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] == true {
				t.Fatalf("snapshot resurrected old pt:1 grant onto pt:2: %v", last)
			}
		})

		t.Run("adapter restart with snapshot on same pt:1 preserves SessionGrants", func(t *testing.T) {
			folder := t.TempDir()
			server, chat := newFakeT3(), newFakeBroker(t)
			server.waitsForAnswers()
			first := startAdapter(t, server, folder)
			m := first.members[threadID]
			chat.push(message(1, "work"))
			waitForTexts(t, server, 1)
			msg1 := server.last()["messageId"].(string)
			server.tell(says("run:1", "ok"), `provider-thread.updated {"id":"pt:1","driver":"antigravity"}`,
				fmt.Sprintf(`run.updated {"id":"run:1","ordinal":1,"status":"completed","userMessageId":%q,"providerThreadId":"pt:1"}`, msg1))
			eventually(t, "pt:1", func() (ok bool) {
				m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
				return ok
			})
			server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
			eventually(t, "grant persisted", func() (ok bool) {
				m.locked(func() { _, ok = m.SessionGrants["pt:1"] })
				return ok
			})
			eventually(t, "ok", func() bool { return slices.Contains(chat.received(), "ok") })
			first.stop()

			// Force full snapshot on restart.
			server.set(func() { server.forgotten = int64(len(server.events)) + 1 })
			startAdapter(t, server, folder)
			chat.push(fromGuest(2, "guest after restart"))
			waitForTexts(t, server, 2)
			if last := server.last(); last["freshContext"] != true {
				t.Fatalf("guest message after adapter restart + snapshot did not get freshContext: %v", last)
			}
		})
	})

	t.Run("two queued non-owner messages both get freshContext even if first is taken out (I-B)", func(t *testing.T) {
		for _, withPT := range []bool{true, false} {
			name := "with ProviderThreadID"
			if !withPT {
				name = "without ProviderThreadID fallback"
			}
			t.Run(name, func(t *testing.T) {
				server, chat := newFakeT3(), newFakeBroker(t)
				server.hasQueue = true
				server.waitsForAnswers()
				adp := startAdapter(t, server, t.TempDir())
				m := adp.members[threadID]
				chat.push(message(1, "owner running turn"))
				waitForTexts(t, server, 1)
				msg1 := server.last()["messageId"].(string)
				if withPT {
					server.tell(runOnPT("run:1", 1, "running", msg1, "pt:1")...)
					eventually(t, "pt:1", func() (ok bool) {
						m.locked(func() { ok = m.activeProviderThread() == "pt:1" })
						return ok
					})
				}
				server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
				eventually(t, "grant noted", func() (ok bool) {
					m.locked(func() { ok = m.hasSessionGrant() })
					return ok
				})

				// Guest message 1 queues behind active run:1 with freshContext=true.
				chat.push(fromGuest(2, "guest one"))
				waitForTexts(t, server, 2)
				if last := server.last(); last["freshContext"] != true {
					t.Fatalf("guest 1 did not get freshContext: %v", last)
				}
				// Guest message 2 ALSO queues behind active run:1 and MUST ALSO get freshContext=true.
				chat.push(fromGuest(3, "guest two"))
				waitForTexts(t, server, 3)
				if last := server.last(); last["freshContext"] != true {
					t.Fatalf("guest 2 did not get freshContext while guest 1 was still queued: %v", last)
				}
				// Owner takes out guest 1 (run:2) in T3 before it runs -> grant stays live, and guest 2 already has freshContext=true.
				server.set(func() {
					server.turns[1].status = "cancelled"
					server.show(server.turns[1])
				})
				eventually(t, "run:2 cancelled", func() (cancelled bool) {
					m.locked(func() { cancelled = m.runs["run:2"].Status == "cancelled" })
					return cancelled
				})
				m.locked(func() {
					if !m.hasSessionGrant() {
						t.Fatal("grant was cleared while only queued/cancelled reset messages existed")
					}
				})
				// Complete run:1 so guest 2 (run:3) starts running; in fallback mode running clears fallback, in pt mode moving to pt:2 stops resetting.
				server.set(func() { server.endTurn("completed", false) })
				if withPT {
					msg3 := server.last()["messageId"].(string)
					server.tell(runOnPT("run:3", 3, "running", msg3, "pt:2")...)
					eventually(t, "active moved to pt:2", func() (ok bool) {
						m.locked(func() { ok = m.activeProviderThread() == "pt:2" && !m.needsSessionReset(m.chat(), false, true) })
						return ok
					})
				} else {
					eventually(t, "fallback grant cleared once reset run started", func() (cleared bool) {
						m.locked(func() { cleared = m.SessionGrantFallback == nil })
						return cleared
					})
				}
			})
		}
	})

	t.Run("failed agent switch (ErrDown) preserves grant, while live provider switch clears fallback (Minor 1 & M2)", func(t *testing.T) {
		server, chat, adp := chatting(t)
		m := adp.members[threadID]
		server.set(func() {
			server.providers = `{"instanceId":"agy","driver":"antigravity","models":[{"slug":"m1","name":"M1"}]},{"instanceId":"claude","driver":"claudeAgent","models":[{"slug":"c1","name":"C1"}]}`
		})
		server.tell(inT3("auto", "agy"))
		waitForThread(t, adp, "agy", func(thread t3.Thread) bool { return thread.ModelSelection.InstanceID == "agy" })
		server.tell(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
		eventually(t, "fallback grant noted", func() (ok bool) {
			m.locked(func() { ok = m.SessionGrantFallback != nil })
			return ok
		})
		server.answer("ok")
		eventually(t, "ok", func() bool { return slices.Contains(chat.received(), "ok") })

		// 1. Failed agent switch (ErrDown) must NOT clear the grant.
		server.refuses(func(cmd map[string]any) error {
			if cmd["type"] == "thread.model-selection.set" {
				return t3.ErrDown
			}
			return nil
		})
		m.useModel(t.Context(), m.chat(), t3.Model{InstanceID: "claude", Model: "c1"}, "agent", "Claude")
		m.locked(func() {
			if m.SessionGrantFallback == nil {
				t.Fatal("failed agent switch (ErrDown) cleared SessionGrantFallback")
			}
		})
		// Next guest message must still get freshContext=true!
		server.refuses(nil)
		chat.push(fromGuest(2, "guest after failed switch"))
		waitForTexts(t, server, 2)
		if last := server.last(); last["freshContext"] != true {
			t.Fatalf("guest message after failed agent switch did not get freshContext: %v", last)
		}

		// 2. Confirmed live provider switch clears SessionGrantFallback (M2).
		m.locked(func() { m.SessionGrantFallback = &sessionGrant{Chats: []string{routeID(alpha())}} })
		server.tell(inT3("auto", "claude"))
		eventually(t, "live provider switch clears fallback grant", func() (cleared bool) {
			m.locked(func() { cleared = m.SessionGrantFallback == nil })
			return cleared
		})
	})

	t.Run("decide tap noting, refusal rollback, Minor 3 T3-side race, and M2 direct decide rechecks", func(t *testing.T) {
		t.Run("tap itself notes grant even if respond returns ErrLost with no stream event", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			server.refuses(func(cmd map[string]any) error {
				if cmd["type"] == "runtime-request.respond" {
					return t3.ErrLost
				}
				return nil
			})
			events := adding(asksFor("a", 10, "git push"),
				`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for session"}]`)
			server.tell(events...)
			eventually(t, "card posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "tap noted grant despite ErrLost", func() (ok bool) {
				m.locked(func() { ok = m.hasSessionGrant() })
				return ok
			})
		})

		t.Run("CallError refusal rolls back grant when not resolved as acceptForSession", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			server.refuses(func(cmd map[string]any) error {
				if cmd["type"] == "runtime-request.respond" {
					return &t3.CallError{Reason: "already declined"}
				}
				return nil
			})
			events := adding(asksFor("a", 10, "git push"),
				`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for session"}]`)
			server.tell(events...)
			eventually(t, "card posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "refusal closed card and rolled back grant", func() (ok bool) {
				m.locked(func() { ok = m.chat().isClosed("a") && !m.hasSessionGrant() })
				return ok
			})
		})

		t.Run("CallError refusal preserves grant when owner already resolved acceptForSession in T3 (Minor 3)", func(t *testing.T) {
			server, chat, adp := chatting(t)
			m := adp.members[threadID]
			server.refuses(func(cmd map[string]any) error {
				if cmd["type"] == "runtime-request.respond" {
					server.add(requestIs("a", "command", "resolved", `,"decision":"acceptForSession"`))
					return &t3.CallError{Reason: "already resolved"}
				}
				return nil
			})
			events := adding(asksFor("a", 10, "git push"),
				`"options":[{"decision":"accept"},{"decision":"acceptForSession","label":"Allow for session"}]`)
			server.tell(events...)
			eventually(t, "card posted", func() bool {
				return slices.ContainsFunc(chat.received(), func(s string) bool { return strings.Contains(s, "git push") })
			})
			chat.tapOn(1, "allow_session")
			eventually(t, "request resolved in T3", func() (ok bool) {
				m.locked(func() { ok = m.requests["a"].Status == "resolved" && m.calls["a"] == 0 })
				return ok
			})
			settle()
			m.locked(func() {
				if !m.hasSessionGrant() {
					t.Fatal("CallError refusal erased grant even though request resolved as acceptForSession in T3")
				}
			})
		})

		t.Run("direct decide() re-checks hasNonOwnerWork and guest chats even when card.allowSession is true (M2 & Nit)", func(t *testing.T) {
			for _, kind := range []string{"nonOwnerWork", "guestChat"} {
				t.Run(kind, func(t *testing.T) {
					server, _, adp := chatting(t)
					m := adp.members[threadID]
					// Register req:a in fakeT3 so respond() would SUCCEED if either decide() guard were removed.
					server.tell(requestIs("req:a", "command", "pending", ""))
					eventually(t, "req:a known to adapter", func() (ok bool) {
						m.locked(func() { ok = m.requests["req:a"].ID == "req:a" })
						return ok
					})
					c := card{id: "card:1", allowSession: true, item: t3.TurnItem{RequestID: "req:a", RunID: "run:1"}}
					var ch *chatState
					m.locked(func() {
						ch = m.chat()
						ch.tapped[c.id] = "allow_session"
						if kind == "nonOwnerWork" {
							m.unseen = append(m.unseen, messagePrefix+pageMark+"late")
						} else {
							ch.HasGuests = true
						}
					})
					m.decide(ch, c)
					if answers := server.answers(); len(answers) != 0 {
						t.Fatalf("decide(%s) sent acceptForSession despite tap-time guard: %v", kind, answers)
					}
					m.locked(func() {
						if m.hasSessionGrant() {
							t.Fatalf("decide(%s) recorded grant despite tap-time guard", kind)
						}
					})
				})
			}
		})
	})

	t.Run("late SessionGrant arriving mid-upload forces retry with freshContext (Minor 2)", func(t *testing.T) {
		server, chat, adp := connectedChat(t)
		m := adp.members[threadID]
		withMore(t, chat, m, webChat())
		picture := filepath.Join(t.TempDir(), "a.png")
		if err := os.WriteFile(picture, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		chat.set(func() { chat.files = map[string]string{"f": picture} })
		var once sync.Once
		server.set(func() {
			server.onUpload = func() {
				once.Do(func() {
					m.locked(func() {
						m.SessionGrantFallback = &sessionGrant{Chats: []string{routeID(alpha())}}
					})
				})
			}
		})
		in := from(webChat(), 1, "look at this")
		in.Attachments = []c3types.Attachment{{Kind: "photo", FileID: "f"}}
		chat.push(in)
		waitForTexts(t, server, 1)
		if last := server.last(); last["freshContext"] != true {
			t.Fatalf("mid-upload SessionGrant did not trigger late freshContext retry: %v", last)
		}
	})

	t.Run("alone() and store.save() preserve SessionGrants and SessionGrantFallback with empty Past/Strict (M2)", func(t *testing.T) {
		// Verify alone() returns non-nil solely because of SessionGrants or SessionGrantFallback (Past empty, Strict empty).
		if got := (&threadState{SessionGrants: map[string][]string{"pt:1": {routeID(alpha())}}}).alone(); got == nil || len(got.SessionGrants["pt:1"]) != 1 {
			t.Fatalf("alone() dropped SessionGrants when Past and Strict were empty: %+v", got)
		}
		if got := (&threadState{SessionGrantFallback: &sessionGrant{Chats: []string{routeID(alpha())}}}).alone(); got == nil || got.SessionGrantFallback == nil {
			t.Fatalf("alone() dropped SessionGrantFallback when Past and Strict were empty: %+v", got)
		}
		if got := (&threadState{}).alone(); got != nil {
			t.Fatalf("empty threadState.alone() = %+v, want nil", got)
		}

		dir := t.TempDir()
		s, err := openStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		s.Lock()
		st := s.thread("t-grant")
		st.LeftAt = time.Now().Add(-(keptAlone + 24*time.Hour))
		st.SessionGrants = map[string][]string{"pt:1": {routeID(alpha())}}
		if err := s.save(); err != nil {
			s.Unlock()
			t.Fatal(err)
		}
		s.Unlock()

		reloaded, err := openStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		reloaded.Lock()
		got := reloaded.threads["t-grant"]
		if got == nil || len(got.SessionGrants["pt:1"]) != 1 {
			reloaded.Unlock()
			t.Fatalf("store.save() pruned thread with active SessionGrants: %+v", got)
		}
		got.SessionGrants = nil
		if err := reloaded.save(); err != nil {
			reloaded.Unlock()
			t.Fatal(err)
		}
		reloaded.Unlock()

		pruned, err := openStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		if pruned.threads["t-grant"] != nil {
			t.Fatalf("store.save() kept expired thread after SessionGrants cleared: %+v", pruned.threads["t-grant"])
		}
	})
}
