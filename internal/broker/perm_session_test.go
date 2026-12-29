package broker

import (
	"encoding/json"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

func setupPermSessionBroker(t *testing.T, ownerID, otherOpID int64, guestGroup bool) (*Broker, *permFakeChannel, RouteKey, *Stub, *ipc.Conn) {
	t.Helper()
	route := RouteKey{Channel: "telegram", ChatID: -10012345, HasTopic: true, TopicID: 42}
	mf := mfWithTelegram()
	mf.Allowlist = &mappings.Allowlist{
		Users:  []int64{ownerID, otherOpID},
		Groups: []int64{route.ChatID},
	}
	if guestGroup {
		mf.Allowlist.GuestGroups = []int64{route.ChatID}
		mf.Allowlist.Groups = nil
	}
	tc := mf.Channels["telegram"]
	tc.MasterUserID = ownerID
	mf.Channels["telegram"] = tc

	fc := &permFakeChannel{fakeChannel: fakeChannel{
		replyReturnID: 777,
		caps:          &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true, EditMessages: true},
	}}
	b := brokerWithPermChannel(t, mf, fc)
	t.Cleanup(func() { b.Shutdown() })

	srvConn, cliConn := net.Pipe()
	t.Cleanup(func() { _ = srvConn.Close(); _ = cliConn.Close() })
	stub := b.Stubs.Register("t3", 9999, "/work", ipc.NewConn(srvConn))
	stub.Thread = "thread:perm-sess"
	if _, ok := b.Routes.Claim(route, stub); !ok {
		t.Fatal("claim route failed")
	}
	bindOutputRouteForTest(stub, &route)
	return b, fc, route, stub, ipc.NewConn(cliConn)
}

func permMessageID(b *Broker, id string) int64 {
	b.Perms.mu.Lock()
	defer b.Perms.mu.Unlock()
	if p := b.Perms.m[id]; p != nil {
		return p.messageID
	}
	return 0
}

func TestPermissionAllowSession_OwnerFlowAndGuards(t *testing.T) {
	const ownerID int64 = 1001
	const otherOpID int64 = 2002

	t.Run("owner tap delivers allow_session and settles cleanly", func(t *testing.T) {
		b, fc, route, stub, cli := setupPermSessionBroker(t, ownerID, otherOpID, false)
		raw := mustMarshalJSON(t, ipc.PermissionReq{
			Op:           ipc.OpPermissionRequest,
			RequestID:    "req-sess-1",
			ToolName:     "run this command",
			Input:        json.RawMessage(`{"command":"git push origin master","session-allow":"Always allow git push"}`),
			Preview:      "T3 says no more than this.",
			Waits:        true,
			AllowSession: true,
		})
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, raw)

		replies := fc.sendRepliesSnapshot()
		if len(replies) != 1 {
			t.Fatalf("expected 1 sent card, got %d", len(replies))
		}
		sent := replies[0]
		if len(sent.Buttons) != 2 || len(sent.Buttons[0]) != 2 || len(sent.Buttons[1]) != 1 {
			t.Fatalf("expected 2-row keyboard with Allow/Deny + Allow for session, got %+v", sent.Buttons)
		}
		if got := sent.Buttons[1][0].Data; got != "perm:session:req-sess-1" {
			t.Fatalf("session button data = %q, want perm:session:req-sess-1", got)
		}
		msgID := permMessageID(b, "req-sess-1")
		if msgID == 0 {
			t.Fatal("expected non-zero messageID on pending perm")
		}

		// Start draining verdicts before non-owner tap so any broken owner gate fails fast instead of deadlocking net.Pipe (N1).
		verdicts := permFrames(cli)

		// Non-owner operator tapping Allow for session must be refused with an alert and leave the card live.
		if handled := b.resolvePerm(route, &c3types.CallbackEvent{
			CallbackID: "cb-non-owner",
			Data:       "perm:session:req-sess-1",
			MessageID:  msgID,
			Actor:      c3types.Sender{UserID: otherOpID},
		}); handled {
			t.Fatal("non-owner allow_session tap was handled; want refused")
		}
		select {
		case v := <-verdicts:
			t.Fatalf("non-owner tap unexpectedly sent verdict %+v", v)
		default:
		}
		answers := fc.answersSnapshot()
		if len(answers) == 0 || !answers[len(answers)-1].ShowAlert || answers[len(answers)-1].Text != permAnswerOwnerOnlyText {
			t.Fatalf("non-owner answers = %+v, want alert %q", answers, permAnswerOwnerOnlyText)
		}
		if !b.Perms.has("req-sess-1") {
			t.Fatal("pending perm removed after non-owner allow_session refusal")
		}

		// Owner tapping Allow for session delivers OpPermissionVerdict{Behavior:"allow_session"}.
		if handled := b.resolvePerm(route, &c3types.CallbackEvent{
			CallbackID: "cb-owner",
			Data:       "perm:session:req-sess-1",
			MessageID:  msgID,
			Actor:      c3types.Sender{UserID: ownerID},
		}); !handled {
			t.Fatal("owner allow_session tap was not handled")
		}
		select {
		case v := <-verdicts:
			if v.Behavior != "allow_session" || v.RequestID != "req-sess-1" {
				t.Fatalf("verdict = %+v, want allow_session for req-sess-1", v)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for allow_session verdict")
		}
		edits := fc.editSnapshot()
		if len(edits) == 0 || !strings.Contains(edits[len(edits)-1].Text, "📨 Sent: Allow for session") || len(edits[len(edits)-1].Buttons) != 0 {
			t.Fatalf("post-tap edits = %+v", edits)
		}

		// Settle with allow_session -> "🔁 Allowed for session · HH:MM" (no "in T3 Code").
		settledRaw := mustMarshalJSON(t, ipc.PermissionSettledMsg{
			Op: ipc.OpPermissionSettled, RequestID: "req-sess-1", Outcome: "allow_session",
		})
		b.handlePermissionSettled(stub.ConnValue().(*ipc.Conn), stub, settledRaw)
		edits = fc.editSnapshot()
		last := edits[len(edits)-1]
		if !strings.Contains(last.Text, "🔁 Allowed for session · ") || strings.Contains(last.Text, "in T3 Code") {
			t.Fatalf("settled text = %q, want '🔁 Allowed for session · ' without 'in T3 Code'", last.Text)
		}
	})

	t.Run("settled in T3 Code with allow_session when untapped names T3 Code", func(t *testing.T) {
		b, fc, _, stub, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		raw := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-sess-t3", ToolName: "run this command",
			Preview: "git push", Waits: true, AllowSession: true,
		})
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, raw)
		settledRaw := mustMarshalJSON(t, ipc.PermissionSettledMsg{
			Op: ipc.OpPermissionSettled, RequestID: "req-sess-t3", Outcome: "allow_session",
		})
		b.handlePermissionSettled(stub.ConnValue().(*ipc.Conn), stub, settledRaw)
		edits := fc.editSnapshot()
		if len(edits) == 0 || !strings.Contains(edits[len(edits)-1].Text, "🔁 Allowed for session in T3 Code · ") {
			t.Fatalf("settled edits = %+v, want '🔁 Allowed for session in T3 Code · '", edits)
		}
	})

	t.Run("forged session callback on once-only prompt is refused without consuming card", func(t *testing.T) {
		b, fc, route, stub, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		raw := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-once-only", ToolName: "run this command",
			Preview: "rm -rf build", Waits: true, AllowSession: false,
		})
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, raw)
		replies := fc.sendRepliesSnapshot()
		if len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("expected 1-row keyboard for once-only card, got %+v", replies)
		}
		msgID := permMessageID(b, "req-once-only")
		if handled := b.resolvePerm(route, &c3types.CallbackEvent{
			CallbackID: "cb-forged",
			Data:       "perm:session:req-once-only",
			MessageID:  msgID,
			Actor:      c3types.Sender{UserID: ownerID},
		}); handled {
			t.Fatal("forged allow_session on once-only card should be refused")
		}
		answers := fc.answersSnapshot()
		if len(answers) == 0 || !answers[len(answers)-1].ShowAlert || answers[len(answers)-1].Text != permAnswerSessionNotAllowedText {
			t.Fatalf("answers = %+v, want alert %q", answers, permAnswerSessionNotAllowedText)
		}
		if !b.Perms.has("req-once-only") {
			t.Fatal("pending perm should remain live after refused forged session tap")
		}
	})

	t.Run("omitted when owner unset or chat has guests or chat becomes guest before tap", func(t *testing.T) {
		// Unconfigured owner: no session button and session-allow/session-warning stripped from card text (M2).
		b, fc, _, stub, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		mf := b.Mappings().Clone()
		tc := mf.Channels["telegram"]
		tc.MasterUserID = 0
		mf.Channels["telegram"] = tc
		b.SetMappings(mf)
		raw := mustMarshalJSON(t, ipc.PermissionReq{
			Op:           ipc.OpPermissionRequest,
			RequestID:    "req-no-owner",
			ToolName:     "run this command",
			Input:        json.RawMessage(`{"command":"git push","session-allow":"Allow for this thread","session-warning":"Covers whole thread."}`),
			Preview:      "T3 says no more than this.",
			Waits:        true,
			AllowSession: true,
		})
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, raw)
		if replies := fc.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("expected no session button when owner is unset, got %+v", replies)
		} else if strings.Contains(replies[0].Text, "session-allow") || strings.Contains(replies[0].Text, "session-warning") {
			t.Fatalf("card leaked session fields without session button:\n%s", replies[0].Text)
		}

		// Guest group at post time: card goes to owner DM, but held route is guest -> no session button.
		b2, fc2, _, stub2, _ := setupPermSessionBroker(t, ownerID, otherOpID, true)
		raw2 := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-guest", ToolName: "run this command",
			Preview: "git push", Waits: true, AllowSession: true,
		})
		b2.handlePermissionRequest(stub2.ConnValue().(*ipc.Conn), stub2, raw2)
		if replies := fc2.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("expected no session button for guest group, got %+v", replies)
		}

		// Normal group becomes a guest group AFTER card was posted -> session tap refused, card stays live.
		b3, fc3, route3, stub3, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		raw3 := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-turned-guest", ToolName: "run this command",
			Preview: "git push", Waits: true, AllowSession: true,
		})
		b3.handlePermissionRequest(stub3.ConnValue().(*ipc.Conn), stub3, raw3)
		if replies := fc3.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 2 {
			t.Fatalf("expected 2-row keyboard initially, got %+v", replies)
		}
		msgID3 := permMessageID(b3, "req-turned-guest")
		mf3 := b3.Mappings().Clone()
		mf3.Allowlist.GuestGroups = []int64{route3.ChatID}
		b3.SetMappings(mf3)
		if handled := b3.resolvePerm(route3, &c3types.CallbackEvent{
			CallbackID: "cb-guest-now",
			Data:       "perm:session:req-turned-guest",
			MessageID:  msgID3,
			Actor:      c3types.Sender{UserID: ownerID},
		}); handled {
			t.Fatal("allow_session tap should be refused once chat becomes a guest group")
		}
		answers3 := fc3.answersSnapshot()
		if len(answers3) == 0 || !answers3[len(answers3)-1].ShowAlert || answers3[len(answers3)-1].Text != permAnswerSessionGuestText {
			t.Fatalf("answers = %+v, want alert %q", answers3, permAnswerSessionGuestText)
		}
		if !b3.Perms.has("req-turned-guest") {
			t.Fatal("pending perm should remain live for Allow once / Deny")
		}

		// Non-owner operator's private DM: owner cannot tap there -> no session button.
		b4, fc4, _, stub4, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		otherDM := RouteKey{Channel: "telegram", ChatID: otherOpID}
		b4.Routes.Release(RouteKey{Channel: "telegram", ChatID: -10012345, HasTopic: true, TopicID: 42}, stub4.ConnID)
		stub4.ClearRoutes()
		if _, ok := b4.Routes.Claim(otherDM, stub4); !ok {
			t.Fatal("claim other operator DM failed")
		}
		bindOutputRouteForTest(stub4, &otherDM)
		raw4 := mustMarshalJSON(t, ipc.PermissionReq{
			Op:           ipc.OpPermissionRequest,
			RequestID:    "req-other-dm",
			ToolName:     "run this command",
			Input:        json.RawMessage(`{"command":"git push","session-allow":"Allow for this thread"}`),
			Preview:      "T3 says no more than this.",
			Waits:        true,
			AllowSession: true,
		})
		b4.handlePermissionRequest(stub4.ConnValue().(*ipc.Conn), stub4, raw4)
		if replies := fc4.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("expected no session button in non-owner private DM, got %+v", replies)
		} else if strings.Contains(replies[0].Text, "session-allow") {
			t.Fatalf("non-owner DM card leaked session-allow:\n%s", replies[0].Text)
		}
	})

	t.Run("mixed guest route, non-waiting prompt, >64-byte callback data, and failed verdict delivery", func(t *testing.T) {
		// Mixed non-guest + guest routes on same stub -> no session button on non-guest topic card.
		b, fc, _, stub, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		guestRoute := RouteKey{Channel: "telegram", ChatID: -10099999, HasTopic: true, TopicID: 7}
		mf := b.Mappings().Clone()
		mf.Allowlist.GuestGroups = []int64{guestRoute.ChatID}
		b.SetMappings(mf)
		if _, ok := b.Routes.Claim(guestRoute, stub); !ok {
			t.Fatal("claim guest route failed")
		}
		stub.AddRoute(guestRoute)
		rawMixed := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-mixed", ToolName: "run this command",
			Input: json.RawMessage(`{"command":"git push","session-allow":"Allow for this thread"}`),
			Waits: true, AllowSession: true,
		})
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, rawMixed)
		if replies := fc.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("mixed guest+non-guest stub got session button: %+v", replies)
		} else if strings.Contains(replies[0].Text, "session-allow") {
			t.Fatalf("mixed route card leaked session-allow:\n%s", replies[0].Text)
		}

		// Waits=false must never render session button even with AllowSession=true.
		bNoWait, fcNoWait, _, stubNoWait, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		rawNoWait := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-nowait", ToolName: "Bash",
			Preview: "git push", Waits: false, AllowSession: true,
		})
		bNoWait.handlePermissionRequest(stubNoWait.ConnValue().(*ipc.Conn), stubNoWait, rawNoWait)
		if replies := fcNoWait.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("non-waiting prompt got session button: %+v", replies)
		}

		// RequestID of 52 bytes: perm:allow:<52> = 63 <= 64, perm:session:<52> = 65 > 64 -> session button omitted.
		bLong, fcLong, _, stubLong, _ := setupPermSessionBroker(t, ownerID, otherOpID, false)
		id52 := strings.Repeat("a", 52)
		rawLong := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: id52, ToolName: "run this command",
			Preview: "git push", Waits: true, AllowSession: true,
		})
		bLong.handlePermissionRequest(stubLong.ConnValue().(*ipc.Conn), stubLong, rawLong)
		if replies := fcLong.sendRepliesSnapshot(); len(replies) != 1 || len(replies[0].Buttons) != 1 {
			t.Fatalf("65-byte session callback data rendered session button: %+v", replies)
		}

		// Failed verdict delivery resets p.sent so the card stays live and accepts a retry.
		bFail, fcFail, routeFail, stubFail, cliFail := setupPermSessionBroker(t, ownerID, otherOpID, false)
		rawFail := mustMarshalJSON(t, ipc.PermissionReq{
			Op: ipc.OpPermissionRequest, RequestID: "req-fail-write", ToolName: "run this command",
			Preview: "git push", Waits: true, AllowSession: true,
		})
		bFail.handlePermissionRequest(stubFail.ConnValue().(*ipc.Conn), stubFail, rawFail)
		msgIDFail := permMessageID(bFail, "req-fail-write")
		_ = cliFail.Close() // force write error on first tap
		if handled := bFail.resolvePerm(routeFail, &c3types.CallbackEvent{
			CallbackID: "cb-fail-1",
			Data:       "perm:session:req-fail-write",
			MessageID:  msgIDFail,
			Actor:      c3types.Sender{UserID: ownerID},
		}); handled {
			t.Fatal("failed-delivery tap should return false so the card stays live")
		}
		if !bFail.Perms.has("req-fail-write") {
			t.Fatal("pending perm dropped after failed delivery")
		}
		bFail.Perms.mu.Lock()
		sentAfterFail := bFail.Perms.m["req-fail-write"].sent
		bFail.Perms.mu.Unlock()
		if sentAfterFail != "" {
			t.Fatalf("p.sent remained %q after failed verdict write", sentAfterFail)
		}
		// Reconnect stub on a fresh pipe and verify retry delivers allow_session.
		srv2, cli2 := net.Pipe()
		t.Cleanup(func() { _ = srv2.Close(); _ = cli2.Close() })
		stubFail.connMu.Lock()
		stubFail.Conn = ipc.NewConn(srv2)
		stubFail.connMu.Unlock()
		verdicts2 := permFrames(ipc.NewConn(cli2))
		if handled := bFail.resolvePerm(routeFail, &c3types.CallbackEvent{
			CallbackID: "cb-fail-2",
			Data:       "perm:session:req-fail-write",
			MessageID:  msgIDFail,
			Actor:      c3types.Sender{UserID: ownerID},
		}); !handled {
			t.Fatal("retry tap after reconnect not handled")
		}
		select {
		case v := <-verdicts2:
			if v.Behavior != "allow_session" {
				t.Fatalf("retry verdict = %+v, want allow_session", v)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for retry allow_session verdict")
		}
		_ = fcFail
	})

	t.Run("long card preserves session-allow and session-warning inline above file link", func(t *testing.T) {
		longCmd := strings.Repeat("x", 5000)
		req := ipc.PermissionReq{
			Op:           ipc.OpPermissionRequest,
			RequestID:    "req-long-sess",
			ToolName:     "run this command",
			Input:        json.RawMessage(`{"command":"` + longCmd + `","session-allow":"Always allow make","session-warning":"Applies to all make runs this session."}`),
			Preview:      "T3 says no more than this.",
			Waits:        true,
			AllowSession: true,
		}
		file, err := writePermInput(&req, "", "")
		if err != nil || len(file) == 0 {
			t.Fatalf("writePermInput: err=%v fileLen=%d", err, len(file))
		}
		if !strings.Contains(req.Preview, "session-allow:\n│ Always allow make") ||
			!strings.Contains(req.Preview, "session-warning:\n│ Applies to all make runs this session.") {
			t.Fatalf("long card summary missing session fields:\n%s", req.Preview)
		}
	})
}
