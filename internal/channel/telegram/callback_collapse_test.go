package telegram

import (
	"testing"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/channel"
)

// genericTapWithKeyboard builds an accessible-message callback carrying `data`,
// whose source message shows a two-option inline keyboard — the shape of a
// hand-rolled reply(buttons=…) choice prompt.
func genericTapWithKeyboard(id, data string) *gotgbot.CallbackQuery {
	return &gotgbot.CallbackQuery{
		Id:   id,
		From: gotgbot.User{Id: 7},
		Data: data,
		Message: &gotgbot.Message{
			MessageId: 300,
			Chat:      gotgbot.Chat{Id: -100},
			ReplyMarkup: &gotgbot.InlineKeyboardMarkup{
				InlineKeyboard: [][]gotgbot.InlineKeyboardButton{
					{{Text: "A · Disable", CallbackData: "choice:a"}},
					{{Text: "B · Live", CallbackData: "choice:b"}},
				},
			},
		},
	}
}

// collapsedButtons flattens the InlineKeyboardMarkup passed to an
// editMessageReplyMarkup call (gotgbot stores the raw struct in the param map).
func collapsedButtons(t *testing.T, call recordedCall) []gotgbot.InlineKeyboardButton {
	t.Helper()
	mk, ok := call.params["reply_markup"].(gotgbot.InlineKeyboardMarkup)
	if !ok {
		t.Fatalf("reply_markup param must be an InlineKeyboardMarkup; got %T", call.params["reply_markup"])
	}
	var btns []gotgbot.InlineKeyboardButton
	for _, row := range mk.InlineKeyboard {
		btns = append(btns, row...)
	}
	return btns
}

// TestDispatchCallback_GenericTap_CollapsesKeyboard pins the 2026-07-12 live-bug
// fix: a hand-rolled reply-button tap must collapse the keyboard to a single inert
// "✓ <label>" indicator (so it can't be pressed again and the message records the
// choice) AND still auto-ack + surface the event. Before the fix the keyboard
// stayed live — pressable repeatedly, never showing the selection.
func TestDispatchCallback_GenericTap_CollapsesKeyboard(t *testing.T) {
	h := &fakeHost{decision: channel.GateInboundAllow}
	rc := &recordingBotClient{}
	c := makeChannelWithBot(h, rc)

	c.dispatchCallback(9, genericTapWithKeyboard("cb-choice", "choice:a"))
	if h.emitCount() == 1 && h.emitted[0].Event.Callback.Label != "A · Disable" {
		t.Fatalf("callback label = %q", h.emitted[0].Event.Callback.Label)
	}

	if h.emitCount() != 1 {
		t.Fatalf("a generic callback must still emit; got %d", h.emitCount())
	}
	if got := len(rc.callsFor("answerCallbackQuery")); got != 1 {
		t.Fatalf("a generic callback must be auto-acked once; got %d", got)
	}
	edits := rc.callsFor("editMessageReplyMarkup")
	if len(edits) != 1 {
		t.Fatalf("a generic tap must collapse the keyboard exactly once; got %d edits", len(edits))
	}
	btns := collapsedButtons(t, edits[0])
	if len(btns) != 1 {
		t.Fatalf("collapsed keyboard must have exactly one button; got %d", len(btns))
	}
	if btns[0].Text != "✓ A · Disable" {
		t.Errorf("collapsed button label = %q, want the tapped option %q", btns[0].Text, "✓ A · Disable")
	}
	if btns[0].CallbackData != callbackChosenData {
		t.Errorf("collapsed button data = %q, want the inert indicator %q", btns[0].CallbackData, callbackChosenData)
	}
}

// TestDispatchCallback_AskTap_DoesNotCollapse: an "ask:" tap must NOT be collapsed
// by the generic path — the ask flow owns that keyboard (single-select clears it,
// multi-select toggles it live). It still emits (the broker resolves it).
func TestDispatchCallback_AskTap_DoesNotCollapse(t *testing.T) {
	h := &fakeHost{decision: channel.GateInboundAllow}
	rc := &recordingBotClient{}
	c := makeChannelWithBot(h, rc)

	c.dispatchCallback(9, genericTapWithKeyboard("cb-ask", "ask:abcde:0"))

	if h.emitCount() != 1 {
		t.Fatalf("an ask tap must still emit (broker resolves it); got %d", h.emitCount())
	}
	if got := len(rc.callsFor("editMessageReplyMarkup")); got != 0 {
		t.Fatalf("an ask tap must NOT be collapsed by the channel; got %d edits", got)
	}
}

// TestDispatchCallback_ChosenIndicator_Inert: a tap on the collapsed indicator
// button is a no-op — bare-acked to clear the spinner, never re-collapsed, never
// surfaced as an event. This is what ends the "keep pressing it" behavior.
func TestDispatchCallback_ChosenIndicator_Inert(t *testing.T) {
	h := &fakeHost{decision: channel.GateInboundAllow}
	rc := &recordingBotClient{}
	c := makeChannelWithBot(h, rc)

	c.dispatchCallback(9, genericTapWithKeyboard("cb-inert", callbackChosenData))

	if h.emitCount() != 0 {
		t.Fatalf("a tap on the inert indicator must NOT emit; got %d", h.emitCount())
	}
	if got := len(rc.callsFor("editMessageReplyMarkup")); got != 0 {
		t.Fatalf("the inert indicator must not re-collapse; got %d edits", got)
	}
	if got := len(rc.callsFor("answerCallbackQuery")); got != 1 {
		t.Fatalf("the inert indicator must still be acked once (clear the spinner); got %d", got)
	}
}

// A tap the gate refuses (a guest's) must not look taken: no "✅ Received", the
// buttons stay, and nothing reaches the broker.
func TestGuestTapIsRefusedBeforeToastAndCollapse(t *testing.T) {
	for _, data := range []string{"choice:a", "ask:abcde:0"} {
		h := &fakeHost{decision: channel.GateInboundDrop}
		rc := &recordingBotClient{}
		makeChannelWithBot(h, rc).dispatchCallback(9, genericTapWithKeyboard("cb-guest", data))

		if h.emitCount() != 0 || len(rc.callsFor("editMessageReplyMarkup")) != 0 {
			t.Fatalf("%s: emitted %d, collapsed %d times", data, h.emitCount(), len(rc.callsFor("editMessageReplyMarkup")))
		}
		answers := rc.callsFor("answerCallbackQuery")
		if len(answers) != 1 || answers[0].params["text"] != callbackOwnerOnlyText || answers[0].params["show_alert"] != true {
			t.Fatalf("%s: answers = %+v, want one alert", data, answers)
		}
	}
}

// The broker has no room for a Yes, and then takes the person's No. A Yes that came
// again by itself after that would be their last word.
func TestARefusedTapIsSaidAndDoesNotComeAgain(t *testing.T) {
	h := &fakeHost{decision: channel.GateInboundAllow, emitDrops: true}
	rc := &recordingBotClient{}
	c := makeChannelWithBot(h, rc)
	c.offTrk = newOffsetTracker(9)
	c.offTrk.Register(10)
	c.offTrk.Register(11)

	c.dispatchUpdate(&gotgbot.Update{UpdateId: 10, CallbackQuery: genericTapWithKeyboard("cb-yes", "choice:a")}, nil)
	answers := rc.callsFor("answerCallbackQuery")
	if len(answers) != 1 || answers[0].params["text"] != callbackNotTakenText || answers[0].params["show_alert"] != true {
		t.Fatalf("answers: %+v", answers)
	}
	if n := len(rc.callsFor("editMessageReplyMarkup")); n != 0 {
		t.Fatal("the buttons are gone")
	}
	if got := c.offTrk.Committed(); got != 10 {
		t.Fatalf("Telegram sends it again: the offset is %d", got)
	}

	h.emitDrops = false
	c.dispatchUpdate(&gotgbot.Update{UpdateId: 11, CallbackQuery: genericTapWithKeyboard("cb-no", "choice:b")}, nil)
	edits := rc.callsFor("editMessageReplyMarkup")
	if got := c.offTrk.Committed(); got != 11 || len(edits) != 1 || collapsedButtons(t, edits[0])[0].Text != "✓ B · Live" {
		t.Fatalf("offset %d, edits %+v", got, edits)
	}
}
