package broker

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

var allModes = []string{"approval-required", "auto-accept-edits", "auto"}

// modePage is the page "This thread" of a topic whose thread's mode can change, opened on the modes.
func modePage(t *testing.T, change func(*ipc.AgentStatus)) (x *sessionTest, card c3types.ReplyArgs, text, buttons string) {
	t.Helper()
	x, card, _ = threadsPage(t, func(s *ipc.AgentStatus) {
		s.Instance, s.Modes = "claude", allModes
		if change != nil {
			change(s)
		}
	})
	x.tap(card, t3ViewMode)
	return x, card, lastEdit(x.ch), x.lastButtons()
}

func TestThePageOffersTheModes(t *testing.T) {
	const full, auto, edits, supervised = "Full access =full", "Auto =auto", "Auto-accept edits =edits", "Supervised =supervised"
	for name, test := range map[string]struct {
		change  func(*ipc.AgentStatus)
		now     string
		buttons []string
	}{
		"Auto":                {nil, "Now: Auto.", []string{full, edits, supervised}},
		"full access to come": {func(s *ipc.AgentStatus) { s.KeepsFull = true }, "Now: Auto. Full access comes with your next message that finds the agent idle.", []string{auto, edits, supervised}},
		"full access":         {func(s *ipc.AgentStatus) { s.Mode, s.KeepsFull = "full-access", true }, "Now: Full access.", []string{auto, edits, supervised}},
		"full access from T3": {func(s *ipc.AgentStatus) { s.Mode = "full-access" },
			"Now: Full access. C3 takes it away before your next message goes in, unless the owner taps Full access here.", []string{full, auto, edits, supervised}},
		"an agent that asks only on Supervised": {func(s *ipc.AgentStatus) { s.Mode, s.Modes = "approval-required", allModes[:1] }, "Now: Supervised.", []string{full}},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, text, buttons := modePage(t, test.change)
			if now, _, _ := strings.Cut(text, "\n"); now != test.now {
				t.Errorf("it says %q", now)
			}
			if want := strings.Join(append(test.buttons, "‹ Back =this"), "|"); buttons != want {
				t.Errorf("it offers %s, want %s", buttons, want)
			}
		})
	}
	_, _, page := threadsPage(t, func(s *ipc.AgentStatus) { s.Modes = allModes })
	if got := t3Labels(page.Buttons); !strings.HasPrefix(got, "🔄 Restart the agent =restart|🔐 Permission mode: Auto =mode|") {
		t.Errorf("the page has %s", got)
	}
}

func TestOnlyTheOwnerGivesFullAccess(t *testing.T) {
	x, card, _, _ := modePage(t, nil)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(guestTestSecondOperator) })
	tapT3(x.Broker, card, t3PickFull, guestTestSecondOperator, 900)
	if answers := x.taps.answersSnapshot(); answers[len(answers)-1].Text != t3AnswerNotOwner {
		t.Errorf("another operator hears %q", answers[len(answers)-1].Text)
	}
	tapT3(x.Broker, card, t3PickFull, guestTestOwner, 901) // another message
	x.asksNothing(t)

	x.answer = func(ipc.T3Request) ipc.T3Answer {
		return ipc.T3Answer{Text: "Your next message starts with full access."}
	}
	x.tap(card, t3PickFull)
	x.waitForCard(t, "Your next message starts with full access.")
	if asked := <-x.requests; asked.Action != ipc.T3FullAccess || asked.Mode != "" || asked.Instance != "claude" || asked.ThreadID != "thread:1" ||
		asked.Chat != ipc.RouteID("telegram", guestTestGroup, topicPointer(t3TestTopic)) {
		t.Errorf("asked for %+v", asked)
	}
	if alert := x.tap(card, t3PickFull); alert != t3AnswerGone {
		t.Errorf("a second tap: %q", alert)
	}
	x.asksNothing(t)
}

func TestAnyOperatorChangesTheOtherModes(t *testing.T) {
	for choice, mode := range map[string]string{"auto": "auto", "edits": "auto-accept-edits", "supervised": "approval-required"} {
		x, card, _, _ := modePage(t, nil)
		x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedUser(guestTestSecondOperator) })
		x.answer = func(ipc.T3Request) ipc.T3Answer {
			return ipc.T3Answer{Err: "T3 changes that only when the thread is idle. Tap again then"}
		}
		tapT3(x.Broker, card, choice, guestTestSecondOperator, 900)
		x.waitForCard(t, "❌ Not changed: T3 changes that only when the thread is idle. Tap again then.")
		if asked := <-x.requests; asked.Action != ipc.T3SetMode || asked.Mode != mode || asked.Instance != "" {
			t.Errorf("%s asked for %+v", choice, asked)
		}
	}
}

// The choice can be sent without the button.
func TestFullAccessNeedsThePageAndAChatWithoutGuests(t *testing.T) {
	for name, make := range map[string]func() (*sessionTest, c3types.ReplyArgs){
		"a card whose page nobody opened": func() (*sessionTest, c3types.ReplyArgs) {
			x := newSessionTest(t)
			x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: 1, ConnID: 71, Thread: "thread:1"})
			return x, sendT3(t, x.Broker, x.ch)
		},
		"a page without a mode": func() (*sessionTest, c3types.ReplyArgs) { x, card, _ := threadsPage(t, nil); return x, card },
		"a chat with guests by now": func() (*sessionTest, c3types.ReplyArgs) {
			x, card, _, _ := modePage(t, nil)
			x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
			return x, card
		},
	} {
		t.Run(name, func(t *testing.T) {
			x, card := make()
			if alert := x.tap(card, t3PickFull); alert != t3AnswerGone {
				t.Errorf("answered with %q", alert)
			}
			x.asksNothing(t)
		})
	}

	x, card, _, _ := modePage(t, nil) // another thread has the chat since
	x.Routes.Release(t3TestTopic, 71)
	x.tap(card, t3PickFull)
	x.waitForCard(t, "⌛ No full access: the chat doesn't have this thread any more.")
	x.asksNothing(t)
}

func TestAGuestChatsCardHasNoFullAccess(t *testing.T) {
	x := newSessionTest(t)
	x.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestTestGroup) })
	x.Routes.Claim(t3TestTopic, &Stub{CLI: "t3", PID: 1, ConnID: 71, Thread: "thread:1"})
	x.answer = func(req ipc.T3Request) ipc.T3Answer {
		return ipc.T3Answer{Status: &ipc.AgentStatus{Title: "Fix", Mode: "auto", Instance: "claude", Modes: allModes}}
	}
	card := sendT3(t, x.Broker, x.ch)
	x.opens(t, card)
	x.tap(card, t3ViewMode)
	if got := x.lastButtons(); got != "Auto-accept edits =edits|Supervised =supervised|‹ Back =this" {
		t.Errorf("it offers %s", got)
	}
	if alert := x.tap(card, t3PickFull); alert != t3AnswerGone {
		t.Errorf("answered with %q", alert)
	}
	x.asksNothing(t)
}
