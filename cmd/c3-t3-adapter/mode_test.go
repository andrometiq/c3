package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// taps is a tap on the page's button, as the broker passes it on.
func (a *accessTest) taps(action, mode string) (said string) {
	a.Helper()
	answer, err := a.adapter.answer(a.Context(), ipc.T3Request{ID: "tap", Action: action, ThreadID: threadID, Chat: routeID(alpha()), Mode: mode, Instance: "claude"})
	if err != nil {
		return err.Error()
	}
	return answer.Text
}

func (a *accessTest) full(want string) {
	a.Helper()
	if said := a.taps(ipc.T3FullAccess, ""); said != want {
		a.Fatalf("the tap was answered with %q, want %q", said, want)
	}
}

func (a *accessTest) strict() (mode string) {
	m := a.member()
	m.locked(func() { mode = m.Strict })
	return mode
}

func TestFullAccessFromThePage(t *testing.T) {
	for _, driver := range append(agentDrivers, "acpRegistry") {
		for _, before := range []string{"approval-required", "auto-accept-edits", "auto"} {
			if before == "auto" && lowFor(driver) != "auto" { // C3 leaves no thread there
				continue
			}
			t.Run(driver+" "+before, func(t *testing.T) {
				a := withMode(t, driver, before)
				a.full(nextFullText)
				a.took() // nothing at the tap
				a.says("one")
				a.endTurn()
				a.says("two")
				a.took("full-access", "one", "two")
				a.began("one", "full-access")
				a.full(staysFullText)
				a.endTurn()
				a.guestSays("psst") // that ends it, and the thread is back where it was
				low := stricter(lowFor(driver), before)
				a.took("full-access", "one", "two", low, "psst")
				a.began("psst", low)
				a.endTurn()
				a.says("after")
				a.began("after", low)
				line := (&access{Mode: fullMode, Low: low}).line()
				a.told(line)
				if a.stage() != "" || a.strict() != "" {
					t.Errorf("left: %q and %q", a.stage(), a.strict())
				}
			})
		}
	}
}

func TestFullAccessFromThePageDuringATurn(t *testing.T) {
	for _, driver := range agentDrivers {
		a := withMode(t, driver, "auto")
		a.says("one")
		a.settled()
		a.full(laterFullText)
		a.says("/now two") // into the turn at work
		a.took("one", "two")
		a.endTurn()
		a.says("three")
		a.took("one", "two", "full-access", "three")
		a.began("one", "auto")
		a.began("three", "full-access")
	}
}

// What runs in the background can keep T3 from changing the mode. The message goes in, and the yes stands.
func TestFullAccessFromThePageThatT3Refuses(t *testing.T) {
	a := withMode(t, "claudeAgent", "auto")
	a.full(nextFullText)
	a.server.refuses(func(command map[string]any) error {
		if command["runtimeMode"] == "full-access" {
			return &t3.CallError{Reason: "Background work."}
		}
		return nil
	})
	a.says("one")
	a.endTurn()
	a.told("T3 doesn't give full access now: Background work. Your message went in on Auto.")
	a.began("one", "auto")
	a.server.refuses(nil)
	a.says("two")
	a.began("two", "full-access")
}

// A thread that got full access in T3 keeps it after the tap, and the chat isn't asked.
func TestFullAccessThatIsThereAlready(t *testing.T) {
	a := withMode(t, "codex", "full-access")
	a.full(staysFullText)
	a.says("one")
	a.took("one")
	a.told()
	a.endTurn()
	a.inT3("auto")
	a.says("two")
	a.took("one", "two")
	if a.stage() != "" {
		t.Error("the yes outlived a change in T3")
	}
}

func TestWhatEndsAYesFromThePageBeforeAMessage(t *testing.T) {
	setAgent := func(a *accessTest, instance string) {
		a.server.set(func() {
			a.server.providers = `{"instanceId":"claude","driver":"codex"},{"instanceId":"other","driver":"codex"}`
			a.server.add(fmt.Sprintf(`thread.metadata-updated {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":%q,"model":"small"}}`, threadID, instance))
		})
		a.settled()
	}
	for name, change := range map[string]func(*accessTest){
		"another mode in T3":     func(a *accessTest) { a.inT3("approval-required") },
		"another agent":          func(a *accessTest) { setAgent(a, "other") },
		"another agent and back": func(a *accessTest) { setAgent(a, "other"); setAgent(a, "claude") },
		"a guest":                func(a *accessTest) { a.guestSays("psst"); a.endTurn() },
		"a move":                 func(a *accessTest) { a.move(9) },
		"Auto on the page":       func(a *accessTest) { a.taps(ipc.T3SetMode, "auto") },
		"Supervised on the page": func(a *accessTest) { a.taps(ipc.T3SetMode, "approval-required") },
	} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "codex", "auto")
			a.full(nextFullText)
			change(a)
			a.says("one")
			if slices.Contains(a.server.steps(), "full-access") || a.stage() != "" {
				t.Errorf("T3 took %q, and the yes is %q", a.server.steps(a.words...), a.stage())
			}
		})
	}
}

// Neither a page's script nor a guest is the next message that brings full access, whoever tapped before.
func TestAPagesActDoesNotBringFullAccess(t *testing.T) {
	a := withBoard(t, "auto")
	a.full(nextFullText)
	a.push(ofPage(1, "zact"))
	a.endTurn()
	a.began("zact", "auto")
	a.says("fifth")
	a.endTurn()
	a.began("fifth", "full-access")
	a.push(ofPage(3, "third"))
	a.endTurn()
	a.began("third", "auto")
	a.took("zact", "full-access", "fifth", "auto", "third")
}

func TestAPagesActThatStillWaitsKeepsTheModeDown(t *testing.T) {
	a := withBoard(t, "auto")
	a.says("work")
	a.settled()
	a.full(laterFullText)
	a.pageSends("zact")
	settle()
	a.endTurn()
	eventually(t, "the act is in T3", func() bool { return slices.Contains(a.server.steps("zact"), "zact") })
	a.began("zact", "auto")
}

func TestFullAccessFromThePageOutlivesTheAdapter(t *testing.T) {
	a := withMode(t, "codex", "approval-required")
	a.full(nextFullText)
	a.adapter.stop()
	a.start()
	a.says("one")
	a.endTurn()
	a.began("one", "full-access")
	a.adapter.stop()
	a.start()
	a.guestSays("psst")
	a.began("psst", "approval-required")
}

func TestWhoGetsNoFullAccess(t *testing.T) {
	a := withMode(t, "codex", "auto")
	ask := func(change func(*ipc.T3Request)) string {
		request := ipc.T3Request{ID: "tap", Action: ipc.T3FullAccess, ThreadID: threadID, Chat: routeID(alpha()), Instance: "claude"}
		change(&request)
		if _, err := a.adapter.answer(t.Context(), request); err != nil {
			return err.Error()
		}
		return ""
	}
	for want, change := range map[error]func(*ipc.T3Request){
		errNotConnected: func(r *ipc.T3Request) { r.Chat = "telegram:-100:9" },
		errOtherAgent:   func(r *ipc.T3Request) { r.Instance = "other" },
		errNoSuchMode:   func(r *ipc.T3Request) { r.Action, r.Mode = ipc.T3SetMode, "full-access" },
	} {
		if got := ask(change); got != want.Error() {
			t.Errorf("%q, want %q", got, want)
		}
	}
	if got := ask(func(r *ipc.T3Request) { r.Instance = "" }); got != errOtherAgent.Error() {
		t.Errorf("a broker that doesn't say which agent: %q", got)
	}
	for _, word := range []string{ipc.FullAccessNever, "unknown"} {
		a.chat.set(func() { a.chat.access = word })
		if got := ask(func(*ipc.T3Request) {}); got != errNoFullAccess.Error() {
			t.Errorf("with the broker's word %q: %q", word, got)
		}
	}
	if a.stage() != "" {
		t.Error("a yes is there")
	}
	a.took()
}

func TestAModeFromThePage(t *testing.T) {
	for _, driver := range agentDrivers {
		a := withMode(t, driver, "auto")
		if said := a.taps(ipc.T3SetMode, "approval-required"); said != "Now: Supervised." {
			t.Errorf("%s: %q", driver, said)
		}
		if said := a.taps(ipc.T3SetMode, "auto-accept-edits"); said != "Now: Auto-accept edits." {
			t.Errorf("%s: %q", driver, said)
		}
		a.says("one")
		a.settled() // a tap that is ahead of that is for no turn yet
		want, steps := "Now: Auto."+turnGoesOn, []string{"approval-required", "auto-accept-edits", "one", "auto"}
		if driver != "codex" {
			want = errOnlyIdle.Error()
			steps = steps[:3]
		}
		if said := a.taps(ipc.T3SetMode, "auto"); said != want {
			t.Errorf("%s at work: %q", driver, said)
		}
		a.took(steps...)
	}
	a := withMode(t, "acpRegistry", "approval-required")
	for _, mode := range []string{"auto", "auto-accept-edits", "full-access", ""} {
		if said := a.taps(ipc.T3SetMode, mode); said != errNoSuchMode.Error() {
			t.Errorf("a registry agent on %q: %q", mode, said)
		}
	}
	a.took()
}

// Where T3 refuses a lower mode, nothing has changed, and the thread keeps what the owner gave it.
func TestALowerModeEndsTheYesOnceT3HasIt(t *testing.T) {
	a := withMode(t, "claudeAgent", "approval-required")
	a.full(nextFullText)
	a.says("one")
	a.settled()
	if said := a.taps(ipc.T3SetMode, "auto"); said != errOnlyIdle.Error() || a.stage() != accessKept {
		t.Errorf("at work: %q, and the yes is %q", said, a.stage())
	}
	a.endTurn()
	if said := a.taps(ipc.T3SetMode, "auto"); said != "Now: Auto." || a.stage() != "" || a.strict() != "" {
		t.Errorf("idle: %q, and the yes is %q", said, a.stage())
	}
	a.says("two")
	a.began("two", "auto")
	a.told()
}

func TestAModeWhoseAnswerIsLost(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.full(nextFullText)
	a.server.refuses(func(command map[string]any) error {
		if command["runtimeMode"] != nil {
			return t3.ErrLost
		}
		return nil
	})
	answer, err := a.adapter.answer(t.Context(), ipc.T3Request{ID: "tap", Action: ipc.T3SetMode, ThreadID: threadID, Chat: routeID(alpha()), Mode: "approval-required"})
	if err == nil || !answer.IsUnsure || errors.Is(err, t3.ErrLost) || a.stage() != "" {
		t.Errorf("%+v, %v, and the yes is %q", answer, err, a.stage())
	}
}

func TestTheStatusTellsTheModes(t *testing.T) {
	a := withMode(t, "codex", "auto")
	for _, isGiven := range []bool{false, true} {
		if isGiven {
			a.full(nextFullText)
		}
		if a.keepsFull("claude", "auto") != isGiven {
			t.Errorf("given %v, the page says otherwise", isGiven)
		}
	}
	if got := modesFor("codex"); strings.Join(got, " ") != "approval-required auto-accept-edits auto" {
		t.Errorf("Codex has %q", got)
	}
	for _, driver := range []string{"acpRegistry", unlisted} {
		if got := modesFor(driver); strings.Join(got, " ") != "approval-required" {
			t.Errorf("%s has %q", driver, got)
		}
	}
}

const twoAgents = `{"instanceId":"claude","driver":%q,"models":[{"slug":"small","name":"Small"}]},{"instanceId":"other","displayName":"Other","driver":%q,"enabled":true,"status":"ready","models":[{"slug":"m","name":"Big"}]}`

// getsOther gives the thread another agent in T3, which leaves its mode.
func (a *accessTest) getsOther() {
	a.server.add(`thread.metadata-updated {"id":"thread:1","runtimeMode":` + quoted(a.server.mode) + `,"modelSelection":{"instanceId":"other","model":"m"}}`)
}

// T3 answers /model before its event reaches C3, and a message can come in between.
func TestAnotherAgentGetsNoFullAccessBeforeT3sEvent(t *testing.T) {
	for _, stage := range []string{accessWanted, accessKept} {
		t.Run(stage, func(t *testing.T) {
			a := withMode(t, "codex", "approval-required")
			a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
			a.full(nextFullText)
			if stage == accessKept {
				a.says("one")
				a.endTurn()
			}
			a.server.set(func() {
				a.server.after = func(command map[string]any) error {
					if command["type"] == "thread.model-selection.set" {
						a.server.hidden = len(a.server.events) // what comes now is on its way
						a.getsOther()
					}
					return nil
				}
			})
			a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
			a.chat.push(message(100, "/model"))
			eventually(t, "the switch", func() bool { return slices.Contains(a.chat.received(), "This thread now uses Big (Other).") })
			go func() { time.Sleep(300 * time.Millisecond); a.server.set(func() { a.server.hidden = 0 }) }()
			a.says("two")
			a.began("two", "approval-required")
			if a.stage() == accessKept || a.stage() == accessWanted {
				t.Errorf("the yes is %q", a.stage())
			}
		})
	}
}

func TestInATrustedChatFullAccessStaysWithAnotherAgent(t *testing.T) {
	a := withMode(t, "codex", "approval-required")
	a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
	a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
	a.full(nextFullText)
	a.says("one")
	a.endTurn()
	a.server.set(a.getsOther)
	a.settled()
	a.says("two")
	a.took(fullMode, "one", "two")
}

// The mode at the tap comes back also with an agent that asks on Auto, though the one at the tap doesn't.
func TestTheModeAtTheTapComesBackWithAnotherAgent(t *testing.T) {
	a := withMode(t, "acpRegistry", "approval-required")
	a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "acpRegistry", "codex") })
	a.full(nextFullText)
	a.says("one")
	a.endTurn()
	a.server.set(a.getsOther)
	a.settled()
	a.says("two")
	a.began("one", fullMode)
	a.began("two", "approval-required")
}

func TestTheModeAtTheTapComesBackInAnotherChatLater(t *testing.T) {
	a := withMode(t, "codex", "approval-required")
	a.full(nextFullText)
	a.says("one")
	a.endTurn()
	a.server.set(func() { a.server.projection = "away" })
	answer, _ := a.adapter.asks(t, ipc.T3LetGo, "")
	if _, problem := a.adapter.asks(t, ipc.T3LetGo, answer.Asked); problem != "" {
		t.Fatal(problem)
	}
	m := a.member()
	m.locked(func() { m.lastUsed = time.Now().Add(-2 * time.Hour) })
	eventually(t, "C3 no longer serves it", func() bool { a.adapter.mu.Lock(); defer a.adapter.mu.Unlock(); return len(a.adapter.members) == 0 })
	a.adapter.store.Lock()
	a.adapter.store.threads[threadID].LeftAt = time.Now().Add(-2 * keptAlone)
	err := a.adapter.store.save()
	a.adapter.store.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	a.server.set(func() { a.server.projection = "" })
	a.move(9)
	a.says("two")
	a.began("two", "approval-required")
}

// keepsFull is what the page says of the owner's yes, when T3 has the thread with that agent and mode.
func (a *accessTest) keepsFull(agent, mode string) bool {
	a.Helper()
	a.server.set(func() {
		a.server.projection = fmt.Sprintf(`{"thread":{"id":%q,"runtimeMode":%q,"modelSelection":{"instanceId":%q,"model":"m"}}}`, threadID, mode, agent)
	})
	answer, err := a.adapter.answer(a.Context(), ipc.T3Request{Action: ipc.T3Status, ThreadID: threadID})
	if err != nil || answer.Status.Mode != mode || answer.Status.Instance != agent {
		a.Fatalf("the status: %+v, %v", answer.Status, err)
	}
	return answer.Status.KeepsFull
}

// The page goes by what T3 shows, also before its events are here.
func TestThePageAfterAChangeInT3(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.full(nextFullText)
	a.says("one")
	a.endTurn()
	for _, test := range []struct {
		agent, mode string
		keeps       bool
	}{{"claude", fullMode, true}, {"claude", "approval-required", false}, {"claude", "auto", false}} {
		if a.keepsFull(test.agent, test.mode) != test.keeps {
			t.Errorf("wrong for %+v", test)
		}
	}
	a.inT3("approval-required")
	if a.keepsFull("claude", "approval-required") {
		t.Error("it promises full access after a change in T3")
	}
}

// A yes ends with any change of the agent, also one that was over before C3 looked, and also the one under keepButton.
func TestAnotherAgentEndsEveryYes(t *testing.T) {
	const other = `thread.provider-switched {"id":"thread:1","runtimeMode":"full-access","modelSelection":{"instanceId":"other","model":"m"}}`
	back := strings.Replace(other, `"other"`, `"claude"`, 1)
	for name, change := range map[string]func(*accessTest){
		"for good": func(a *accessTest) { a.server.set(func() { a.server.add(other) }); a.settled() },
		"and back while the broker is asked": func(a *accessTest) {
			a.chat.set(func() { a.chat.onAccess = func() { a.server.set(func() { a.server.add(other, back) }); a.settled() } })
		},
		"while C3 was away": func(a *accessTest) {
			a.adapter.stop()
			a.server.set(func() { a.server.add(other) })
			a.start()
		},
	} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "codex", "full-access")
			a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
			a.kept()
			change(a)
			a.says("third")
			a.began("third", "auto")
			if a.stage() != "asked" {
				t.Errorf("the yes is %q", a.stage())
			}
		})
	}
}

// Full access that never came gives the next agent nothing, whatever the chat's place on the owner's list.
func TestAYesThatRaisedNothingIsNothingForAnotherAgent(t *testing.T) {
	a := withBoard(t, "auto")
	a.chat.set(func() { a.chat.access = ipc.FullAccessKeep })
	a.full(nextFullText)
	a.server.set(func() {
		a.server.providers = fmt.Sprintf(twoAgents, "codex", "acpRegistry")
		a.server.after = func(command map[string]any) error {
			if command["type"] == "thread.model-selection.set" {
				a.getsOther()
			}
			return nil
		}
	})
	a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
	a.chat.push(message(100, "/model"))
	eventually(t, "a word without a button", func() bool { return slices.Contains(a.chat.received(), nowSupervisedText) })
	a.push(ofPage(1, "zact"))
	a.endTurn()
	a.says("two")
	a.began("two", "approval-required")
	if a.stage() != "" {
		t.Errorf("the yes is %q", a.stage())
	}
}

// /model waits for a message that is on its way in, but not for long.
func TestTheModelStaysWhileAMessageGoesIn(t *testing.T) {
	shortly(t)
	a := withMode(t, "codex", "approval-required")
	a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
	a.chat.set(func() {
		a.chat.taps = []string{otherAgent, "Other", "Big"}
		a.chat.beforeTap = func() {
			if len(a.chat.taps) == 1 {
				a.member().handing.Lock()
			}
		}
	})
	a.chat.push(message(100, "/model"))
	eventually(t, "a word on it", func() bool {
		return slices.Contains(a.chat.received(), "A message is on its way to the agent just now; try again in a moment.")
	})
	a.member().handing.Unlock()
	a.took()
}

func TestAModeForAnAgentThatChangesMeanwhile(t *testing.T) {
	a := withMode(t, "codex", "approval-required")
	a.server.set(func() {
		a.server.providers, a.server.slowness = fmt.Sprintf(twoAgents, "codex", "acpRegistry"), 200*time.Millisecond
	})
	go func() { time.Sleep(60 * time.Millisecond); a.server.set(a.getsOther) }()
	if said := a.taps(ipc.T3SetMode, "auto"); said != errOtherAgent.Error() {
		t.Errorf("answered with %q", said)
	}
	a.took()
}

func TestNoFullAccessWhereAGuestWrote(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.guestSays("psst")
	a.full(errNoFullAccess.Error())
}

// The mode at the tap counts only while full access is on or promised. Later full access from T3 goes to Auto.
func TestTheModeAtTheTapIsForgotten(t *testing.T) {
	for name, end := range map[string]func(*accessTest){
		"after a guest": func(a *accessTest) { a.says("one"); a.endTurn(); a.guestSays("psst"); a.endTurn() },
		"with the question open": func(a *accessTest) {
			a.says("one")
			a.endTurn()
			a.server.set(a.getsOther)
			a.settled()
			a.says("two")
			a.endTurn()
			if a.stage() != "asked" {
				a.Errorf("the yes is %q", a.stage())
			}
		},
		"let go before a raise": func(a *accessTest) { a.member().setRoute(nil, nil); a.move(9) },
	} {
		t.Run(name, func(t *testing.T) {
			a := withMode(t, "codex", "approval-required")
			a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
			a.full(nextFullText)
			end(a)
			if a.strict() != "" {
				t.Errorf("C3 still has %q", a.strict())
			}
			a.inT3(fullMode)
			a.says("later")
			a.began("later", "auto")
		})
	}
	if got := stricter("approval-required", "a mode of a later T3"); got != "approval-required" {
		t.Errorf("a mode that C3 doesn't know gives %q", got)
	}
}

// T3 changes the agent, but its answer to /model doesn't come (ErrSilent: the stream goes on), and its event is late.
// The next message must not run the new agent with the yes for the old one.
func TestAYesEndsWithASwitchWhoseAnswerIsLost(t *testing.T) {
	for _, stage := range []string{accessWanted, accessKept} {
		t.Run(stage, func(t *testing.T) {
			a := withMode(t, "codex", "approval-required")
			a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "codex") })
			a.full(nextFullText)
			if stage == accessKept {
				a.says("one")
				a.endTurn()
			}
			a.server.set(func() {
				a.server.after = func(command map[string]any) error {
					if command["type"] == "thread.model-selection.set" {
						a.server.hidden = len(a.server.events)
						a.getsOther()
						return t3.ErrSilent
					}
					return nil
				}
			})
			a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
			a.chat.push(message(100, "/model"))
			eventually(t, "the word on it", func() bool {
				return slices.Contains(a.chat.received(), "T3 can't be reached; look there whether the model changed.")
			})
			go func() { time.Sleep(300 * time.Millisecond); a.server.set(func() { a.server.hidden = 0 }) }()
			a.says("two")
			a.began("two", "approval-required")
		})
	}
}

// /model to an agent that asks only on Supervised: C3 lowers first, then T3 refuses the switch. The owner can still tap.
func TestFullAccessAfterARefusedSwitch(t *testing.T) {
	a := withMode(t, "codex", "auto")
	a.server.set(func() { a.server.providers = fmt.Sprintf(twoAgents, "codex", "acpRegistry") })
	a.server.refuses(func(command map[string]any) error {
		if command["type"] == "thread.model-selection.set" {
			return &t3.CallError{Reason: "Not now."}
		}
		return nil
	})
	a.chat.set(func() { a.chat.sent, a.chat.taps = nil, []string{otherAgent, "Other", "Big"} })
	a.chat.push(message(100, "/model"))
	eventually(t, "the word on it", func() bool {
		return slices.Contains(a.chat.received(), "C3 had set this thread to Supervised for that agent, and it still is.")
	})
	a.server.refuses(nil)
	settle()
	if said := a.taps("full_access", ""); said != nextFullText {
		t.Errorf("the owner's tap is answered with %q", said)
	}
}
