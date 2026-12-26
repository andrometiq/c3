package broker

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

// The page "This thread" of /t3's card, and what it can do to the thread that has the chat.

const (
	t3ViewThis  = "this"
	t3ViewAsked = "asked" // the question before an act that would cut something off

	t3PickRestart = "restart"
	t3PickLetGo   = "letgo"
	t3PickArchive = "archive"
	t3PickReturn  = "return" // from the archive
	t3PickAnyway  = "anyway" // yes to that question
)

// t3Act is something that a tap does to the thread. The adapter looks right before whether it cuts anything off.
type t3Act struct {
	action string // for the adapter
	now    string // while it goes on
	not    string // it failed
	anyway string // the button to do it after all
}

var t3Acts = map[string]t3Act{
	t3PickRestart: {ipc.T3Restart, "Restarting…", "Not restarted", "Restart anyway"},
	t3PickLetGo:   {ipc.T3LetGo, "Letting go…", "Not let go", "Let go anyway"},
	t3PickArchive: {ipc.T3Archive, "Archiving…", "Not archived", "Archive it"},
	t3PickReturn:  {ipc.T3Unarchive, "Bringing it back…", "Not brought back", ""},
}

type t3Question struct{ act, text, asked string }

// t3Page is what the page shows, as it was when somebody opened it.
type t3Page struct {
	status  *ipc.AgentStatus // nil: T3 didn't tell
	problem string           // and why
	waiting int              // the messages in C3's queue for the chat
}

func (c *t3Card) pageView(add func(label, choice string)) string {
	var lines []string
	line := func(parts ...string) {
		if text := joined(parts...); text != "" {
			lines = append(lines, text)
		}
	}
	if agent := c.page.status; agent == nil {
		line("C3 can't tell how the thread is: " + c.page.problem)
	} else {
		folder, since := "", ""
		if agent.Folder != "" {
			folder = filepath.Base(agent.Folder)
		}
		if !agent.Since.IsZero() {
			since = " since " + statusClock(agent.Since)
		}
		line("“"+t3Title(ipc.T3Thread{Title: agent.Title}, 80)+"”", folder)
		line(agent.Agent, modelName(agent.Model), agent.Effort)
		state := ""
		if agent.State != "" { // a new thread has none
			state = stateSign(agent.State, agent.NeedsUser) + agent.State + since
		}
		line(state, modeWords[agent.Mode])
		var running []string
		for _, work := range agent.Work {
			running = append(running, t3Title(ipc.T3Thread{Title: work.Title}, 60))
		}
		if len(running) > 0 {
			line("Still running: " + strings.Join(running[:min(len(running), 5)], ", "))
		}
		if agent.HasOldTools {
			line(oldToolsLine(agent))
		}
	}
	if c.page.waiting > 0 {
		line(messagesWait(c.page.waiting) + " for it.")
	}
	if agent := c.page.status; agent != nil && agent.CanRestart {
		add("🔄 Restart the agent", t3PickRestart)
	}
	if c.about == "" {
		add("🔌 Let go of this chat", t3PickLetGo)
	} else {
		add("🔌 Let go of that chat", t3PickLetGo)
	}
	if agent := c.page.status; agent != nil && agent.State == ipc.T3IsArchived {
		add("🗄 Bring it back", t3PickReturn)
	} else if agent != nil {
		add("🗄 Archive", t3PickArchive)
	}
	add("‹ Back", t3ViewStart)
	return strings.Join(lines, "\n")
}

func messagesWait(count int) string {
	if count == 1 {
		return "1 message waits"
	}
	return fmt.Sprintf("%d messages wait", count)
}

// oldToolsLine is about an agent that began before C3 was updated. Codex has one process for all its threads.
func oldToolsLine(agent *ipc.AgentStatus) string {
	if agent.CanRestart {
		return "C3's tools in this agent: older. A restart brings the new ones."
	}
	return "C3's tools in this agent: older. The new ones come once no " + agent.Agent + " thread has worked for 10 minutes."
}

// showT3Page makes the page and puts it on the card, if that still shows what it did at the tap.
func (b *Broker) showT3Page(card *t3Card, id string, shown int) {
	defer recoverGoroutine("broker.showT3Page")
	page := &t3Page{}
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Status, ThreadID: card.thread})
	if page.status = answer.Status; err != nil {
		page.status, page.problem = nil, err.Error()
	} else if page.status == nil {
		page.problem = "T3 told nothing"
	}
	if queued, err := b.statusSnapshot(card.target); err == nil {
		page.waiting = queued.Pending
	}
	card.mu.Lock()
	defer card.mu.Unlock()
	if b.t3CardOf(id) != card || card.shown != shown {
		return
	}
	card.page = page
	text, buttons := card.view(id, t3ViewThis, time.Now())
	b.editT3Card(card, text, buttons)
}

// actOnT3 has the adapter do something to the thread that has the card's chat. agreed is the question that the operator
// said yes to, if one was asked.
func (b *Broker) actOnT3(card *t3Card, act, agreed string) {
	defer recoverGoroutine("broker.actOnT3")
	doing := t3Acts[act]
	holder, isHeld := b.Routes.Holder(card.target)
	if !isHeld || holder.CLI != "t3" || holder.Thread != card.thread {
		b.endT3Card(card, "⌛ "+doing.not+": the chat doesn't have this thread any more. Send /t3 again.")
		return
	}
	b.endT3Card(card, doing.now)
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: doing.action, ThreadID: card.thread, Agreed: agreed, Open: b.inTerminals(),
		Chat: ipc.RouteID(card.target.Channel, card.target.ChatID, topicPointer(card.target))})
	text := answer.Text
	switch {
	case errors.Is(err, errT3Slow) || errors.Is(err, errT3Left) || answer.IsUnsure:
		text = "❔ " + err.Error() + ". C3 doesn't know whether it worked; send /t3 to look."
	case err != nil:
		text = "❌ " + doing.not + ": " + sentenceOf(err)
	case answer.IsQuestion:
		b.askAgainT3(card, t3ViewAsked, func() { card.asked = t3Question{act, answer.Text, answer.Asked} })
		return
	case act == t3PickLetGo:
		if queued, err := b.statusSnapshot(card.target); err == nil && queued.Pending > 0 {
			text += "\n" + messagesWait(queued.Pending) + " in the chat, for whoever gets it next."
		}
	}
	b.endT3Card(card, text)
}
