package broker

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	t3ViewCommands = "cmds" // all of them, with a number one of the lists
	t3ViewCommand  = "cmd-" // these three with a command's number
	t3PickRun      = "run-"
	t3PickWake     = "wake-" // wakes the thread and shows the command again
	commandsShown  = 20      // as buttons
)

var (
	brokerCommands = []string{"sleep", "wake", "status", "watch", "queue", "drain", "t3", "commands"} // that runCommand takes
	readable       = regexp.MustCompile(`^[/$][A-Za-z][\w:-]{0,99}$`)                                 // for an adapter, and between backticks
)

// commandList is what the agent of a chat's thread takes. It stays as it is while a card has it, so that a number means
// the same command on all of the card's views.
type commandList struct {
	agent  *ipc.AgentStatus // only title, name and instance
	all    []ipc.AgentCommand
	groups map[string][]int // by the word before ":", and what a search found
	labels []string         // of the groups, in their order on the card
	intro  string           // of the first view
	shown  string           // the last list on the card
	offer  commandOffer
}

// commandOffer is what the card of one command says of now, and its button.
type commandOffer struct{ line, label, pick string }

// postCommands sends the card for /commands, which begins with what a query finds if there is one.
func (b *Broker) postCommands(target RouteKey, query string) error {
	holder, isHeld := b.Routes.Holder(target)
	if !isHeld || holder.Thread == "" || !holder.IsAlive() {
		return errors.New("/commands lists what the agent of a T3 thread can do, and this chat has no thread. Send /t3 to connect one.")
	}
	chat, about, ok := b.promptChat(target)
	if !ok {
		return errNoOwner
	}
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Commands, ThreadID: holder.Thread})
	if err != nil || answer.Status == nil {
		return fmt.Errorf("The commands can't be listed: %w", cmp.Or(err, errT3Left))
	}
	card := &t3Card{target: target, about: inText(about), chat: chat, expireAt: time.Now().Add(PairTTL), thread: holder.Thread,
		commands: newCommandList(answer, strings.ToLower(strings.TrimLeft(query, "/$"))), markup: c3types.MarkupMarkdown}
	return b.showT3Card(card, func(id string) (string, [][]c3types.Button) { return card.view(id, card.commands.shown, time.Now()) })
}

func newCommandList(answer ipc.T3Answer, query string) *commandList {
	l, own := &commandList{agent: answer.Status, shown: t3ViewCommands, groups: map[string][]int{}}, slices.Concat(answer.Own, brokerCommands)
	isOwn := func(one ipc.AgentCommand) bool {
		return one.Name != "" && one.Name[0] == '/' && slices.Contains(own, strings.ToLower(one.Name[1:]))
	}
	others := slices.DeleteFunc(slices.Clone(answer.Commands), isOwn)
	l.all = slices.DeleteFunc(slices.Clone(others), func(one ipc.AgentCommand) bool { return !readable.MatchString(one.Name) })
	slices.SortFunc(l.all, func(a, b ipc.AgentCommand) int { return cmp.Compare(a.Name[1:], b.Name[1:]) })
	agent, names, cut, found := shortened(l.agent.Agent, t3NameLength), "", 0, []int(nil)
	for at, command := range l.all {
		if len(names) < 2500 { // of the 4096 characters of a message
			names += " " + inCode(command.Name)
		} else {
			cut++
		}
		if strings.Contains(strings.ToLower(command.Name), query) {
			found = append(found, at)
		}
		label := agent
		if group, _, isIn := strings.Cut(command.Name[1:], ":"); isIn {
			label = group
		}
		l.groups[label] = append(l.groups[label], at)
	}
	l.labels = slices.SortedFunc(maps.Keys(l.groups), func(a, b string) int {
		return cmp.Or(len(l.groups[b])-len(l.groups[a]), cmp.Compare(a, b))
	})
	if query != "" {
		label := "With “" + shortened(query, t3NameLength) + "” in the name"
		l.shown += strconv.Itoa(len(l.labels))
		l.labels, l.groups[label] = append(l.labels, label), found
	}
	if cut > 0 {
		names += fmt.Sprintf(" and %d more", cut)
	}
	l.intro = fmt.Sprintf("C3's own: `/%s`\n> %s's %d:%s||\nType `/commands rev` to find one, or tap a group.", strings.Join(own, "` `/"), inText(agent), len(l.all), names)
	if len(l.labels) > commandsShown {
		l.intro += fmt.Sprintf(" %d more groups have no button here.", len(l.labels)-commandsShown)
	}
	if leftOut := len(others) - len(l.all); leftOut > 0 {
		l.intro += fmt.Sprintf(" Left out, as C3 can't read the name: %d.", leftOut)
	}
	return l
}

// commandOf reads a choice about one command.
func (c *t3Card) commandOf(choice string) (kind string, at int) {
	end := strings.Index(choice, "-") + 1
	at, err := strconv.Atoi(choice[end:])
	if err != nil || c.commands == nil || at < 0 || at >= len(c.commands.all) {
		return "", 0
	}
	return choice[:end], at
}

// commandsView is a view of the commands in Markdown, or "" if it is none.
func (c *t3Card) commandsView(name string, add func(label, choice string)) string {
	l := c.commands
	inHint := func(words string) string { return inCode(strings.ReplaceAll(words, ">", "›")) } // inCode does it for "<"
	if kind, at := c.commandOf(name); kind == t3ViewCommand {
		text := "⌨️ " + inCode(l.all[at].Name)
		for i, words := range []string{l.all[at].Description, l.all[at].Hint} { // from outside, hence the bar
			if words = shortened(permLine(strings.Join(strings.Fields(words), " ")), 700); words != "" {
				text += "\n│ " + []func(string) string{inText, inHint}[i](words)
			}
		}
		text += "\nWith words: tap `" + l.all[at].Name + " ` to copy it, paste, add them, send."
		if c.about != "" {
			text += "\nThis line and the answer go to " + strings.TrimPrefix(c.about, "Session in ") + "."
		}
		if l.offer.pick != "" {
			add(l.offer.label, l.offer.pick+strconv.Itoa(at))
		}
		add("‹ Back", l.shown)
		return strings.TrimSpace(text + "\n" + l.offer.line)
	}
	number, isList := strings.CutPrefix(name, t3ViewCommands)
	at, err := strconv.Atoi(number)
	if l == nil || !isList || number != "" && (err != nil || at < 0 || at >= len(l.labels)) {
		return ""
	}
	l.shown = name
	text := "⌨️ **Commands** · “" + inText(t3Title(ipc.T3Thread{Title: l.agent.Title}, t3NameLength)) + "”\n"
	if number == "" {
		for i, label := range l.labels[:min(len(l.labels), commandsShown)] {
			add(fmt.Sprintf("%s · %d", label, len(l.groups[label])), t3ViewCommands+strconv.Itoa(i))
		}
		return text + l.intro
	}
	has := l.groups[l.labels[at]]
	text += fmt.Sprintf("%s · %d", inText(l.labels[at]), len(has))
	for _, command := range has[:min(len(has), commandsShown)] {
		add(l.all[command].Name, t3ViewCommand+strconv.Itoa(command))
	}
	if len(has) > commandsShown {
		text += fmt.Sprintf("\n%d more: send `/commands` with more of the name.", len(has)-commandsShown)
	}
	add("‹ All commands", t3ViewCommands)
	return text
}

// threadOf is the session that has the card's chat, if it is still the thread that the card is for.
func (b *Broker) threadOf(card *t3Card) *Stub {
	if holder, isHeld := b.Routes.Holder(card.target); isHeld && holder.Thread == card.thread {
		return holder
	}
	return nil
}

// offerNow says what Run would meet now.
func (b *Broker) offerNow(card *t3Card, at int) commandOffer {
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Status, ThreadID: card.thread})
	holder := b.threadOf(card) // the answer can take long
	switch status := answer.Status; {
	case holder != nil && b.isAsleepByNow(holder, false):
		return commandOffer{"😴 The thread sleeps. Wake it first.", wakeLabel, t3PickWake}
	case holder != nil && (err != nil || status == nil):
		return commandOffer{line: "C3 can't tell now whether the agent waits for you. Go back and try again."}
	case holder == nil || status.Instance != card.commands.agent.Instance:
		return commandOffer{line: "The chat has another thread or agent now. Send `/commands` again."}
	case status.NeedsUser: // T3 would take the line for a no, or for the answer
		return commandOffer{line: "The agent waits for you: answer its card first."}
	case status.State == "working" && card.commands.all[at].Waits:
		return commandOffer{"It runs after this turn, and what you write until then waits behind it.", "▶️ Run after this turn", t3PickRun}
	}
	return commandOffer{"", "▶️ Run", t3PickRun}
}

// tapCommand runs a command, or shows it with what is so now. A later tap on the card wins over one that took long.
func (b *Broker) tapCommand(card *t3Card, id, kind string, at, shown int, by c3types.Sender) {
	defer recoverGoroutine("broker.tapCommand")
	if kind == "" { // the button on the card for /t3
		b.t3Command(card.target, "commands")
		return
	}
	if kind == t3PickWake && b.threadOf(card) != nil {
		b.wake(card.target)
	}
	offer := b.offerNow(card, at)
	card.mu.Lock()
	isLast := b.t3CardOf(id) == card && card.shown == shown
	isRun := isLast && kind == t3PickRun && offer.pick == t3PickRun
	if isRun {
		b.useUpT3Card(id)
	} else if isLast {
		card.commands.offer = offer
		text, buttons := card.view(id, t3ViewCommand+strconv.Itoa(at), time.Now())
		b.editT3Card(card, text, buttons)
	}
	card.mu.Unlock() // the chat's worker takes it for a tap, and has to store the line
	if !isRun {
		return
	}
	name := inCode(card.commands.all[at].Name)
	text := "✅ Sent: " + name
	if err := b.sayInChat(card, card.commands.all[at].Name, by); err != nil {
		log.Printf("/commands: %s: %v", routeKeyStr(card.target), err)
		text = "❌ Not sent: " + name + ". Send `/commands` again."
	}
	b.endT3Card(card, text)
}

// sayInChat writes an operator's line into the card's chat and has it stored for the thread as if they had typed it there.
// It has the number of the message, which /stop and the check for doubles go by.
func (b *Broker) sayInChat(card *t3Card, line string, by c3types.Sender) error {
	chat := card.target
	in := &c3types.Inbound{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Sender: by, Text: line, Timestamp: time.Now(),
		ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion}
	if chat.ChatID < 0 {
		in.ConvKind = c3types.ConvKindGroup
	}
	errChanged := errors.New("the chat or its operators changed meanwhile")
	if !b.Mappings().IsUserAllowed(by.UserID) || b.Gate(in) != GateAllow || b.threadOf(card) == nil { // the gate also lets guests in
		return errChanged
	}
	ch, err := b.Channel(chat.Channel)
	if err == nil {
		in.MessageID, err = ch.SendReply(c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: in.TopicID, Text: "▶️ " + inCode(line), Markup: c3types.MarkupMarkdown})
	}
	if err != nil || b.threadOf(card) == nil { // sending can take long too
		return cmp.Or(err, errChanged)
	}
	b.heardIn(chat)
	return b.storeOwn(chat, in)
}
