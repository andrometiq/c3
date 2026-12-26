package main

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/t3"
)

const askedForTools = "In this thread, answer the chat WITHOUT C3's `reply` tool, whatever its description says: write your whole answer here as your last message, and C3 passes it on. T3 asks the user before each of C3's tools, so use one only for what needs it, such as sending a file."

const withoutTool = "If you have no `reply` tool here, you can't send files or use C3's other tools in this thread. Mention that only when it matters; your final answer is passed on to the chat."

// keysOf names the chat messages in an inbound. One that was edited gets another key.
func keysOf(in *c3types.Inbound) []string {
	sources := in.Merged
	switch {
	case in.IsEvent(): // it names the message it is about, as others do
		sources = []c3types.MergedSource{{MessageID: in.MessageID, Text: in.Timestamp.String() + adaptercore.RenderEventContent(in)}}
	case len(sources) == 0:
		sources = []c3types.MergedSource{{MessageID: in.MessageID, Text: in.Text}}
	}
	var topic int64
	if in.TopicID != nil {
		topic = *in.TopicID
	}
	var keys []string
	for _, source := range sources {
		text := source.Text
		if cmp.Or(source.Sender.Guest, in.Sender.Guest) != "" { // C3's mark opens it, with a name that can change
			_, text, _ = strings.Cut(text, "\n")
		}
		keys = append(keys, digest(fmt.Sprintf("%s\n%d\n%d\n%d\n%s", in.Channel, in.ChatID, topic, source.MessageID, text)))
	}
	return keys
}

func digest(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:12])
}

var slashCommand = regexp.MustCompile(`^/([A-Za-z][\w:-]*)(?:@\w+)?(?:\s+|$)`)

// commandOf reads a slash command and what follows it. One that somebody forwarded is only a text.
func commandOf(in *c3types.Inbound) (word, rest string) {
	text := strings.TrimSpace(in.Text)
	found := slashCommand.FindStringSubmatch(text)
	if found == nil || len(in.Merged) > 0 || in.ForwardOrigin != nil || in.IsEvent() {
		return "", ""
	}
	return found[1], strings.TrimSpace(text[len(found[0]):])
}

// batches splits messages into what goes to T3 together: a command alone, others with their neighbours. What guests
// wrote stays apart from the operators': one message for T3 counts as a guest's as soon as a guest has a part in it.
func batches(messages []c3types.Inbound) [][]c3types.Inbound {
	var single []c3types.Inbound
	for _, in := range messages {
		parts := unmerged(in)
		if weight(&in) <= blocksLimit && !slices.ContainsFunc(parts, func(part c3types.Inbound) bool { word, _ := commandOf(&part); return word != "" }) {
			parts = []c3types.Inbound{in}
		}
		single = append(single, parts...)
	}
	var all [][]c3types.Inbound
	isAfterCommand, sum, data := true, 0, 0
	for i, in := range single {
		word, _ := commandOf(&in)
		more := size(asJSON(originOf(&in)))
		sum, data = sum+weight(&in), data+more
		if word != "" || isAfterCommand || isFromGuest(in) != isFromGuest(single[i-1]) || sum > blocksLimit || data > originsLimit {
			all, sum, data = append(all, nil), weight(&in), more
		}
		all[len(all)-1] = append(all[len(all)-1], in)
		isAfterCommand = word != ""
	}
	return all
}

// unmerged takes apart what the broker put together because it came at once.
func unmerged(in c3types.Inbound) []c3types.Inbound {
	if len(in.Merged) == 0 {
		return []c3types.Inbound{in}
	}
	var parts []c3types.Inbound
	for _, source := range in.Merged {
		part := in
		part.Merged, part.Attachments = nil, nil
		part.MessageID, part.Sender, part.Text, part.ForwardOrigin = source.MessageID, source.Sender, source.Text, source.ForwardOrigin
		for _, attachment := range in.Attachments {
			if attachment.SourceMessageID == source.MessageID {
				part.Attachments = append(part.Attachments, attachment)
			}
		}
		parts = append(parts, part)
	}
	return parts
}

const (
	textLimit    = 120_000 // characters that T3 takes in one message, counted as JavaScript does
	blocksLimit  = 100_000 // of the chat's part in it
	originsLimit = 40_000  // of what a note says about the messages; with the rules, the note stays below noteLimit
	noteLimit    = 64_000  // T3 drops a larger one without a word
)

func size(text string) int { return len(utf16.Encode([]rune(text))) }

// weight is what a chat message adds to one for T3, with room for a word on each of its files. (T3 takes 100 of them.)
func weight(in *c3types.Inbound) int { return size(words(in)) + 1000*(1+len(in.Attachments)) }

// guidance is the channel's own sheet, but for two things that are different in T3.
func guidance(capabilities c3types.Capabilities) string {
	return strings.NewReplacer("the `ask` tool if you have it, NOT AskUserQuestion.", "the `ask` tool, or your own question tool: C3 brings its questions to the chat.",
		"as a `<channel>` event", "as a message", "as `<channel>` events", "as messages").Replace(capability.GuidanceFor(capabilities))
}

// sheet tells the agent what this chat can show, and what it can't do itself without C3's tools.
func sheet(capabilities c3types.Capabilities, driver string, hasTools bool) string {
	text := guidance(capabilities)
	if driver == "antigravity" {
		text = askedForTools + "\n\n" + text
	} else if !hasTools {
		text = withoutTool + "\n\n" + text
	}
	may := "Permissions can only be given in T3."
	switch driver { // "can": without C3's plugin, Claude's other tools get no card
	case "claudeAgent":
		may = "When you need permission, just make the call: commands, file changes, other tools and web fetches can reach the user's phone with Allow and Deny. Plans and secrets can only be answered in T3."
	case "codex":
		may = "Shell commands can reach the user's phone with Allow and Deny. File changes can only be approved in T3."
	}
	runes := []rune(may + "\n\n" + text)
	return string(runes[:min(len(runes), mode.MaxInstructionsRunes)])
}

// inOrder is batches, but when nobody knows whether T3 has what it was given last, that comes first and as it was:
// T3 knows a repeat by its id, which is made of the messages in it.
func (m *member) inOrder(messages []c3types.Inbound) [][]c3types.Inbound {
	var trying *handover
	if m.locked(func() { trying = m.Trying }); trying == nil {
		return batches(messages)
	}
	var again, others []c3types.Inbound
	var found []string
	for _, in := range messages {
		isIn := func(key string) bool { return slices.Contains(trying.Keys, key) }
		parts := []c3types.Inbound{in}
		if keys := keysOf(&in); slices.ContainsFunc(keys, isIn) && !allOf(keys, isIn) {
			parts = unmerged(in)
		}
		for _, part := range parts {
			if keys := keysOf(&part); allOf(keys, isIn) {
				again, found = append(again, part), append(found, keys...)
			} else {
				others = append(others, part)
			}
		}
	}
	if !allOf(trying.Keys, func(key string) bool { return slices.Contains(found, key) }) {
		return batches(messages)
	}
	return append([][]c3types.Inbound{again}, batches(others)...)
}

func allOf(keys []string, holds func(string) bool) bool {
	return !slices.ContainsFunc(keys, func(key string) bool { return !holds(key) })
}

// handOver gives messages from the chat to T3, or does what they ask of C3. It returns nil once T3 has them.
// The caller holds handing until the broker knows it too.
func (m *member) handOver(ctx context.Context, messages []c3types.Inbound) error {
	for _, batch := range m.inOrder(messages) {
		var keys []string
		var isLoose bool
		var chat *chatState
		var mark string
		m.locked(func() {
			isLoose = m.IsLoose
			batch = slices.DeleteFunc(batch, func(in c3types.Inbound) bool {
				return !slices.ContainsFunc(keysOf(&in), func(key string) bool { return !slices.Contains(m.Handed, key) })
			})
			for i := range batch {
				if chat = m.chatOf(&batch[i]); chat == nil {
					return
				}
				mark = chatMark(chat.Route)
			}
		})
		if isLoose {
			return errApart
		}
		if len(batch) == 0 {
			continue
		}
		if chat == nil {
			return errElsewhere
		}
		for i := range batch {
			keys = append(keys, keysOf(&batch[i])...)
		}
		send := handover{ID: digest(strings.Join(keys, "\n")) + mark, Keys: keys}
		if slices.ContainsFunc(batch, isFromGuest) {
			send.ID = guestMark + send.ID
		}
		word, rest := commandOf(&batch[0])
		send.IsRaw = word != ""
		m.locked(func() {
			send.Try = chat.Refused
			if m.Trying != nil && len(m.Trying.Keys) == len(keys) && allOf(keys, func(key string) bool { return slices.Contains(m.Trying.Keys, key) }) {
				send.ID, send.Try, send.Agent = m.Trying.ID, m.Trying.Try, m.Trying.Agent
			}
		})
		var err error
		var isAnswer bool
		if send.IsRaw {
			err = m.command(ctx, chat, send, batch[0], word, rest)
		} else if isAnswer, err = m.takeAnswer(ctx, chat, keys, batch); err == nil && !isAnswer {
			err = m.dispatch(ctx, chat, send, batch, "")
		}
		var refused *t3.CallError
		if errors.As(err, &refused) && refused.LacksRight { // kept, it would hold up all that follows
			err = m.change(func() {
				m.overtaking = ""
				m.say(chat, "Your message was dropped, because C3 has no right to do that in T3: "+refused.Reason)
			})
		}
		if err == nil {
			err = m.change(func() { m.markHanded(keys) })
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *conversation) markHanded(keys []string) {
	for _, key := range keys {
		if !slices.Contains(c.Handed, key) {
			remember(&c.Handed, key)
			c.isChanged = true
		}
	}
}

// landed notes that T3 has a message.
func (c *conversation) landed(send handover) {
	c.markHanded(send.Keys)
	for _, chat := range c.Chats {
		if !send.IsRaw && chat.isOurs(messagePrefix+send.ID) {
			chat.NeedsSheet, chat.Agent = false, send.Agent
		}
	}
	c.IsFresh, c.isChanged = false, true
	c.settled(send)
}

// settled notes that it is known whether T3 has a message.
func (c *conversation) settled(send handover) {
	if c.Trying != nil && c.Trying.ID == send.ID {
		c.Trying, c.isChanged = nil, true
	}
}

// command does what a slash command asks of C3, and leaves any other to the agent.
func (m *member) command(ctx context.Context, chat *chatState, send handover, in c3types.Inbound, word, rest string) error {
	switch strings.ToLower(word) {
	case "stop":
		var run string
		m.locked(func() { run = m.currentRun(); m.stopped, m.isStopping = run, true })
		err := m.order(ctx, chat, send, "/stop", "thread.stop", nil, "Stopped.")
		m.change(func() { m.isStopping = false; m.noteHeld(chat, time.Now()) })
		if err == nil {
			var stop int
			m.locked(func() { m.stops++; stop = m.stops })
			m.working.Go(func() { m.watchStop(chat, run, stop) })
		}
		return err
	case "new", "clear":
		if _, off := m.server.Offers(); off[t3.FreshContext] != "" {
			m.change(func() { m.say(chat, "This T3 can't empty the context; start a new thread there.") })
			return nil
		}
		m.change(func() {
			m.IsFresh, m.isChanged = true, true
			for _, chat := range m.Chats { // the rules go with the context
				chat.NeedsSheet = true
			}
		})
		if rest == "" && len(in.Attachments) == 0 {
			m.change(func() { m.say(chat, "Your next message starts with an empty context.") })
			return nil
		}
		in.Text, send.IsRaw = rest, false
		return m.dispatch(ctx, chat, send, []c3types.Inbound{in}, "")
	case "model":
		moves := m.movesNow()
		m.working.Go(func() { m.chooseModel(ctx, chat, moves, rest) })
		return nil
	case "effort":
		moves := m.movesNow()
		m.working.Go(func() { m.chooseEffort(ctx, chat, moves, rest) })
		return nil
	}
	return m.dispatch(ctx, chat, send, []c3types.Inbound{in}, strings.TrimSpace("/"+word+" "+rest))
}

// order has T3 do something to the thread, and says how that went.
func (m *member) order(ctx context.Context, chat *chatState, send handover, name, kind string, fields map[string]any, done string) error {
	payload := map[string]any{"type": kind, "commandId": send.command(), "threadId": m.id}
	for field, value := range fields {
		payload[field] = value
	}
	var refused *t3.CallError
	err := m.give(ctx, payload)
	switch {
	case errors.As(err, &refused):
		done = "T3 refused " + name + ": " + refused.Reason
	case err != nil:
		return err
	}
	m.change(func() { m.say(chat, done) })
	return nil
}

// give has T3 carry out a command. T3 can report an error after it has done so, and a repeat tells: it is refused
// only if the command was.
func (r *runner) give(ctx context.Context, payload map[string]any) error {
	err := r.server.Call(ctx, "orchestration.dispatchCommand", payload, nil)
	var refused *t3.CallError
	if !errors.As(err, &refused) {
		return err
	}
	if again := r.server.Call(ctx, "orchestration.dispatchCommand", payload, nil); !errors.As(again, new(*t3.CallError)) {
		return again
	}
	if _, reason, isOld := strings.Cut(refused.Reason, " was previously rejected: "); isOld {
		refused.Reason = reason
	}
	return refused
}

// provider is an agent as T3 is set up to run it, with its models.
type provider struct {
	InstanceID, Driver, DisplayName, Status, Availability string
	Enabled, Installed, ModelsRetained                    bool
	Auth                                                  struct{ Status string }
	Models                                                []model
	SubProviders                                          []struct{ Name, UnavailableReason string } // of an agent with models of several makers
	UsageLimits                                           struct{ Windows []window }
}

// window is a usage limit of an account.
type window struct {
	Label, ResetsAt string
	UsedPercent     float64
}

type model struct {
	Slug, Name, SubProvider string
	IsLegacy                bool
	Capabilities            struct{ OptionDescriptors []setting }
}

// setting is what somebody can choose for a model, such as its effort.
type setting struct {
	ID, Label, Type, Role string // Role "mode": the agent's own, which can skip approvals
	Options               []choice
	CurrentValue          any      // the default, or else the choice that says so
	PromptInjectedValues  []string // choices that T3's own window doesn't offer
}

// t3Default is a choice of T3's own: it sends the agent none.
const t3Default = "t3:default"

type choice struct {
	ID, Label string
	IsDefault bool
}

func (s setting) takes(value any) bool {
	if _, isBool := value.(bool); isBool || s.Type == "boolean" {
		return isBool && s.Type == "boolean"
	}
	return len(s.Options) == 0 || slices.ContainsFunc(s.Options, func(option choice) bool { return option.ID == value })
}

// name is how the chat reads a value, as T3's window does.
func (s setting) name(value any) string {
	switch value {
	case nil:
		return "the default"
	case true:
		return "on"
	case false:
		return "off"
	}
	for _, option := range s.Options {
		if option.ID == value {
			return option.Label
		}
	}
	return fmt.Sprint(value)
}

// used is the value that counts: what was chosen, if the model still offers it, or else the default, if T3 knows it.
func (s setting) used(chosen []t3.Option) any {
	for _, option := range chosen {
		if option.ID == s.ID && s.takes(option.Value) {
			return option.Value
		}
	}
	for _, option := range s.Options {
		if s.CurrentValue == nil && option.IsDefault {
			return option.ID
		}
	}
	return s.CurrentValue
}

// effortIDs are what T3 takes for how much a model thinks, in its order (REASONING_EFFORT_OPTION_IDS).
var effortIDs = []string{"reasoningEffort", "effort", "reasoning", "variant", "reasoning_effort", "thinking_level", "thought_level", "thinking"}

// effortOf finds the setting for how much a model thinks as T3 does. A switch isn't one.
func effortOf(settings []setting) (found setting) {
	best := len(effortIDs)
	for _, s := range settings {
		rank := slices.Index(effortIDs, s.ID)
		if s.Role == "reasoning" {
			rank = -1
		} else if rank < 0 {
			continue
		}
		if s.Type == "select" && rank < best {
			found, best = s, rank
		}
	}
	return found
}

func settingsOf(providers []provider, of t3.Model) []setting {
	for _, p := range providers {
		for _, model := range p.Models {
			if p.InstanceID == of.InstanceID && model.Slug == of.Model {
				return model.Capabilities.OptionDescriptors
			}
		}
	}
	return nil
}

func settingOf(providers []provider, of t3.Model, id string) (found setting) {
	settings := settingsOf(providers, of)
	if at := slices.IndexFunc(settings, func(s setting) bool { return s.ID == id }); at >= 0 {
		return settings[at]
	}
	return setting{}
}

// fitting returns the settings of one model that another offers as well and that may go along, and the names of the
// others.
func fitting(providers []provider, from, to t3.Model, mayGo func(setting) bool) (kept []t3.Option, lost []string) {
	for _, chosen := range from.Options {
		if offered := settingOf(providers, to, chosen.ID); offered.ID != "" && offered.takes(chosen.Value) && mayGo(offered) {
			kept = append(kept, chosen)
		} else {
			had := settingOf(providers, from, chosen.ID)
			lost = append(lost, cmp.Or(had.Label, chosen.ID)+" (was "+had.name(chosen.Value)+")")
		}
	}
	return kept, lost
}

func backToDefault(lost []string) string {
	if len(lost) == 0 {
		return ""
	}
	return "Back to the default: " + strings.Join(lost, ", ") + "."
}

// providers are T3's agents. T3 answers with its settings too; they are left where they are.
func (r *runner) providers(ctx context.Context) ([]provider, error) {
	var config struct{ Providers []provider }
	err := r.server.Call(ctx, "server.getConfig", map[string]any{}, &config)
	return config.Providers, err
}

// isReady says whether T3's own window offers it. (T3 also keeps the models of one whose last check only failed.)
func (p provider) isReady() bool {
	isWarned := p.Status == "warning"
	switch {
	case !p.Enabled || p.Availability == "unavailable":
		return false
	case p.Status == "ready":
		return true
	case p.SubProviders != nil:
		for _, sub := range p.SubProviders {
			if isWarned && sub.UnavailableReason == "" && slices.ContainsFunc(p.Models, func(model model) bool { return model.SubProvider == sub.Name }) {
				return true
			}
		}
		return false
	}
	return p.ModelsRetained || isWarned && p.Installed && p.Auth.Status == "authenticated"
}

const (
	otherAgent   = "Another agent…"
	listedModels = 50 // the most buttons under one question
)

// models are what a provider offers by name, in its order, and their slugs.
func (p provider) models() (names []any, slugs map[string]string) {
	slugs = map[string]string{}
	for _, model := range p.Models {
		if !model.IsLegacy && slugs[model.Name] == "" && len(names) < listedModels {
			slugs[model.Name] = model.Slug
			names = append(names, model.Name)
		}
	}
	return names, slugs
}

// movesNow says how often the thread got another chat, for what has to stop when it gets one more.
func (m *member) movesNow() (moves int) {
	m.locked(func() { moves = m.moves })
	return moves
}

// choose returns the name that the owner sent, whole or as its id, or else the one they tap. It is "" if nobody does.
func (m *member) choose(ctx context.Context, chat *chatState, moves int, command, question string, names []any, ids map[string]string, wanted, unknown string) string {
	named := ""
	for name, id := range ids {
		if strings.EqualFold(id, wanted) {
			return name
		}
		if strings.EqualFold(name, wanted) {
			named = name
		}
	}
	if named != "" {
		return named
	}
	if wanted != "" {
		question = unknown + " " + question
	}
	var route string
	hasLeft := false // the chat that wanted this
	if m.locked(func() { route, hasLeft = chat.Route, m.moves != moves }); hasLeft {
		return ""
	}
	answer := m.session.Ask(ctx, m.conn, map[string]any{"question": question, "options": names, "only_route": route, "not_for_guests": true}, askShownWithin, askAnsweredWithin)
	text := resultText(answer)
	m.change(func() {
		switch hasLeft = m.moves != moves; {
		case hasLeft || !answer.IsError:
		case strings.Contains(text, "nothing was sent: guests"):
			var known []string // what can be sent with the command
			for _, name := range names {
				if ids[name.(string)] != "" {
					known = append(known, name.(string))
				}
			}
			do := "Choose it in T3."
			if len(known) > 0 {
				do = "Send `/" + command + "` there with one of these names: " + strings.Join(known, ", ") + "."
			}
			m.say(chat, "Guests read that chat, so it gets no buttons. "+do)
		default:
			m.say(chat, "The buttons can't be shown: "+text)
		}
	})
	if hasLeft || answer.IsError || !slices.Contains(names, any(text)) {
		return ""
	}
	return text
}

// chooseModel gives the thread the model that the owner named, or lets them tap one, or another agent and its model.
func (m *member) chooseModel(ctx context.Context, chat *chatState, moves int, wanted string) {
	providers, err := m.providers(ctx)
	if err != nil {
		m.change(func() { m.say(chat, "T3 didn't say which models it has. Try again.") })
		return
	}
	now := m.known().ModelSelection
	var chosen provider
	others, agents := map[string]provider{}, []any{}
	for _, p := range providers {
		names, _ := p.models()
		label := cmp.Or(p.DisplayName, p.Driver, p.InstanceID)
		switch {
		case p.InstanceID == now.InstanceID:
			chosen = p
		case p.isReady() && len(names) > 0:
			if _, isTaken := others[label]; isTaken { // two accounts of one agent
				label += " (" + p.InstanceID + ")"
			}
			others[label], agents = p, append(agents, label)
		}
	}
	names, slugs := chosen.models()
	if len(agents) > 0 {
		names = append(names, otherAgent)
	}
	if len(names) == 0 {
		m.change(func() { m.say(chat, "T3 lists no models for this thread.") })
		return
	}
	current := now.Model
	for _, model := range chosen.Models {
		if model.Slug == current {
			current = model.Name
			break
		}
	}
	name := m.choose(ctx, chat, moves, "model", "Which model for this thread? Now: "+current, names, slugs, wanted, "This agent has no model of that name.")
	done := name
	if name == otherAgent {
		agent := m.choose(ctx, chat, moves, "model", "Which agent should go on with this thread? T3 hands it a selection of the conversation, not all of it.", agents, nil, "", "")
		if agent == "" {
			return
		}
		chosen = others[agent]
		names, slugs = chosen.models()
		name = m.choose(ctx, chat, moves, "model", "Which model of "+agent+"?", names, nil, "", "")
		done = name + " (" + agent + ")"
	}
	if name == "" {
		return
	}
	m.choosing.Lock()
	defer m.choosing.Unlock()
	if m.movesNow() != moves {
		return
	}
	last := m.known().ModelSelection
	if last.InstanceID != now.InstanceID { // the question was open for a while
		m.change(func() { m.say(chat, "This thread changed its agent meanwhile, so its model stays. Send /model again.") })
		return
	}
	target := t3.Model{InstanceID: chosen.InstanceID, Model: slugs[name]}
	var lost []string
	if target.InstanceID == last.InstanceID && target.Model == last.Model {
		target.Options = last.Options
	} else {
		mayGo := func(s setting) bool { return target.InstanceID == last.InstanceID && s.Role != "mode" } // a mode can skip approvals
		target.Options, lost = fitting(providers, last, target, mayGo)                                    // T3 replaces the whole choice
	}
	isReady, isLowered := true, false
	m.settling.Lock() // or a mode for the former agent comes in between
	if target.InstanceID != last.InstanceID {
		isReady, isLowered = m.lowerFor(ctx, chat, chosen.Driver)
	}
	isDone := isReady && m.useModel(ctx, chat, target, "model", strings.TrimSpace("This thread now uses "+done+". "+backToDefault(lost)))
	m.settling.Unlock()
	switch {
	case isLowered && isDone:
		_, _, _ = m.settleAccess(ctx, nil, false) // says so, with the button; else the next message does
	case isLowered:
		m.change(func() { m.say(chat, "C3 had set this thread to Supervised for that agent, and it still is.") })
	}
}

// chooseEffort sets how much the thread's model thinks, to what the owner named or taps. Claude Code goes by it at once,
// other agents at the latest from the next turn that a message starts.
func (m *member) chooseEffort(ctx context.Context, chat *chatState, moves int, wanted string) {
	providers, err := m.providers(ctx)
	if err != nil {
		m.change(func() { m.say(chat, "T3 didn't say which levels this model has. Try again.") })
		return
	}
	now := m.known().ModelSelection
	effort := effortOf(settingsOf(providers, now))
	var names []any
	ids := map[string]string{}
	for _, level := range effort.Options {
		if slices.Contains(effort.PromptInjectedValues, level.ID) {
			continue
		}
		label := level.Label
		if ids[label] != "" {
			label += " (" + level.ID + ")"
		}
		names, ids[label] = append(names, label), level.ID
	}
	if len(names) == 0 {
		m.change(func() { m.say(chat, "T3 lists no effort levels for this model.") })
		return
	}
	name := m.choose(ctx, chat, moves, "effort", "Which effort for this thread? Now: "+effort.name(effort.used(now.Options)), names, ids, wanted, "This model has no effort of that name.")
	if name == "" {
		return
	}
	m.choosing.Lock()
	defer m.choosing.Unlock()
	if m.movesNow() != moves {
		return
	}
	target := m.known().ModelSelection
	if target.InstanceID != now.InstanceID || target.Model != now.Model {
		m.change(func() {
			m.say(chat, "This thread changed its model meanwhile, so its effort stays. Send /effort again.")
		})
		return
	}
	others := slices.DeleteFunc(slices.Clone(target.Options), func(option t3.Option) bool { return option.ID == effort.ID })
	target.Options = append(others, t3.Option{ID: effort.ID, Value: ids[name]})
	m.useModel(ctx, chat, target, "effort", "The effort is now "+name+". It counts at the latest from the next turn that a message starts.")
}

// useModel has T3 take a choice, and says whether it did. what is the part of it that is new.
func (m *member) useModel(ctx context.Context, chat *chatState, target t3.Model, what, done string) bool {
	err := m.give(ctx, map[string]any{"type": "thread.model-selection.set", "commandId": "c3:cmd:" + rand.Text(), "threadId": m.id,
		"modelSelection": target})
	var refused *t3.CallError
	m.change(func() {
		switch {
		case errors.As(err, &refused) && target.InstanceID != m.view.thread.ModelSelection.InstanceID && isAtWork(m.runs[m.currentRun()]):
			m.say(chat, "T3 refused: "+refused.Reason+" It changes the agent only between turns, so send /model again when this one is over, or /stop first.")
		case refused != nil:
			m.say(chat, "T3 refused the "+what+": "+refused.Reason)
		case err != nil:
			m.say(chat, "T3 can't be reached; look there whether the "+what+" changed.")
		default:
			m.view.thread.ModelSelection = target // T3's own word on it can come after the next message
			m.say(chat, done)
		}
	})
	return err == nil
}

var (
	errGone      = errors.New("the thread is archived or deleted")
	errOther     = errors.New("this T3 lacks what C3 needs to deliver")
	errApart     = errors.New("the thread has no topic any more")
	errElsewhere = errors.New("the message came from a chat that the thread had before")
	errFull      = errors.New("the thread has full access and T3 doesn't take it away now")
	errOldBroker = errors.New("the broker's queue: it is from an older C3; restart it")
	errHeld      = errors.New("the chat stopped the thread, and hasn't written since")
)

// dispatch sends messages to the agent: raw as it is, or else each in a block of its own.
func (m *member) dispatch(ctx context.Context, chat *chatState, send handover, messages []c3types.Inbound, raw string) error {
	thread := m.known()
	var isFresh, needsSheet, hasQuestion bool
	var notice, route string
	m.locked(func() {
		agent := m.view.thread.ModelSelection.InstanceID
		if agent != "" && chat.Agent != agent { // it knows nothing of this chat, or that isn't known
			if chat.Agent != "" {
				m.hasTools.Store(false)
			}
			chat.NeedsSheet, chat.Agent, m.isChanged = true, "", true
		}
		send.Agent = cmp.Or(send.Agent, agent)
		isFresh, needsSheet, hasQuestion, notice, route = m.IsFresh, chat.NeedsSheet, m.hasQuestion(), chat.Notice, chat.Route
	})
	if thread.ArchivedAt != "" || thread.DeletedAt != "" {
		return errGone
	}
	if _, off := m.server.Offers(); off[t3.Delivery] != "" {
		return errOther
	}
	driver, err := m.driver(ctx, thread.ModelSelection.InstanceID)
	if err != nil {
		return err
	}
	mode, _, err := m.settleAccess(ctx, messages, true)
	if err != nil {
		return err
	}
	checked := m.known() // only this agent, in this mode, may get it
	if checked.ModelSelection.InstanceID != thread.ModelSelection.InstanceID || checked.RuntimeMode != mode {
		return t3.ErrDown
	}
	if err := m.resume(ctx, chat, messages); err != nil {
		return err
	}
	if err := m.makeWay(ctx, chat, send, messages); err != nil {
		return err
	}
	text := raw
	var attachments = []t3.Attachment{}
	place := m.places()[route]
	about := note{Topic: place.Name, Channel: place.Channel}
	var parts []string
	for i := range messages {
		if raw == "" {
			part, file, err := m.fitted(ctx, messages[i])
			if err != nil {
				return err
			}
			parts, attachments = append(parts, part), append(attachments, file...)
			about.Messages = append(about.Messages, originOf(&messages[i]))
		}
		for _, attachment := range messages[i].Attachments {
			file, word, err := m.upload(ctx, attachment)
			switch {
			case err != nil:
				return err
			case word != "" && raw != "":
				text += word + "\n"
			case word != "":
				about.Files = append(about.Files, word)
			case file.ID != "":
				attachments = append(attachments, file)
			}
		}
	}
	var records map[string]any
	if raw == "" {
		if needsSheet {
			about.Notice, about.Rules = notice, sheet(m.capabilities(), driver, m.hasTools.Load())
		}
		text, records = about.over(inOne(messages, parts))
	} else if send.IsTap {
		about.Button = "Allow"
		text, records = about.over(raw)
	}
	if size(text) > textLimit || size(asJSON(about)) > noteLimit { // a command, or files with very long names
		return m.change(func() {
			m.overtaking = "" // it doesn't go in, so it declines nothing more
			m.say(chat, "This message is too long for T3, so the agent didn't get it.")
		})
	}
	payload := map[string]any{"type": "message.dispatch", "commandId": send.command(), "messageId": messagePrefix + send.ID,
		"threadId": m.id, "text": text, "attachments": attachments, "createdBy": "user", "creationSource": "mcp",
		"dispatchMode": map[string]string{"type": "queue_after_active"}}
	if records != nil {
		payload["context"] = records
	}
	if raw == "" && !slices.ContainsFunc(messages, isFromGuest) { // T3 names a thread that has no message and no name yet
		payload["titleSeed"] = titleOf(&messages[0])
	}
	isApart := strings.HasPrefix(send.ID, guestMark) // a guest doesn't interrupt the owner's turn, nor get its answer
	m.locked(func() {
		isFullRun := mode != fullMode && m.FullRun != "" && m.FullRun == m.latest(isAtWork) // it has more power than the thread now
		isApart = isApart || isFullRun || m.isQueueing(chat) || m.holds(m.currentRun(), chat.isForeign, map[string]bool{})
	})
	switch {
	case isFresh:
		payload["freshContext"] = true
	case raw == "" && !isApart && !hasQuestion: // T3 lets no message into a turn that waits for an answer
		payload["deliveryIntent"] = "auto" // T3 puts it into the turn at work, if there is one
	}
	// Before T3 has it: the turn at work can end while T3 takes this in.
	var isLoose, isElsewhere, isOther bool
	if err := m.change(func() {
		isLoose, isElsewhere, isOther = m.IsLoose, !chat.isOurs(messagePrefix+send.ID), m.view.thread.ModelSelection.InstanceID != checked.ModelSelection.InstanceID || m.view.thread.RuntimeMode != checked.RuntimeMode || !m.isCurrent
		if isLoose || isElsewhere || isOther { // files take a while
			m.overtaking = ""
			return
		}
		chat.HasGuests = chat.HasGuests || slices.ContainsFunc(messages, isGuestsOwn)
		if chat.Pending, m.isChanged = messagePrefix+send.ID, true; send.Keys != nil {
			m.Trying = &send
		}
	}); err != nil {
		return err
	}
	switch {
	case isLoose:
		return errApart
	case isElsewhere:
		return errElsewhere
	case isOther: // the next try looks at the agent and mode again
		return t3.ErrDown
	}
	var refused *t3.CallError
	err = m.give(ctx, payload)
	saved := m.change(func() {
		if _, hasLanded := m.messages[messagePrefix+send.ID]; hasLanded && errors.Is(err, t3.ErrLost) {
			err = nil // only its answer is missing
		}
		switch {
		case errors.As(err, &refused):
			m.settled(send)
			chat.Refused, m.refusal, m.isChanged = chat.Refused+1, send.Keys, true
		case err == nil:
			m.landed(send)
			if a := m.Access; a != nil && a.IsInDoubt {
				a.Later, m.isChanged = messagePrefix+send.ID, true
			}
			if isGuests(messagePrefix+send.ID) && !m.isShown(messagePrefix+send.ID) {
				m.unseen = append(m.unseen, messagePrefix+send.ID)
			}
			if payload["deliveryIntent"] == nil && !isGuests(messagePrefix+send.ID) && !m.hasRunOf(messagePrefix+send.ID) {
				m.queued = messagePrefix + send.ID
			}
		}
	})
	return errors.Join(err, saved)
}

// resume lets what T3 holds back go before the next message, as T3's own apps do. A guest's message lets go only
// what guests wrote.
func (m *member) resume(ctx context.Context, chat *chatState, messages []c3types.Inbound) error {
	var held []string
	m.locked(func() { held = m.held() })
	messages = slices.DeleteFunc(slices.Clone(messages), func(in c3types.Inbound) bool { return in.IsEvent() })
	if len(held) == 0 || len(messages) == 0 || slices.ContainsFunc(messages, isFromGuest) && !allOf(held, isGuests) {
		return nil
	}
	err := m.give(ctx, map[string]any{"type": "queue.resume", "commandId": "c3:cmd:" + rand.Text(), "threadId": m.id})
	var refused *t3.CallError
	if errors.As(err, &refused) {
		return m.change(func() {
			m.tell(chat, "resume", refused.Reason, "T3 still holds back what was waiting: "+refused.Reason)
		})
	}
	return err
}

// fitted is a chat message as the agent reads it. One that is too long for T3 goes along as a file.
func (m *member) fitted(ctx context.Context, in c3types.Inbound) (string, []t3.Attachment, error) {
	const name = "message.txt"
	text := words(&in)
	if size(text) <= blocksLimit {
		return text, nil, nil
	}
	file, err := m.server.Upload(ctx, name, "text/plain", []byte(text))
	var refused *t3.CallError
	if errors.Is(err, t3.ErrTooLarge) || errors.As(err, &refused) {
		return text, nil, nil // it is told as too long
	}
	mark := ""
	if in.Sender.Guest != "" {
		mark, _, _ = strings.Cut(in.Text, "\n")
		mark += "\n"
	}
	in.Merged, in.ReplyTo, in.Text = nil, nil, mark+"(This message is too long to stand here. All of it is in the attached file "+name+": read that.)"
	return words(&in), []t3.Attachment{file}, err
}

// isFromGuest says whether a guest has a part in a message: their own words, or a vote.
func isFromGuest(in c3types.Inbound) bool {
	return isGuestsOwn(in) || in.Sender.Guest == c3types.PollVoters || in.Event != nil && in.Event.PollResult != nil && in.Event.PollResult.MayBeGuests()
}

// isGuestsOwn says whether a guest wrote in the chat. Votes don't show that one did.
func isGuestsOwn(in c3types.Inbound) bool {
	return in.Sender.Guest != "" && in.Sender.Guest != c3types.PollVoters || slices.ContainsFunc(in.Merged, func(source c3types.MergedSource) bool { return source.Sender.Guest != "" })
}

func (m *member) known() (thread t3.Thread) {
	m.locked(func() { thread = m.view.thread })
	return thread
}

// unlisted is the kind of an agent that T3 doesn't list, so that C3 can't tell how much it asks.
const unlisted = "unlisted"

// driver is the kind of one of T3's agents. It stays the same for an instance.
func (r *runner) driver(ctx context.Context, instance string) (string, error) {
	r.mu.Lock()
	kind, isKnown := r.drivers[instance]
	r.mu.Unlock()
	if isKnown {
		return kind, nil
	}
	providers, err := r.providers(ctx)
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range providers {
		r.drivers[p.InstanceID] = p.Driver
	}
	if kind, isKnown = r.drivers[instance]; !isKnown {
		return unlisted, nil
	}
	return kind, nil
}

// upload passes a file from the chat on to T3. A note stands in for one that can't be.
func (m *member) upload(ctx context.Context, attachment c3types.Attachment) (file t3.Attachment, note string, err error) {
	if attachment.Kind == "voice" { // its words are in the text
		return file, "", nil
	}
	result := m.session.CallTool(ctx, m.conn, "download_attachment", map[string]any{"file_id": attachment.FileID})
	path := resultText(result)
	if ctx.Err() != nil {
		return file, "", ctx.Err()
	}
	data, err := os.ReadFile(path)
	if result.IsError || err != nil {
		return file, "(The " + attachment.Kind + " could not be fetched from the chat.)", nil
	}
	name := cutName(filepath.Base(path)) // C3's own: the sender's could read as a line of C3's or T3's
	kind := attachment.MIME
	if kind == "" {
		kind = mime.TypeByExtension(filepath.Ext(path))
	}
	if kind, _, _ = mime.ParseMediaType(kind); kind == "" {
		kind = "application/octet-stream"
	}
	file, err = m.server.Upload(ctx, name, kind, data)
	var refused *t3.CallError
	if errors.Is(err, t3.ErrTooLarge) || errors.As(err, &refused) {
		return t3.Attachment{}, "(" + name + " is on this computer: " + path + ")", nil
	}
	return file, "", err
}

// cutName keeps a file's name within the 255 characters T3 takes, and its extension.
func cutName(name string) string {
	runes, extension := []rune(name), []rune(filepath.Ext(name))
	if len(runes) <= 255 || len(extension) > 20 {
		return string(runes[:min(len(runes), 255)])
	}
	return string(runes[:255-len(extension)]) + string(extension)
}

// catchUp hands over what waits in the broker's queue, up to a voice note that has no words yet.
func (m *member) catchUp(ctx context.Context) error {
	asked := m.asked.Load() // a connect that comes in between asks for another look
	isMore, err := m.takeWaiting(ctx)
	if !isMore && err == nil {
		m.caught.Store(asked)
	}
	return err
}

func (m *member) takeWaiting(ctx context.Context) (isMore bool, err error) {
	var isLoose bool
	if m.locked(func() { isLoose = m.IsLoose }); isLoose {
		return false, nil
	}
	all, members, err := m.fetch(ctx, 1000) // what stops or lifts the first ones can stand far behind
	if err != nil {
		return false, err
	}
	waiting := all[:min(len(all), 50)]
	ready := slices.IndexFunc(waiting, isUnheard)
	if m.isStuck = ready >= 0; ready < 0 {
		ready = len(waiting)
	}
	if ready == 0 {
		return false, nil
	}
	if err := m.handOverOrStop(ctx, waiting[:ready], all); err != nil {
		return false, err
	}
	var again []*ipc.InboundMsg // the broker pushed these as well, and Handed forgets them before a long queue is through
	m.locked(func() {
		for _, push := range m.pushed {
			if allOf(keysOf(&push.Inbound), func(key string) bool { return slices.Contains(m.Handed, key) }) {
				again = append(again, push)
			}
		}
	})
	for _, push := range again {
		m.finish(push)
	}
	last := m.took
	m.took = members[:ready] // no others: the queue can have changed in between
	if err := m.session.Take(m.conn, m.took); err != nil {
		return false, err
	}
	if slices.ContainsFunc(m.took, func(member ipc.FetchReceiptMember) bool { return slices.Contains(last, member) }) {
		return false, errors.New("the broker's queue still has what was taken") // it can't write, and answers no take
	}
	return true, nil
}

// handOverOrStop is handOver, but a /stop doesn't wait behind a message that T3 doesn't take. After it, what came
// before stays where it is until the chat writes again. queue is all that is known to wait, messages among it.
func (m *member) handOverOrStop(ctx context.Context, messages, queue []c3types.Inbound) error {
	var all []c3types.Inbound // that wait, one by one
	look := func() {
		all = nil
		for _, in := range queue {
			all = append(all, unmerged(in)...)
		}
		for _, push := range m.pushed {
			all = append(all, unmerged(push.Inbound)...)
		}
	}
	var isHeld bool
	_ = m.change(func() {
		chat := m.chat()
		look()
		if chat.StoppedAt != 0 && isLifted(all, chat.StoppedAt) {
			chat.StoppedAt, m.isChanged = 0, true
		}
		isHeld = chat.StoppedAt != 0
	})
	if isHeld {
		return errHeld
	}
	err := m.handOver(ctx, messages)
	if err == nil {
		return nil
	}
	var stops []c3types.Inbound
	m.locked(func() {
		look() // a /stop can have come while T3 didn't answer
		for _, in := range all {
			word, _ := commandOf(&in)
			if strings.EqualFold(word, "stop") && !slices.Contains(m.Handed, keysOf(&in)[0]) {
				stops = append(stops, in)
			}
		}
	})
	if len(stops) == 0 || m.handOver(ctx, stops[len(stops)-1:]) != nil {
		return err
	}
	last := stops[len(stops)-1].MessageID
	_ = m.change(func() {
		chat := m.chat()
		for _, stop := range stops {
			m.markHanded(keysOf(&stop))
		}
		if !isLifted(all, last) {
			chat.StoppedAt, m.overtaking, m.isChanged = last, "", true
			m.tellWaiting(chat, ", because the turn was stopped")
		}
	})
	return errHeld
}

// isLifted says whether somebody wrote after a /stop, so that what waits from before it goes in. A guest's word is
// enough only for guests.
func isLifted(messages []c3types.Inbound, stop int64) bool {
	isOwners := func(in c3types.Inbound) bool { return !isFromGuest(in) && !in.IsEvent() }
	word := func(in c3types.Inbound) string { word, _ := commandOf(&in); return strings.ToLower(word) }
	hasOwners := slices.ContainsFunc(messages, func(in c3types.Inbound) bool { return in.MessageID < stop && isOwners(in) && word(in) != "stop" })
	return slices.ContainsFunc(messages, func(in c3types.Inbound) bool {
		return in.MessageID > stop && !in.IsEvent() && (isOwners(in) || !hasOwners)
	})
}

// isUnheard says whether an inbound holds a voice note that has no words yet. The broker sends it again then.
func isUnheard(in c3types.Inbound) bool {
	return slices.ContainsFunc(in.Attachments, func(attachment c3types.Attachment) bool {
		return attachment.Kind == "voice" && strings.Contains(in.Text, "[voice note "+attachment.FileID+": transcription in progress")
	})
}

// fetch looks at what waits in the broker's queue, and takes nothing.
func (m *member) fetch(ctx context.Context, limit int) ([]c3types.Inbound, []ipc.FetchReceiptMember, error) {
	id := fmt.Sprint(m.session.NextID.Add(1))
	answers := make(chan ipc.FetchQueueResp, 1)
	m.session.FetchMu.Lock()
	m.session.Fetches[id] = answers
	m.session.FetchMu.Unlock()
	if err := m.conn.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: id, Limit: limit, Identities: true}); err != nil {
		return nil, nil, err
	}
	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case answer := <-answers:
		switch {
		case answer.Err != "":
			return nil, nil, errors.New("the broker's queue: " + answer.Err)
		case len(answer.Members) != len(answer.Messages):
			return nil, nil, errOldBroker
		}
		return answer.Messages, answer.Members, nil
	}
}
