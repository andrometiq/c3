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
	"unicode"
	"unicode/utf16"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	sheetReplyAsked  = "asked"
	sheetReplyDirect = "direct"

	crispForChat = mode.T3CrispProtocol
)

const mayAsk = "When you need permission, just make the call: it can reach the user's phone with Allow and Deny. Plans and secrets can only be answered in T3."

const askedForTools = "In this permission mode, T3 may ask the user before C3's tools (unless C3's hook auto-approves non-media `c3_t3` tools), so answer plain Telegram and web turns WITHOUT C3's `reply` tool: write a short, crisp, mobile-friendly answer (per Crisp mode — no wall of text) here as your last message, and C3 passes it on without a tap. For project-folder files (without guests), end your last message with one `[📎 report.pdf](/absolute/path/report.pdf)` line per file instead of calling `reply` (put any captions in the message text). Use C3's tools for what needs them, such as boards (`board:...`), buttons, or non-project files — once C3's hook auto-approves a `reply` in a turn, your closing message is NOT passed on unless you run further tool work afterwards, so send your final answer with `reply` too (and don't repeat it in your closing note); if C3 refuses a plain or project-file `reply` without asking the user, write your crisp answer (and any `[📎 ...]` lines) as your last message; if the user denied a file, don't resend it."

const withoutTool = "If you have no `reply` tool here, you can't use C3's other tools in this thread either. Mention that only when it matters; your final answer is passed on to the chat."

// keysOf names the chat messages in an inbound. One that was edited gets another key.
func keysOf(in *c3types.Inbound) []string {
	sources := in.Merged
	switch {
	case in.IsEvent(): // it names the message it is about, as others do
		sources = []c3types.MergedSource{{MessageID: in.MessageID, Text: in.Timestamp.String() + adaptercore.RenderEventContent(in)}}
	case len(sources) == 0 && in.MessageID == 0: // see isNoted; the same one can come again
		sources = []c3types.MergedSource{{Text: in.Timestamp.String() + in.Text}}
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
		if first, rest, _ := strings.Cut(text, "\n"); strings.HasPrefix(strings.TrimPrefix(first, "> "), c3types.LateVoiceMark) { // it isn't in the queue
			text = rest
		}
		keys = append(keys, digest(fmt.Sprintf("%s\n%d\n%d\n%d\n%s", in.Channel, in.ChatID, topic, source.MessageID, text)))
	}
	return keys
}

// isNoted says whether an inbound is about a tap, a reaction or a vote. One that had to wait is a message of C3's.
func isNoted(in c3types.Inbound) bool {
	return in.IsEvent() || in.MessageID == 0 && len(in.Attachments) == 0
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
	if found == nil || len(in.Merged) > 0 || in.ForwardOrigin != nil || in.IsEvent() || !isOwn(*in) {
		return "", ""
	}
	return found[1], strings.TrimSpace(text[len(found[0]):])
}

// batches splits messages into what goes to T3 together: a command alone (except /now with the rest of its
// merged burst or photo album), others with their neighbours of the same chat.
// What guests wrote or a page sent stays apart from the operators' own: one message for T3 counts as theirs as soon as
// they have a part in it. A tap or a reaction stays apart too, as the message beside it can be an answer to T3's question.
func batches(messages []c3types.Inbound) [][]c3types.Inbound {
	type burstPart struct {
		in    c3types.Inbound
		burst int
	}
	var single []burstPart
	for idx, in := range messages {
		parts := unmerged(in)
		isMixed := slices.ContainsFunc(parts, func(part c3types.Inbound) bool { return markOf(part) != markOf(in) })
		if weight(&in) <= blocksLimit && !isMixed && !slices.ContainsFunc(parts, func(part c3types.Inbound) bool { word, _ := commandOf(&part); return word != "" }) {
			parts = []c3types.Inbound{in}
		}
		burst := 0
		if len(in.Merged) > 0 && len(parts) > 1 {
			burst = idx + 1
		}
		for _, part := range parts {
			single = append(single, burstPart{in: part, burst: burst})
		}
	}
	var all [][]c3types.Inbound
	isAfterCommand, inNow, sum, data := true, false, 0, 0
	for i, item := range single {
		in := item.in
		word, _ := commandOf(&in)
		more := size(asJSON(originOf(&in)))
		sum, data = sum+weight(&in), data+more
		if i > 0 && inNow && word == "" && markOf(in) == markOf(single[i-1].in) && isNoted(in) == isNoted(single[i-1].in) &&
			routeOf(&in) == routeOf(&single[i-1].in) && sum <= blocksLimit && data <= originsLimit &&
			(item.burst != 0 && item.burst == single[i-1].burst || in.MediaGroupID != "" && in.MediaGroupID == single[i-1].in.MediaGroupID) {
			all[len(all)-1] = append(all[len(all)-1], in)
			continue
		}
		if word != "" || isAfterCommand || markOf(in) != markOf(single[i-1].in) || isNoted(in) != isNoted(single[i-1].in) || routeOf(&in) != routeOf(&single[i-1].in) || sum > blocksLimit || data > originsLimit {
			all, sum, data = append(all, nil), weight(&in), more
			inNow = strings.EqualFold(word, "now")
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
	isKnown := slices.ContainsFunc(in.Merged, func(source c3types.MergedSource) bool { return source.FromPage })
	for _, source := range in.Merged {
		part := in
		if isKnown {
			part.FromPage = source.FromPage
		}
		part.Merged, part.Attachments = nil, nil
		part.MessageID, part.Sender, part.Text, part.ForwardOrigin = source.MessageID, source.Sender, source.Text, source.ForwardOrigin
		if in.Sender.Guest != "" && part.Sender.Guest == "" { // an operator no more, as the broker sent it
			mark, _, _ := strings.Cut(in.Text, "\n")
			part.Sender.Guest, part.Text = in.Sender.Guest, mark+"\n"+c3types.QuoteGuest(part.Text)
		}
		for _, attachment := range in.Attachments {
			if attachment.SourceMessageID == source.MessageID {
				part.Attachments = append(part.Attachments, attachment)
			}
		}
		parts = append(parts, part)
	}
	return parts
}

// apart takes a batch apart into what was written.
func apart(batch []c3types.Inbound) (parts []c3types.Inbound) {
	for _, in := range batch {
		parts = append(parts, unmerged(in)...)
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

// webRules are for the web chat beside its channel's own sheet and mode.T3Protocol, which has the rest of on-the-go mode.
const webRules = "- Permissions are given in the user's Telegram chat or in T3, not here.\n" +
	"- To ask with choices, use your own question tool: C3 brings its questions here in words, and the user's next message answers. Or write them with `reply`."

// manual is what the agent must know of a chat to write there.
func (m *member) manual(chat *chatState) string {
	if chat.isBoard() {
		return channel.BoardRules(chat.selector(), true)
	}
	var caps c3types.Capabilities
	var guests bool
	m.locked(func() {
		if known := m.caps[chat.channel()]; known != nil {
			caps = *known
		}
		guests = chat.mayHaveGuests()
	})
	text := guidance(caps)
	switch {
	case guests:
		text = strings.TrimSpace(text) + "\n\n" + tapRule
	case chat.isTelegram():
		text = strings.TrimSpace(text) + "\n\n" + fileRule
	default:
		text = strings.Replace(text, "a notice \"Spoken replies ON/OFF\" gives the state", "`spoken_replies` with a message gives the state, and while it is missing, take it as ON", 1) + webRules
	}
	return text
}

func sheetMode(driver, runtimeMode string, isBoard bool) string {
	if driver == "antigravity" && runtimeMode != fullMode && !isBoard {
		return sheetReplyAsked
	}
	return sheetReplyDirect
}

// sheet adds to a chat's manual C3's protocol, permissions guidance, and what the agent can't do without C3's tools.
// On full-access Antigravity calls C3's `reply` tool directly like Claude (no approval tap); on stricter modes T3
// prompts before every Antigravity MCP call, so Telegram/web turns get askedForTools for tap-free crisp mirroring.
func sheet(text, driver, runtimeMode string, hasTools, isBoard bool) string {
	return sheetFor(text, sheetMode(driver, runtimeMode, isBoard), hasTools, isBoard)
}

// sheetFor leaves mode.T3Protocol out for a board: that shows plain text only, and has rules of its own (channel.BoardRules).
func sheetFor(text, replyMode string, hasTools, isBoard bool) string {
	if !isBoard {
		text = mode.T3Protocol + "\n\n" + text
	}
	if replyMode == sheetReplyAsked {
		text = askedForTools + "\n\n" + text
	} else if !hasTools {
		text = withoutTool + "\n\n" + text
	}
	return mayAsk + "\n\n" + text
}

// sheetInDoubt stands in for the digest of a sheet while T3 can have taken either of two.
const sheetInDoubt = "?"

// sheetDigest is what C3 keeps of the sheet that an agent has, to tell whether that is still the one it would get now: an
// update can change the words, and a guest or a new broker what holds for the chat. Whether the agent has C3's tools isn't
// in it, because C3 can learn that only from the agent's first call.
func sheetDigest(text, replyMode string, isBoard bool) string {
	return digest(sheetFor(text, replyMode, false, isBoard))
}

// inOrder is batches, but when nobody knows whether T3 has what it was given last, that comes first and as it was:
// T3 knows a repeat by its id, which is made of the messages in it.
func (m *member) inOrder(messages []c3types.Inbound) [][]c3types.Inbound {
	var inDoubt []*handover
	m.locked(func() {
		for _, chat := range m.Chats {
			if chat.Trying != nil {
				inDoubt = append(inDoubt, chat.Trying)
			}
		}
	})
	var first [][]c3types.Inbound
	for _, trying := range inDoubt {
		again, others := split(messages, trying)
		if again != nil {
			first, messages = append(first, again), others
		}
	}
	return append(first, batches(messages)...)
}

// split takes what a handover was made of out of messages, if all of it is there.
func split(messages []c3types.Inbound, trying *handover) (again, others []c3types.Inbound) {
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
		return nil, messages
	}
	return again, others
}

func allOf[T any](all []T, holds func(T) bool) bool {
	return !slices.ContainsFunc(all, func(one T) bool { return !holds(one) })
}

// handOver gives messages from the chats to T3, or does what they ask of C3. It returns nil once T3 has them all. One
// that has to wait holds back only what comes after it in its lane. The caller holds handing until the broker knows it too.
func (m *member) handOver(ctx context.Context, messages []c3types.Inbound) error {
	return m.handOverWith(ctx, messages, false)
}

func (m *member) handOverWith(ctx context.Context, messages []c3types.Inbound, isDirect bool) error {
	var held error
	waits := map[lane]bool{}
	for _, batch := range m.inOrder(messages) {
		var from lane
		if m.locked(func() { from = m.laneOf(&batch[0]) }); waits[from] {
			continue
		}
		var keys []string
		chat := from.chat
		m.locked(func() {
			if slices.ContainsFunc(batch, func(in c3types.Inbound) bool {
				return slices.ContainsFunc(keysOf(&in), func(key string) bool { return slices.Contains(m.Handed, key) })
			}) {
				batch = slices.DeleteFunc(apart(batch), func(in c3types.Inbound) bool { return m.isHanded(&in) })
			}
		})
		if len(batch) == 0 {
			continue
		}
		if chat == nil {
			held, waits[from] = errElsewhere, true
			continue
		}
		for i := range batch {
			keys = append(keys, keysOf(&batch[i])...)
		}
		send := handover{ID: from.mark + digest(strings.Join(keys, "\n")) + chatMark(chat.Route), Keys: keys}
		word, rest := commandOf(&batch[0])
		send.IsRaw = word != ""
		m.locked(func() {
			send.Try, send.Compacted = m.Refused, m.Compacted
			if t := chat.Trying; t != nil && len(t.Keys) == len(keys) && allOf(keys, func(key string) bool { return slices.Contains(t.Keys, key) }) {
				send.ID, send.Try, send.Agent, send.SheetReply = t.ID, t.Try, t.Agent, t.SheetReply
				send.SheetDigest, send.Compacted = cmp.Or(t.SheetDigest, sheetInDoubt), t.Compacted // an older C3 noted no digest
			}
		})
		var err error
		var isAnswer bool
		if send.IsRaw {
			err = m.command(ctx, chat, send, batch, word, rest, isDirect)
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
			err = m.change(func() {
				m.markHanded(keys)
				if m.untell(chat, from.about()); allOf(batch, isOwn) && !allOf(batch, isNoted) {
					m.noteOwner()
				}
			})
		}
		if err == nil {
			continue
		}
		if err = (heldUp{from, err}); !m.mayPass(err) {
			return err
		}
		m.hold(err)
		held, waits[from] = err, true
	}
	return held
}

func (c *conversation) markHanded(keys []string) {
	for _, key := range keys {
		if !slices.Contains(c.Handed, key) {
			remember(&c.Handed, key)
			c.isChanged = true
		}
	}
}

// byItsWords stands in for the id of a message like "/new <text>": taking that one out promises the next no clean start.
const byItsWords = "/new"

// landed notes that T3 has a message.
func (c *conversation) landed(send handover) {
	c.markHanded(send.Keys)
	for _, chat := range c.Chats {
		chat.NeedsSheet = chat.NeedsSheet || send.IsFresh // the rules go with the context
		if !send.IsRaw && (send.Rules == chat.Route || send.Rules == "" && chat.isOurs(messagePrefix+send.ID)) {
			if chat.NeedsSheet || chat.SheetReply != send.SheetReply || chat.SheetDigest != send.SheetDigest {
				chat.Sheet = messagePrefix + send.ID
			}
			// What was compacted since it was written can have taken the rules with it.
			chat.NeedsSheet, chat.Agent, chat.SheetReply, chat.SheetDigest = send.Compacted < c.Compacted, send.Agent, send.SheetReply, send.SheetDigest
		}
	}
	if c.isChanged = true; send.IsFresh {
		if c.Fresh = byItsWords; c.IsFresh {
			c.Fresh = messagePrefix + send.ID
		}
		c.IsFresh = false
		if g := c.SessionGrantFallback; g != nil {
			if msgID := messagePrefix + send.ID; !slices.Contains(g.ResetMsgs, msgID) {
				g.ResetMsgs = append(g.ResetMsgs, msgID)
			}
		}
	}
	c.settled(send)
}

// settled notes that it is known whether T3 has a message.
func (c *conversation) settled(send handover) {
	for _, chat := range slices.Concat(c.Chats, c.Past) {
		if chat.Trying != nil && chat.Trying.ID == send.ID {
			chat.Trying, c.isChanged = nil, true
		}
	}
}

// command does what a slash command asks of C3, and leaves any other to the agent.
// When isDirect is true (a command passed while asleep), non-interactive settings commands run inline under the caller's
// handing lock so back-to-back commands and a following wake stay in order.
func (m *member) command(ctx context.Context, chat *chatState, send handover, batch []c3types.Inbound, word, rest string, isDirect bool) error {
	in := batch[0]
	switch strings.ToLower(word) {
	case "stop":
		var run string
		m.locked(func() { run = m.currentRun(); m.stopped, m.stopper, m.isStopping = run, chat, true })
		_ = m.change(m.dropTimeoutCont)
		err := m.order(ctx, chat, send, "/stop", "thread.stop", nil, "Stopped.")
		m.change(func() { m.isStopping = false; m.noteHeld(chat, time.Now()) })
		if err == nil {
			var stop int
			m.locked(func() { m.stops++; stop = m.stops })
			m.working.Go(func() { m.watchStop(chat, run, stop) })
		}
		return err
	case "now":
		hasContent := rest != "" || len(batch[0].Attachments) > 0
		for _, part := range batch[1:] {
			if strings.TrimSpace(part.Text) != "" || len(part.Attachments) > 0 {
				hasContent = true
				break
			}
		}
		if !hasContent {
			m.change(func() {
				m.say(chat, "Put a message behind it, such as `/now <message>`, to send into the current turn. For messages already queued, tap the waiting card or send `/t3 waiting`.")
			})
			return nil
		}
		send.IsRaw, send.IsNow = false, true
		batch = slices.Clone(batch)
		batch[0].Text = rest
		if rest == "" && len(batch[0].Attachments) == 0 && len(batch) > 1 {
			batch = batch[1:]
		}
		return m.dispatch(ctx, chat, send, batch, "")
	case "new", "clear":
		if _, off := m.server.Offers(); off[t3.FreshContext] != "" {
			m.change(func() { m.say(chat, "This T3 can't empty the context; start a new thread there.") })
			return nil
		}
		if rest == "" && len(in.Attachments) == 0 {
			m.change(func() {
				m.IsFresh, m.isChanged = true, true
				for _, chat := range m.Past {
					if chat.Trying != nil { // it was for the context before
						chat.Trying.IsFresh = false
					}
				}
				m.say(chat, "Your next message starts with an empty context.")
			})
			return nil
		}
		in.Text, send.IsRaw, send.IsFresh = rest, false, true // only this one, or another chat's could go first and take that
		return m.dispatch(ctx, chat, send, []c3types.Inbound{in}, "")
	case "model":
		if isDirect {
			m.chooseModelWith(ctx, chat, rest, true)
		} else {
			m.working.Go(func() { m.chooseModel(ctx, chat, rest) })
		}
		return nil
	case "effort", "options":
		if isDirect {
			m.chooseSettingWith(ctx, chat, strings.ToLower(word), rest, true)
		} else {
			m.working.Go(func() { m.chooseSetting(ctx, chat, strings.ToLower(word), rest) })
		}
		return nil
	case "web":
		if isDirect {
			m.setWebWith(ctx, chat, rest, true)
		} else {
			m.working.Go(func() { m.setWeb(ctx, chat, rest) })
		}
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
			return cmp.Or(option.Label, option.ID)
		}
	}
	return fmt.Sprint(value)
}

func (s setting) label() string { return cmp.Or(s.Label, s.ID) }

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
	if s.Type == "boolean" && (s.CurrentValue == nil || s.ID == "fastMode") { // T3 leaves that off until somebody picks it
		return false
	}
	return s.CurrentValue
}

// choices returns the buttons and matchable ids of a select or boolean setting.
func (s setting) choices() (names []any, ids map[string]string) {
	if s.Type == "boolean" {
		return []any{"On", "Off"}, map[string]string{"On": "true", "Off": "false"}
	}
	ids = map[string]string{}
	for _, option := range s.Options {
		if s.Type != "select" || slices.Contains(s.PromptInjectedValues, option.ID) {
			continue
		}
		label := cmp.Or(option.Label, option.ID)
		if ids[label] != "" {
			label += " (" + option.ID + ")"
		}
		names, ids[label] = append(names, label), option.ID
	}
	return names, ids
}

// switchIDs are the settings that T3's window shows beside the effort. Any other can be one that skips approvals.
var switchIDs = []string{"fastMode", "contextWindow", "thinking", "ultracode", "serviceTier"}

// switchesOf returns those of a model that it can choose, but for its effort. An agent whose settings T3 takes over as they
// come has none: there any name can stand for a yes to everything.
func switchesOf(driver string, settings []setting) (found []setting) {
	if lowFor(driver) != "auto" {
		return nil
	}
	effort := effortOf(settings).ID
	for _, s := range settings {
		if names, _ := s.choices(); len(names) > 0 && s.ID != effort && s.Role != "mode" && slices.Contains(switchIDs, s.ID) {
			found = append(found, s)
		}
	}
	return found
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

func driverOf(providers []provider, of t3.Model) string {
	for _, p := range providers {
		if p.InstanceID == of.InstanceID {
			return p.Driver
		}
	}
	return unlisted
}

func settingOf(providers []provider, of t3.Model, id string) (found setting) {
	settings := settingsOf(providers, of)
	if at := slices.IndexFunc(settings, func(s setting) bool { return s.ID == id }); at >= 0 {
		return settings[at]
	}
	return setting{}
}

// mayCarry says which settings C3 gives to a new thread or another model: none that can skip approvals. Where any name can
// stand for that (switchesOf), only the effort goes along.
func mayCarry(providers []provider, to t3.Model) func(setting) bool {
	hasAnyName, effort := lowFor(driverOf(providers, to)) != "auto", effortOf(settingsOf(providers, to)).ID
	return func(s setting) bool { return s.Role != "mode" && (!hasAnyName || s.ID == effort) }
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
	if err == nil {
		r.mu.Lock()
		r.knownProviders = config.Providers
		for _, p := range config.Providers {
			r.drivers[p.InstanceID] = p.Driver
		}
		r.mu.Unlock()
	}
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

// hasStill is takesFrom for who doesn't hold the store's lock.
func (m *member) hasStill(chat *chatState) (isSo bool) {
	m.locked(func() { isSo = m.takesFrom(chat) })
	return isSo
}

func matchChoice(ids map[string]string, wanted string) string {
	if wanted == "" {
		return ""
	}
	named := ""
	for name, id := range ids {
		if strings.EqualFold(id, wanted) {
			return name
		}
		if strings.EqualFold(name, wanted) {
			named = name
		}
	}
	return named
}

// choose returns the name that the owner sent, whole or as its id, or else the one they tap. It is "" if nobody does.
func (m *member) choose(ctx context.Context, chat *chatState, command, question string, names []any, ids map[string]string, wanted, unknown string) string {
	if named := matchChoice(ids, wanted); named != "" {
		return named
	}
	if wanted != "" {
		question = unknown + " " + question
	}
	if !m.hasStill(chat) {
		return ""
	}
	answer := m.session.Ask(ctx, m.conn, map[string]any{"question": question, "options": names, "only_route": chat.Route, "not_for_guests": true}, askShownWithin, askAnsweredWithin)
	text := resultText(answer)
	m.change(func() {
		switch {
		case !answer.IsError:
		case strings.Contains(text, "nothing was sent: guests"), !chat.isTelegram():
			var known []string // what can be sent with the command
			for _, name := range names {
				if ids[name.(string)] != "" {
					known = append(known, name.(string))
				}
			}
			do := "Choose it in T3."
			if len(known) > 0 {
				do = "Send `/" + command + "` there with one of these names: " + strings.Join(known, ", ") + "."
				if command == "options" { // which one
					do = question + ". " + do
				}
			}
			why := "Guests read that chat, so it gets no buttons. "
			if chat.isBoard() {
				why = "A board shows no buttons. "
			} else if !chat.isTelegram() {
				why = "The web chat shows no buttons. "
			}
			m.say(chat, why+do)
		default:
			m.say(chat, "The buttons can't be shown: "+text)
		}
	})
	if answer.IsError || !slices.Contains(names, any(text)) {
		return ""
	}
	return text
}

// chooseModel gives the thread the model that the owner named, or lets them tap one, or another agent and its model.
func (m *member) chooseModel(ctx context.Context, chat *chatState, wanted string) {
	m.chooseModelWith(ctx, chat, wanted, false)
}

func (m *member) chooseModelWith(ctx context.Context, chat *chatState, wanted string, hasHanding bool) {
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
	if hasHanding && matchChoice(slugs, wanted) == "" {
		m.working.Go(func() { m.chooseModelWith(ctx, chat, wanted, false) })
		return
	}
	current := now.Model
	for _, model := range chosen.Models {
		if model.Slug == current {
			current = model.Name
			break
		}
	}
	name := m.choose(ctx, chat, "model", "Which model for this thread? Now: "+current, names, slugs, wanted, "This agent has no model of that name.")
	done := name
	if name == otherAgent {
		agent := m.choose(ctx, chat, "model", "Which agent should go on with this thread? T3 hands it a selection of the conversation, not all of it.", agents, nil, "", "")
		if agent == "" {
			return
		}
		chosen = others[agent]
		names, slugs = chosen.models()
		name = m.choose(ctx, chat, "model", "Which model of "+agent+"?", names, nil, "", "")
		done = name + " (" + agent + ")"
	}
	if name == "" {
		return
	}
	if !hasHanding {
		if err := m.lockHanding(ctx); err != nil { // the message is for the agent and the mode of now
			m.change(func() { m.say(chat, sentence(err.Error())) })
			return
		}
		defer m.handing.Unlock()
	}
	if !m.hasStill(chat) {
		return
	}
	last := m.known().ModelSelection
	if last.InstanceID != now.InstanceID { // the question was open for a while
		m.change(func() { m.say(chat, "This thread changed its agent meanwhile, so its model stays. Send /model again.") })
		return
	}
	_ = m.applyModel(ctx, chat, t3.Model{InstanceID: chosen.InstanceID, Model: slugs[name]}, done, providers, false)
}

// deferKind says why T3 temporarily refused another agent: "bg" for background work, "turn" for an active turn, or "".
func deferKind(err error, isBusy bool) string {
	if errors.Is(err, errFull) {
		return "turn"
	}
	var refused *t3.CallError
	if !errors.As(err, &refused) || refused.LacksRight {
		return ""
	}
	words := strings.FieldsFunc(strings.ToLower(refused.Reason), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	switch {
	case slices.ContainsFunc([]string{"background", "subagent", "subagents"}, func(w string) bool { return slices.Contains(words, w) }):
		return "bg"
	case isBusy, slices.Contains(words, "active") && slices.Contains(words, "turn"):
		return "turn"
	}
	return ""
}

// savePending remembers an agent pick and tells the chat once. The caller holds the store's lock.
func (c *conversation) savePending(chat *chatState, target, from t3.Model, done, kind string, isRetry bool) {
	if !c.takesFrom(chat) {
		return
	}
	if prev := c.PendingModel; prev != nil && prev.Chat != chat.Route {
		if old := c.chatAt(prev.Chat); old != nil {
			c.untell(old, "model")
		}
	}
	c.PendingModel, c.isChanged = &modelPick{t3.Model{InstanceID: target.InstanceID, Model: target.Model}, t3.Model{InstanceID: from.InstanceID, Model: from.Model}, done, chat.Route}, true
	if !isRetry {
		c.untell(chat, "model")
	}
	text := done + " takes over when this turn ends."
	if kind == "bg" {
		text = done + " takes over once the background work ends. /stop ends it."
	}
	c.tell(chat, "model", kind+":"+done, text)
}

// applyModel sets the thread's model or agent, now or once T3 allows it. Both /model and a remembered pick go through
// here, with m.handing held.
func (m *member) applyModel(ctx context.Context, chat *chatState, target t3.Model, done string, providers []provider, isRetry bool) error {
	if !m.hasStill(chat) {
		if isRetry {
			_ = m.change(func() { m.dropPending("") })
		}
		return nil
	}
	var last t3.Model
	var isOther, deferred bool
	_ = m.change(func() {
		last = m.view.thread.ModelSelection
		if isOther = target.InstanceID != last.InstanceID; isOther && !m.canSwitch() && m.isCurrent {
			if deferred = true; !isRetry {
				m.savePending(chat, target, last, done, "turn", false)
			}
		}
	})
	if deferred {
		return nil
	}
	if isRetry && !isOther && last.Model == target.Model { // T3 did it, and its answer got lost
		var isUntold bool
		_ = m.change(func() {
			if m.PendingModel != nil {
				m.leaveAgent()
				m.dropPending("This thread now uses " + done + ".")
				isUntold = m.Access != nil && m.Access.IsUntold
			}
		})
		if isUntold {
			_, _, _ = m.settleAccess(ctx, nil, false)
		}
		return nil
	}
	if providers == nil {
		var err error
		if providers, err = m.providers(ctx); err != nil {
			if isRetry && !errors.Is(err, t3.ErrDown) {
				_ = m.change(func() { m.tell(chat, "model", "config:"+done, "T3 didn't say which models it has, so "+done+" waits.") })
			}
			return errModelWait
		}
	}
	var chosen provider
	if at := slices.IndexFunc(providers, func(p provider) bool { return p.InstanceID == target.InstanceID }); at >= 0 {
		chosen = providers[at]
	}
	if isRetry && (!chosen.isReady() || !slices.ContainsFunc(chosen.Models, func(mod model) bool { return mod.Slug == target.Model && !mod.IsLegacy })) {
		_ = m.change(func() { m.dropPending(done + " isn't ready in T3 any more, so this thread keeps its agent.") })
		return nil
	}
	var lost []string
	if target.InstanceID == last.InstanceID && target.Model == last.Model {
		target.Options = last.Options
	} else {
		isSafe := mayCarry(providers, target)
		mayGo := func(s setting) bool { return target.InstanceID == last.InstanceID && isSafe(s) }
		target.Options, lost = fitting(providers, last, target, mayGo) // T3 replaces the whole choice
	}
	isLowered := false
	var lowerErr error
	m.settling.Lock() // or a mode for the former agent comes in between
	if isOther {
		isLowered, lowerErr = m.lowerForAgent(ctx, chosen.Driver)
	}
	if lowerErr != nil {
		m.settling.Unlock()
		var isBusy bool
		m.locked(func() { isBusy = m.hasOpenRun() })
		if kind := deferKind(lowerErr, isBusy); kind != "" {
			_ = m.change(func() { m.savePending(chat, target, last, done, kind, isRetry) })
			return errModelWait
		}
		var refused *t3.CallError
		if errors.As(lowerErr, &refused) {
			_ = m.change(func() {
				if isRetry {
					m.dropPending("")
				}
				m.say(chat, "T3 refused the model: "+refused.Reason)
			})
			return nil
		}
		if !isRetry {
			_ = m.change(func() {
				m.say(chat, "T3 can't be reached, so this thread keeps its agent. Look there which mode it has.")
			})
			return nil
		}
		return errModelWait
	}
	line := "This thread now uses " + done + "."
	if isOther {
		var isPrivate bool
		m.locked(func() {
			isPrivate = !m.IsFresh && m.Fresh == "" && !slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests)
		})
		if isPrivate && m.earlierNote(ctx, chosen.Driver) != "" {
			line = "This thread now uses " + done + ", and it gets the earlier conversation as a file to read."
		}
	}
	isDone, wait := m.setModel(ctx, chat, target, last, done, "model", strings.TrimSpace(line+" "+backToDefault(lost)), isRetry)
	m.settling.Unlock()
	switch {
	case isLowered && isDone:
		_, _, _ = m.settleAccess(ctx, nil, false) // says so, with the button; else the next message does
	case isLowered:
		_ = m.change(func() { m.say(chat, "C3 had set this thread to Supervised for that agent, and it still is.") })
	}
	return wait
}

// tryPendingModel carries out a remembered agent pick if T3 can take it now. The caller holds m.handing.
func (m *member) tryPendingModel(ctx context.Context) error {
	var pick modelPick
	var chat *chatState
	m.locked(func() {
		if m.canSwitchPending() {
			pick, chat = *m.PendingModel, m.chatAt(m.PendingModel.Chat)
		}
	})
	if pick.Target.InstanceID == "" {
		return nil
	}
	if chat == nil {
		_ = m.change(func() { m.dropPending("") })
		return nil
	}
	return m.applyModel(ctx, chat, pick.Target, pick.Done, nil, true)
}

// chooseSetting sets the thread's effort (/effort) or one of its model's other switches (/options).
func (m *member) chooseSetting(ctx context.Context, chat *chatState, command, wanted string) {
	m.chooseSettingWith(ctx, chat, command, wanted, false)
}

func (m *member) chooseSettingWith(ctx context.Context, chat *chatState, command, wanted string, hasHanding bool) {
	isEffort, say := command == "effort", func(text string) { m.change(func() { m.say(chat, text) }) }
	providers, err := m.providers(ctx)
	if err != nil {
		say("T3 didn't say which " + map[bool]string{true: "levels", false: "options"}[isEffort] + " this model has. Try again.")
		return
	}
	now := m.known().ModelSelection
	picked, canName := setting{}, true
	if isEffort {
		picked = effortOf(settingsOf(providers, now))
	} else if switches := switchesOf(driverOf(providers, now), settingsOf(providers, now)); len(switches) == 1 {
		if picked = switches[0]; strings.EqualFold(picked.ID, wanted) || strings.EqualFold(picked.label(), wanted) {
			wanted = ""
		}
	} else if len(switches) > 1 {
		if hasHanding { // selecting among several switches always asks at least once
			m.working.Go(func() { m.chooseSettingWith(ctx, chat, command, wanted, false) })
			return
		}
		if picked, wanted, canName = m.pickSwitch(ctx, chat, switches, now.Options, wanted), "", false; picked.ID == "" {
			return
		}
	}
	names, ids := picked.choices()
	if len(names) == 0 {
		say("T3 lists no " + map[bool]string{true: "effort levels", false: "options"}[isEffort] + " for this model.")
		return
	}
	askIDs := ids
	if !canName {
		askIDs = nil
	}
	if hasHanding && matchChoice(askIDs, wanted) == "" {
		m.working.Go(func() { m.chooseSettingWith(ctx, chat, command, wanted, false) })
		return
	}
	what, label, unknown := "option", picked.label(), "There is no option or value of that name."
	question := label + "? Now: " + picked.name(picked.used(now.Options))
	if isEffort {
		what, label, question, unknown = "effort", "The effort", "Which effort for this thread? Now: "+picked.name(picked.used(now.Options)), "This model has no effort of that name."
	}
	name := m.choose(ctx, chat, command, question, names, askIDs, wanted, unknown)
	if name == "" {
		return
	}
	if !hasHanding {
		if err := m.lockHanding(ctx); err != nil { // the message is for the agent and the mode of now
			say(sentence(err.Error()))
			return
		}
		defer m.handing.Unlock()
	}
	if !m.hasStill(chat) {
		return
	}
	target := m.known().ModelSelection
	if target.InstanceID != now.InstanceID || target.Model != now.Model {
		say("This thread changed its model meanwhile, so its " + what + " stays. Send /" + command + " again.")
		return
	}
	var value any = ids[name]
	if picked.Type == "boolean" {
		value = name == "On"
		name = picked.name(value)
	}
	others := slices.DeleteFunc(slices.Clone(target.Options), func(option t3.Option) bool { return option.ID == picked.ID })
	target.Options = append(others, t3.Option{ID: picked.ID, Value: value})
	m.useModel(ctx, chat, target, what, label+" is now "+name+". It counts at the latest from the next turn that a message starts.")
}

func (m *member) pickSwitch(ctx context.Context, chat *chatState, switches []setting, chosen []t3.Option, wanted string) setting {
	var buttons []any
	byButton, seen, matched := map[string]setting{}, map[string]bool{}, setting{}
	for _, s := range switches {
		title := s.label()
		if seen[title] {
			title += " (" + s.ID + ")"
		}
		seen[title] = true
		button := title + ": " + s.name(s.used(chosen))
		buttons, byButton[button] = append(buttons, button), s
		if wanted != "" && strings.EqualFold(s.ID, wanted) {
			return s
		}
		if wanted != "" && matched.ID == "" && (strings.EqualFold(s.label(), wanted) || strings.EqualFold(title, wanted) || strings.EqualFold(button, wanted)) {
			matched = s
		}
	}
	if matched.ID != "" {
		return matched
	}
	return byButton[m.choose(ctx, chat, "options", "Which option for this thread?", buttons, nil, wanted, "This model has no option of that name.")]
}

// setWeb connects the web chat beside the thread's topic, or lets go of it, on the word of the topic's operators. The agent
// has no part in that, as some have none of C3's tools.
func (m *member) setWeb(ctx context.Context, chat *chatState, wanted string) {
	m.setWebWith(ctx, chat, wanted, false)
}

func (m *member) setWebWith(ctx context.Context, chat *chatState, wanted string, hasHanding bool) {
	const takeOver = "Take it over"
	var web, folder string
	m.locked(func() {
		folder = m.Folder
		for _, other := range m.Chats {
			if other.channel() == "web" {
				web = other.Route
			}
		}
	})
	say := func(text string) { m.change(func() { m.say(chat, text) }) }
	switch isOff := strings.EqualFold(wanted, "off"); {
	case !chat.isTelegram():
		say("Send that in the thread's Telegram chat.")
		return
	case isOff && web == "":
		say("This thread doesn't have the web chat.")
		return
	case isOff:
		if result := m.session.Detach(ctx, m.conn, m.protocol, web, nil); result.IsError {
			say("The web chat couldn't be let go: " + resultText(result))
			return
		}
		say("The web chat is off this thread.")
		return
	case wanted != "" && !strings.EqualFold(wanted, takeOver):
		say("Send `/web` to add the web chat to this thread, or `/web off` to let it go.")
		return
	case web != "":
		say("This thread has the web chat already.")
		return
	}
	report := func(attached ipc.AttachedMsg, failed *mcp.CallToolResult) {
		switch {
		case failed != nil:
			say("The web chat couldn't be added: " + resultText(failed))
		case !attached.OK:
			say("The web chat couldn't be added: " + cmp.Or(attached.Err, "the broker refused it"))
		default:
			say("This thread has the web chat too. What you write there is answered there, and this topic stays as it is. " + attached.Notice)
		}
	}
	attachCtx, cancel := context.WithTimeout(ctx, attachLimit+askAnsweredWithin)
	defer cancel()
	request := adaptercore.ParseAttachArgs(map[string]any{"expr": "+web"}, folder)
	attached, failed := m.session.Attach(attachCtx, m.conn, request, nil)
	if pick := attached.Proposal; failed == nil && pick != nil && pick.Action == "force_steal" && pick.Holder != nil {
		holder := "A " + pick.Holder.CLI + " session"
		if pick.Holder.CLI == "t3" {
			holder = "Another T3 thread"
		}
		steal := func(stealCtx context.Context) {
			if m.choose(stealCtx, chat, "web", holder+" in "+filepath.Base(pick.Holder.CWD)+" has the web chat. Take it over?", []any{takeOver, "Leave it"}, map[string]string{takeOver: "take"}, wanted, "") != takeOver || !m.hasStill(chat) { // the tap can take a while
				return
			}
			request.Steal = true
			attached, failed := m.session.Attach(stealCtx, m.conn, request, nil)
			report(attached, failed)
		}
		if hasHanding && matchChoice(map[string]string{takeOver: "take"}, wanted) == "" {
			m.working.Go(func() {
				stealCtx, stop := context.WithTimeout(ctx, attachLimit+askAnsweredWithin)
				defer stop()
				steal(stealCtx)
			})
			return
		}
		steal(attachCtx)
		return
	}
	report(attached, failed)
}

// useModel has T3 take a choice, and says whether it did. what is the part of it that is new.
func (m *member) useModel(ctx context.Context, chat *chatState, target t3.Model, what, done string) bool {
	ok, _ := m.setModel(ctx, chat, target, target, "", what, done, false)
	return ok
}

func (m *member) setModel(ctx context.Context, chat *chatState, target, from t3.Model, label, what, done string, isRetry bool) (bool, error) {
	cleared := false
	m.locked(func() { m.isSwitching = true })
	defer func() {
		if !cleared {
			m.locked(func() { m.isSwitching = false })
		}
	}()
	err := m.give(ctx, map[string]any{"type": "thread.model-selection.set", "commandId": "c3:cmd:" + rand.Text(), "threadId": m.id,
		"modelSelection": target})
	var refused *t3.CallError
	var wait error
	_ = m.change(func() {
		m.isSwitching, cleared = false, true
		isOther := target.InstanceID != from.InstanceID
		switch {
		case err == nil:
			dropped := ""
			if !isOther && what == "model" && m.PendingModel != nil {
				dropped = m.PendingModel.Done
				m.dropPending("")
			} else if isOther {
				m.dropPending("")
			}
			m.view.thread.ModelSelection = target // T3's own word on it can come after the next message
			if dropped != "" {
				done = strings.TrimSpace(done + " The switch to " + dropped + " is off.")
			}
			m.say(chat, done)
		case errors.As(err, &refused) && isOther:
			if kind := deferKind(err, m.hasOpenRun()); kind != "" {
				m.savePending(chat, target, from, label, kind, isRetry)
				m.checkPending()
				if m.PendingModel != nil {
					wait = errModelWait
				}
				return
			}
			if isRetry {
				m.dropPending("")
			}
			m.say(chat, "T3 refused the "+what+": "+refused.Reason)
		case refused != nil:
			m.say(chat, "T3 refused the "+what+": "+refused.Reason)
		case isRetry && (errors.Is(err, t3.ErrDown) || errors.Is(err, t3.ErrLost)):
			m.checkPending()
			if m.PendingModel != nil {
				wait = errModelWait
			}
			return
		default:
			if isRetry {
				m.dropPending("")
			}
			m.say(chat, "T3 can't be reached; look there whether the "+what+" changed.")
		}
		m.checkPending()
		if isOther && refused == nil { // without an answer T3 may have done it
			m.leaveAgent()
		}
	})
	return err == nil, wait
}

var (
	errGone      = errors.New("the thread is archived or deleted")
	errOther     = errors.New("this T3 lacks what C3 needs to deliver")
	errElsewhere = errors.New("the message came from a chat that the thread doesn't have now")
	errFull      = errors.New("the thread has full access and T3 doesn't take it away now")
	errOldBroker = errors.New("the broker's queue: it is from an older C3; restart it")
	errHeld      = errors.New("the chat stopped the thread, and hasn't written since")
	errModelWait = errors.New("waiting to switch the agent")
)

// dispatch sends messages to the agent: raw as it is, or else each in a block of its own.
func (m *member) dispatch(ctx context.Context, chat *chatState, send handover, messages []c3types.Inbound, raw string) error {
	switchWait := m.tryPendingModel(ctx) != nil
	thread := m.known()
	var isFresh, needsSheet, hasQuestion, hasGuests, hasBegunAnew, sessionReset bool
	var notice string
	var to *chatState              // who gets the answer: the agent is to know the rules of that one
	var place, more, spoken string // the chat as the agent knows it, how to name it where there are others, and whether it is heard
	var lost []string
	if !m.hasStill(chat) {
		return errElsewhere
	}
	isOwners := isOwnID(messagePrefix + send.ID)
	m.locked(func() {
		agent := m.view.thread.ModelSelection.InstanceID
		if to = chat; allOf(messages, isOwn) {
			to = answersFor(chat, m.chatAt(m.Output))
		}
		if agent != "" && to.Agent != agent { // it knows nothing of this chat, or that isn't known
			if to.Agent != "" {
				m.hasTools.Store(false)
			}
			to.NeedsSheet, to.Agent, m.isChanged = true, "", true
		}
		send.Agent = cmp.Or(send.Agent, agent)
		isFresh, needsSheet, hasQuestion, notice, lost = m.IsFresh || send.IsFresh, to.NeedsSheet || m.IsFresh || send.IsFresh, m.hasQuestion(), to.Notice, slices.Clone(m.Lost)
		hasGuests = slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests) || slices.ContainsFunc(messages, isFromGuest)
		if m.needsSessionReset(chat, isOwners, hasGuests) {
			sessionReset = !isFresh
			isFresh, needsSheet = true, true
		}
		hasBegunAnew = isFresh || m.Fresh != ""
		spoken = to.Spoken
		if place = chat.selector(); len(m.Chats) > 1 {
			more = place
		}
		if send.Rules = ""; to != chat {
			more, send.Rules = to.selector(), to.Route
		}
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
	mode, _, err := m.settleAccess(ctx, messages, send.after == nil) // the owner's yes waits for the owner's own next message
	if err != nil {
		return err
	}
	checked := m.known() // only this agent, in this mode, may get it
	if checked.ModelSelection.InstanceID != thread.ModelSelection.InstanceID || checked.RuntimeMode != mode {
		return t3.ErrDown
	}
	if !m.hasStill(chat) { // T3 can take a while to change the mode
		return errElsewhere
	}
	if err := m.resume(ctx, chat, messages); err != nil {
		return err
	}
	canBarge, err := m.makeWay(ctx, chat, send, messages, mode)
	if err != nil {
		return err
	}
	text := raw
	var attachments = []t3.Attachment{}
	about := note{Channel: place, AnswerOn: more, Spoken: spoken, Lost: lost}
	if chat.isTelegram() {
		about.Topic = m.places()[chat.Route].Name
	}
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
				about.Files = withFile(about.Files, word, attachment.Kind)
			case file.ID != "":
				attachments = append(attachments, file)
			}
		}
	}
	var records map[string]any
	if raw == "" {
		wantsReply := sheetMode(driver, mode, to.isBoard())
		effectiveSheet := wantsReply
		if driver == "antigravity" && !to.isBoard() && (send.SheetReply == sheetReplyAsked || wantsReply == sheetReplyAsked) {
			effectiveSheet = sheetReplyAsked
		}
		manual := m.manual(to)
		current := sheetDigest(manual, effectiveSheet, to.isBoard())
		m.locked(func() {
			isKnown := to.isBoard() || m.caps[to.channel()] != nil // else the sheet would say that the chat can show nothing
			needsSheet = needsSheet || to.SheetReply != effectiveSheet || isKnown && to.SheetDigest != current
			switch {
			case !needsSheet:
				current = to.SheetDigest
			case send.SheetDigest != "" && send.SheetDigest != current: // T3 can have the first try, with the sheet of then
				current = sheetInDoubt
			}
		})
		send.SheetReply, send.SheetDigest = effectiveSheet, current
		if needsSheet {
			about.Notice, about.Rules = notice, sheetFor(manual, effectiveSheet, m.hasTools.Load(), to.isBoard())
			if !hasBegunAnew && !hasGuests {
				if earlier := m.earlierNote(ctx, driver); earlier != "" {
					about.Rules += "\n\n" + earlier
				}
			}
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
	if raw == "" && isOwners { // T3 names a thread that has no message and no name yet
		payload["titleSeed"] = titleOf(&messages[0])
	}
	isApart := false
	m.locked(func() {
		if send.IsNow {
			isApart = !isOwners || m.isClosed(chat, mode)
		} else {
			isApart = !isOwners || m.mustWait(chat, mode)
		}
	}) // a guest doesn't interrupt the owner's turn, nor get its answer; a page doesn't either
	send.IsFresh = isFresh
	switch {
	case isFresh:
		payload["freshContext"] = true
	case raw == "" && send.IsNow && canBarge && !isApart && !hasQuestion: // explicit /now barge-in: T3 puts it into the turn at work, if there is one
		payload["deliveryIntent"] = "auto"
	}
	// Before T3 has it: the turn at work can end while T3 takes this in.
	if !isOwners {
		m.locked(func() { m.nonOwnerSending++ })
		defer func() {
			m.locked(func() { m.nonOwnerSending-- })
			m.syncPolicy()
		}()
		if err := m.syncPolicyFalseAndWait(ctx); err != nil {
			m.locked(func() { m.overtaking = "" })
			return err
		}
	}
	var isElsewhere, isOther bool
	if err := m.change(func() {
		hasGuestsNow := slices.ContainsFunc(m.Chats, (*chatState).mayHaveGuests) || slices.ContainsFunc(messages, isFromGuest)
		needsLateSessionReset := !isFresh && m.needsSessionReset(chat, isOwners, hasGuestsNow)
		isElsewhere, isOther = !m.takesFrom(chat), m.view.thread.ModelSelection.InstanceID != checked.ModelSelection.InstanceID || m.view.thread.RuntimeMode != checked.RuntimeMode || !m.isCurrent || !switchWait && m.canSwitchPending() || needsLateSessionReset || send.after != nil && !m.isNextToSend(send.after)
		if isElsewhere || isOther { // files take a while
			m.overtaking = ""
			return
		}
		chat.HasGuests = chat.HasGuests || slices.ContainsFunc(messages, isGuestsOwn)
		if chat.Pending, m.isChanged = messagePrefix+send.ID, true; send.Keys != nil {
			chat.Trying = &send
		}
		if raw == "" && !to.isBoard() && send.SheetReply != "" {
			m.setRunSheet(messagePrefix+send.ID, send.SheetReply)
		}
		if send.after != nil {
			m.setRunSheet(messagePrefix+send.ID, cmp.Or(m.RunSheet[send.after.RunID], to.SheetReply, sheetMode(driver, mode, to.isBoard())))
			if denied := m.deniedFiles(send.after.RunID); len(denied) > 0 {
				m.DeniedFiles[messagePrefix+send.ID] = denied
			}
			if m.notedMsgs == nil {
				m.notedMsgs = map[string]bool{}
			}
			m.notedMsgs[messagePrefix+send.ID] = true // nobody wrote it, so it is on no card of what waits
		}
		if len(messages) > 0 {
			remember(&chat.Asked, asked{messagePrefix + send.ID, messages[len(messages)-1].MessageID})
			if allOf(messages, isNoted) {
				if m.notedMsgs == nil {
					m.notedMsgs = map[string]bool{}
				}
				m.notedMsgs[messagePrefix+send.ID] = true
				if !slices.Contains(m.Noted, messagePrefix+send.ID) {
					remember(&m.Noted, messagePrefix+send.ID)
				}
			}
		}
	}); err != nil {
		return err
	}
	switch {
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
			delete(m.RunSheet, messagePrefix+send.ID)
			if len(m.RunSheet) == 0 {
				m.RunSheet = nil
			}
			m.Refused, m.refusal, m.isChanged = m.Refused+1, send.Keys, true
		case err == nil:
			if m.landed(send); send.after != nil {
				m.hasSentOn(send.after.RequestID) // together with what follows, which would count as newer
			}
			if sessionReset {
				m.say(chat, "C3 started a fresh context before this message to clear an earlier session approval.")
			}
			m.Lost = slices.DeleteFunc(m.Lost, func(name string) bool { return raw == "" && slices.Contains(lost, name) })
			if a := m.Access; a != nil && a.IsInDoubt {
				a.Later, m.isChanged = messagePrefix+send.ID, true
			}
			if !m.isShown(messagePrefix + send.ID) {
				m.unseen = append(m.unseen, messagePrefix+send.ID)
			}
			if payload["deliveryIntent"] == nil && isOwners && !m.hasRunOf(messagePrefix+send.ID) {
				m.queued = messagePrefix + send.ID
			}
		}
	})
	return errors.Join(err, saved)
}

// mustWait says whether a chat's own message gets a turn of its own while another is at work.
func (c *conversation) mustWait(chat *chatState, mode string) bool {
	return c.isQueueing(chat) || c.isClosed(chat, mode)
}

// isClosed says whether the turn at work isn't one for a chat's message to go into.
func (c *conversation) isClosed(chat *chatState, mode string) bool {
	isFullRun := mode != fullMode && c.FullRun != "" && c.FullRun == c.latest(isAtWork) // it has more power than the thread now
	return isFullRun || c.isApart(chat, c.currentRun())
}

// resume lets what T3 holds back go before the next message, as T3's own apps do. A guest's message or a page's lets go
// only what isn't the owner's own.
func (m *member) resume(ctx context.Context, chat *chatState, messages []c3types.Inbound) error {
	var held []string
	m.locked(func() { held = m.held() })
	messages = slices.DeleteFunc(slices.Clone(messages), func(in c3types.Inbound) bool { return in.IsEvent() })
	if len(held) == 0 || len(messages) == 0 || !allOf(messages, isOwn) && slices.ContainsFunc(held, isOwnID) {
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

// isOwn says whether a message is an operator's own word: no guest has a part in it, and no page's script sent it. All
// that needs the owner's word asks this.
func isOwn(in c3types.Inbound) bool { return markOf(in) == "" }

// markOf says in a message's id in T3 whose words it has.
func markOf(in c3types.Inbound) string {
	switch {
	case isFromGuest(in):
		return guestMark
	case in.FromPage:
		return pageMark
	}
	return ""
}

func routeOf(in *c3types.Inbound) string { return ipc.RouteID(in.Channel, in.ChatID, in.TopicID) }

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
	if _, err := r.providers(ctx); err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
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
	if result.IsError {
		return file, notFetched(attachment.Kind, path), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return file, notFetched(attachment.Kind, err.Error()), nil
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

const (
	reasonLimit = 500 // characters of the broker's words on a file; those on one that is too large have the way out at their end
	offerUpload = "Don't try again: offer the user a link for it from the `upload_link` tool, which takes larger files."
)

var (
	// botToken matches the token in an address of Telegram's. The broker takes it out of its errors; this is in case one slips
	// through.
	botToken = regexp.MustCompile(`\d{5,}:[\w-]{20,}`)
	// isTooLarge matches how the broker, Telegram and C3's channels say that a file is over the limit for downloads.
	isTooLarge = regexp.MustCompile(`(?i)too (?:big|large)|download limit`)
)

// notFetched tells the agent why a file from the chat isn't there, in the broker's words, and what helps if it is too large.
func notFetched(kind, reason string) string {
	reason = botToken.ReplaceAllString(strings.Join(strings.Fields(reason), " "), "<redacted>")
	hint := isTooLarge.MatchString(reason)
	if runes := []rune(reason); len(runes) > reasonLimit {
		reason = string(runes[:reasonLimit-1]) + "…"
	}
	note := "The " + kind + " could not be fetched from the chat"
	if reason = strings.TrimRight(reason, "."); reason != "" {
		note += ": " + reason
	}
	if hint && !strings.Contains(reason, "upload_link") {
		note += ". " + strings.TrimSuffix(offerUpload, ".")
	}
	return "(" + note + ".)"
}

// withFile adds what is to say of a file. For one that shares its kind and its reason with an earlier one, it says so in a few
// words, as many files that are too large would fill the note. They stand below that one: below another they'd be about that.
func withFile(files []string, word, kind string) []string {
	if at := slices.Index(files, word); at >= 0 {
		return slices.Insert(files, at+1, "(The same goes for another "+kind+".)")
	}
	return append(files, word)
}

// cutName keeps a file's name within the 255 characters T3 takes, and its extension.
func cutName(name string) string {
	runes, extension := []rune(name), []rune(filepath.Ext(name))
	if len(runes) <= 255 || len(extension) > 20 {
		return string(runes[:min(len(runes), 255)])
	}
	return string(runes[:255-len(extension)]) + string(extension)
}

// catchUp hands over what waits in the broker's queue. A voice note without words yet holds up what follows it, until the
// next push.
func (m *member) catchUp(ctx context.Context) error {
	asked := m.asked.Load() // a connect that comes in between asks for another look
	isMore, err := m.takeWaiting(ctx)
	if !isMore && err == nil {
		m.caught.Store(asked)
	}
	return err
}

func (m *member) takeWaiting(ctx context.Context) (isMore bool, err error) {
	var chats []*chatState
	m.locked(func() {
		chats = slices.DeleteFunc(slices.Clone(m.Chats), func(chat *chatState) bool { return chat.isLeaving })
	})
	var all, ready []c3types.Inbound
	var others, members []ipc.FetchReceiptMember // of all, and of those that are ready
	isPushed := func(from lane) (is bool) {
		m.locked(func() {
			is = slices.ContainsFunc(m.pushed, func(push *ipc.InboundMsg) bool { return m.laneOf(&push.Inbound) == from })
		})
		return is
	}
	stuck := map[lane]bool{}
	for _, chat := range chats {
		waiting, known, err := m.fetch(ctx, chat, 1000) // what stops or lifts the first ones can stand far behind
		if err != nil {
			return false, err
		}
		all, others = append(all, waiting...), append(others, known...)
		for i, in := range waiting[:min(len(waiting), 50, max(1, 150/len(chats)))] { // Handed keeps 200, and a retry needs them all
			switch from := (lane{chat, markOf(in)}); {
			case stuck[from]:
			case isUnheard(in): // a push doesn't wait for the words, so what is older than it can't either
				stuck[from] = !isPushed(from)
			default:
				ready, members = append(ready, in), append(members, known[i])
			}
		}
	}
	m.stuck = stuck
	if len(ready) == 0 {
		return false, nil
	}
	held := m.handOverOrStop(ctx, ready, all)
	m.finishHanded() // the broker pushed some of these as well, and Handed forgets them before a long queue is through
	done := members  // no others: the queue can have changed in between
	m.locked(func() {
		if held == nil {
			return
		}
		done = nil
		for i := range all { // a /stop can stand far behind what it holds back
			if m.isHanded(&all[i]) {
				done = append(done, others[i])
			}
		}
		if errors.Is(held, errHeld) && allOf(all, func(in c3types.Inbound) bool { return m.isStopped(&in) || m.isHanded(&in) }) {
			held = nil // until somebody writes in one of these chats, another look would find the same
		}
	})
	if len(done) == 0 {
		return false, held
	}
	last := m.took
	m.took = done
	if err := m.session.Take(m.conn, m.took); err != nil {
		return false, err
	}
	if slices.ContainsFunc(m.took, func(member ipc.FetchReceiptMember) bool { return slices.Contains(last, member) }) {
		return false, errors.New("the broker's queue still has what was taken") // it can't write, and answers no take
	}
	return held == nil, held
}

// isStopped says whether a message waits because of a /stop, until its chat writes again.
func (c *conversation) isStopped(in *c3types.Inbound) bool {
	chat := c.chatOf(in)
	return chat != nil && chat.StoppedAt != 0
}

// handOverOrStop is handOver, but a /stop doesn't wait behind a message that T3 doesn't take. After it, what came
// before stays where it is until its chat writes again: the ids of two chats can't be compared. queue is all that is
// known to wait, messages among it.
func (m *member) handOverOrStop(ctx context.Context, messages, queue []c3types.Inbound) error {
	ready := messages
	_ = m.change(func() {
		if queue != nil { // else a guest could let go what the owner wrote, which nobody has looked at
			m.lift(queue)
		}
		ready = slices.DeleteFunc(slices.Clone(messages), func(in c3types.Inbound) bool { return m.isStopped(&in) })
	})
	err := m.handOver(ctx, ready)
	if err == nil && len(ready) == len(messages) {
		return nil
	}
	if err == nil { // what is held may have another /stop among it
		err = errHeld
	}
	var all, stops []c3types.Inbound
	m.locked(func() {
		all = m.thatWait(queue) // a /stop can have come while T3 didn't answer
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
	_ = m.change(func() {
		stoppedAt := map[*chatState]int64{}
		for _, stop := range stops {
			m.markHanded(keysOf(&stop))
			chat := m.chatOf(&stop)
			stoppedAt[chat] = max(stoppedAt[chat], stop.MessageID)
		}
		for _, in := range all { // a chat without a /stop of its own is held back as far as it has written
			if chat := m.chatOf(&in); !slices.ContainsFunc(stops, func(stop c3types.Inbound) bool { return m.chatOf(&stop) == chat }) &&
				!slices.Contains(m.Handed, keysOf(&in)[0]) {
				stoppedAt[chat] = max(stoppedAt[chat], in.MessageID)
			}
		}
		for _, chat := range m.Chats {
			if last := stoppedAt[chat]; last != 0 && !m.isLifted(chat, all, last) {
				chat.StoppedAt, m.overtaking, m.isChanged = max(chat.StoppedAt, last), "", true
				m.tellWaiting(chat, ", because the turn was stopped")
			}
		}
	})
	m.finishHanded()
	return errHeld
}

// thatWait are the messages that are known to wait, one by one.
func (m *member) thatWait(queue []c3types.Inbound) (all []c3types.Inbound) {
	for _, in := range queue {
		all = append(all, unmerged(in)...)
	}
	for _, push := range m.pushed {
		all = append(all, unmerged(push.Inbound)...)
	}
	return all
}

// lift lets go what a /stop holds back in the chats that have written since.
func (m *member) lift(queue []c3types.Inbound) {
	for _, chat := range m.Chats {
		if chat.StoppedAt != 0 && m.isLifted(chat, m.thatWait(queue), chat.StoppedAt) {
			chat.StoppedAt, m.isChanged = 0, true
		}
	}
}

func (m *member) isLifted(chat *chatState, waiting []c3types.Inbound, stop int64) bool {
	return isLifted(slices.DeleteFunc(slices.Clone(waiting), func(in c3types.Inbound) bool { return m.chatOf(&in) != chat }), stop)
}

// isLifted says whether somebody wrote after a /stop, so that what waits from before it goes in. A guest's word or a
// page's is enough only for what isn't the owner's own.
func isLifted(messages []c3types.Inbound, stop int64) bool {
	isOwners := func(in c3types.Inbound) bool { return isOwn(in) && !in.IsEvent() }
	word := func(in c3types.Inbound) string { word, _ := commandOf(&in); return strings.ToLower(word) }
	hasOwners := slices.ContainsFunc(messages, func(in c3types.Inbound) bool { return in.MessageID <= stop && isOwners(in) && word(in) != "stop" })
	return slices.ContainsFunc(messages, func(in c3types.Inbound) bool {
		return in.MessageID > stop && !in.IsEvent() && word(in) != "stop" && (isOwners(in) || !hasOwners)
	})
}

// isUnheard says whether an inbound holds a voice note that has no words yet. The broker sends it again then.
func isUnheard(in c3types.Inbound) bool {
	return slices.ContainsFunc(in.Attachments, func(attachment c3types.Attachment) bool {
		return attachment.Kind == "voice" && strings.Contains(in.Text, "[voice note "+attachment.FileID+": transcription in progress")
	})
}

// fetch looks at what waits in the broker's queue for a chat, and takes nothing.
func (m *member) fetch(ctx context.Context, chat *chatState, limit int) ([]c3types.Inbound, []ipc.FetchReceiptMember, error) {
	id := fmt.Sprint(m.session.NextID.Add(1))
	answers := make(chan ipc.FetchQueueResp, 1)
	m.session.FetchMu.Lock()
	m.session.Fetches[id] = answers
	m.session.FetchMu.Unlock()
	defer func() { m.session.FetchMu.Lock(); delete(m.session.Fetches, id); m.session.FetchMu.Unlock() }()
	if err := m.conn.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: id, Channel: chat.Route, Limit: limit, Identities: true}); err != nil {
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
