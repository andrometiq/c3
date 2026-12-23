package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"html"
	"mime"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	howToAnswer = "Answer with `reply`; if you don't have it or it is refused, write your final answer for this chat."
	withoutTool = "If you have no `reply` tool here, you can't send files or use C3's other tools in this thread. Mention that only when it matters; your final answer is passed on to the chat."
)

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
		keys = append(keys, digest(fmt.Sprintf("%s\n%d\n%d\n%d\n%s", in.Channel, in.ChatID, topic, source.MessageID, source.Text)))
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

// batches splits messages into what goes to T3 together: a command alone, others with their neighbours.
func batches(messages []c3types.Inbound) [][]c3types.Inbound {
	var single []c3types.Inbound
	for _, in := range messages {
		parts := unmerged(in)
		if !slices.ContainsFunc(parts, func(part c3types.Inbound) bool { word, _ := commandOf(&part); return word != "" }) {
			parts = []c3types.Inbound{in}
		}
		single = append(single, parts...)
	}
	var all [][]c3types.Inbound
	isAfterCommand := true
	for _, in := range single {
		word, _ := commandOf(&in)
		if word != "" || isAfterCommand {
			all = append(all, nil)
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

var channelTag = regexp.MustCompile(`(?i)<(\s*/?\s*channel)`)

// block is a chat message as the agent reads it. Nothing in it can end it early or open another.
func block(in *c3types.Inbound, topic string) string {
	body := c3types.RenderQueuedInbound(in)
	if in.IsEvent() {
		body = adaptercore.RenderEventContent(in) + "\n" + adaptercore.EventMetaLine(in)
	}
	return fmt.Sprintf("<channel source=\"c3\" topic=\"%s\" message_id=\"%d\">\n%s\n</channel>",
		html.EscapeString(topic), in.MessageID, channelTag.ReplaceAllString(body, "&lt;$1"))
}

// sheet tells the agent what this chat can show, and what it can't do itself without C3's tools.
func sheet(capabilities c3types.Capabilities, hasTools bool) string {
	text := capability.GuidanceFor(capabilities)
	if !hasTools {
		text = withoutTool + "\n\n" + text
	}
	runes := []rune(text)
	return string(runes[:min(len(runes), mode.MaxInstructionsRunes)])
}

// handOver gives messages from the chat to T3, or does what they ask of C3. It returns nil once T3 has them.
func (m *member) handOver(ctx context.Context, messages []c3types.Inbound) error {
	m.handing.Lock()
	defer m.handing.Unlock()
	for _, batch := range batches(messages) {
		var keys []string
		var isLoose bool
		m.locked(func() {
			isLoose = m.IsLoose
			batch = slices.DeleteFunc(batch, func(in c3types.Inbound) bool {
				return !slices.ContainsFunc(keysOf(&in), func(key string) bool { return !slices.Contains(m.Handed, key) })
			})
		})
		if isLoose {
			return errApart
		}
		if len(batch) == 0 {
			continue
		}
		for i := range batch {
			keys = append(keys, keysOf(&batch[i])...)
		}
		send := handover{ID: digest(strings.Join(keys, "\n")), Keys: keys}
		if slices.ContainsFunc(batch, isFromGuest) {
			send.ID = guestMark + send.ID
		}
		word, rest := commandOf(&batch[0])
		send.IsRaw = word != ""
		var err error
		var isAnswer bool
		if send.IsRaw {
			err = m.command(ctx, send, batch[0], word, rest)
		} else if isAnswer, err = m.takeAnswer(ctx, send, batch); err == nil && !isAnswer {
			err = m.dispatch(ctx, send, batch, "")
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

// landed notes that T3 has the message it was given last.
func (c *conversation) landed() {
	c.markHanded(c.Trying.Keys)
	c.NeedsSheet = c.NeedsSheet && c.Trying.IsRaw
	c.Trying, c.IsFresh, c.isChanged = nil, false, true
}

// command does what a slash command asks of C3, and leaves any other to the agent.
func (m *member) command(ctx context.Context, send handover, in c3types.Inbound, word, rest string) error {
	switch strings.ToLower(word) {
	case "stop":
		m.locked(func() { m.stopped = m.currentRun() })
		return m.order(ctx, send, "/stop", "thread.stop", nil, "Stopped.")
	case "new", "clear":
		if _, off := m.server.Offers(); off[t3.FreshContext] != "" {
			m.change(func() { m.say("This T3 can't empty the context; start a new thread there.") })
			return nil
		}
		m.change(func() { m.IsFresh, m.NeedsSheet, m.isChanged = true, true, true })
		if rest == "" && len(in.Attachments) == 0 {
			m.change(func() { m.say("Your next message starts with an empty context.") })
			return nil
		}
		in.Text, send.IsRaw = rest, false
		return m.dispatch(ctx, send, []c3types.Inbound{in}, "")
	case "model":
		m.working.Go(func() { m.chooseModel(ctx) })
		return nil
	}
	return m.dispatch(ctx, send, []c3types.Inbound{in}, strings.TrimSpace("/"+word+" "+rest))
}

// order has T3 do something to the thread, and says how that went.
func (m *member) order(ctx context.Context, send handover, name, kind string, fields map[string]any, done string) error {
	payload := map[string]any{"type": kind, "commandId": "c3:cmd:" + send.ID, "threadId": m.id}
	for field, value := range fields {
		payload[field] = value
	}
	var refused *t3.CallError
	err := m.server.Call(ctx, "orchestration.dispatchCommand", payload, nil)
	switch {
	case errors.As(err, &refused):
		done = "T3 refused " + name + ": " + refused.Reason
	case err != nil:
		return err
	}
	m.change(func() { m.say(done) })
	return nil
}

// chooseModel lets the owner tap another model for the thread.
func (m *member) chooseModel(ctx context.Context) {
	var config struct { // T3 answers with its settings too; they are left where they are
		Providers []struct {
			InstanceID string
			Models     []struct {
				Slug, Name string
				IsLegacy   bool
			}
		}
	}
	if err := m.server.Call(ctx, "server.getConfig", map[string]any{}, &config); err != nil {
		m.change(func() { m.say("T3 didn't say which models it has. Try again.") })
		return
	}
	var instance, current string
	m.locked(func() {
		instance, current = m.view.thread.ModelSelection.InstanceID, m.view.thread.ModelSelection.Model
	})
	slugs, names := map[string]string{}, []any{}
	for _, provider := range config.Providers {
		for _, model := range provider.Models {
			if provider.InstanceID != instance || model.IsLegacy || slugs[model.Name] != "" {
				continue
			}
			slugs[model.Name] = model.Slug
			names = append(names, model.Name)
			if model.Slug == current {
				current = model.Name
			}
		}
	}
	if len(names) == 0 {
		m.change(func() { m.say("T3 lists no models for this thread.") })
		return
	}
	answer := m.session.Ask(ctx, m.conn, map[string]any{"question": "Which model for this thread? Now: " + current, "options": names}, askShownWithin, askAnsweredWithin)
	name := resultText(answer)
	if answer.IsError {
		m.change(func() { m.say("The models can't be shown: " + name) })
		return
	}
	if slugs[name] == "" { // nobody tapped
		return
	}
	selection := map[string]any{"modelSelection": map[string]string{"instanceId": instance, "model": slugs[name]}}
	if err := m.order(ctx, handover{ID: rand.Text()}, "the model", "thread.model-selection.set", selection, "This thread now uses "+name+"."); err != nil {
		m.change(func() { m.say("T3 can't be reached; the model stays.") })
	}
}

var (
	errGone  = errors.New("the thread is archived or deleted")
	errOther = errors.New("this T3 lacks what C3 needs to deliver")
	errApart = errors.New("the thread has no topic any more")
)

// dispatch sends messages to the agent: raw as it is, or else each in a block of its own.
func (m *member) dispatch(ctx context.Context, send handover, messages []c3types.Inbound, raw string) error {
	thread := m.known()
	var isFresh, needsSheet, hasQuestion bool
	var notice string
	m.locked(func() {
		isFresh, needsSheet, hasQuestion, notice = m.IsFresh, m.NeedsSheet, m.hasQuestion(), m.Notice
	})
	if thread.ArchivedAt != "" || thread.DeletedAt != "" {
		return errGone
	}
	if _, off := m.server.Offers(); off[t3.Delivery] != "" {
		return errOther
	}
	if err := m.askBeforeActing(ctx, thread, send); err != nil {
		return err
	}
	if err := m.makeWay(ctx, send, messages); err != nil {
		return err
	}
	text := raw
	var attachments = []t3.Attachment{}
	for i := range messages {
		if raw == "" {
			text += block(&messages[i], m.topic()) + "\n"
		}
		for _, attachment := range messages[i].Attachments {
			file, note, err := m.upload(ctx, attachment)
			switch {
			case err != nil:
				return err
			case note != "":
				text += note + "\n"
			case file.ID != "":
				attachments = append(attachments, file)
			}
		}
	}
	if raw == "" {
		text += "\n" + howToAnswer
		if needsSheet {
			if notice != "" {
				text += "\n\n" + notice
			}
			text += "\n\n" + sheet(m.capabilities(), m.hasTools.Load())
		}
	}
	payload := map[string]any{"type": "message.dispatch", "commandId": "c3:cmd:" + send.ID, "messageId": messagePrefix + send.ID,
		"threadId": m.id, "text": text, "attachments": attachments, "createdBy": "user", "creationSource": "mcp",
		"dispatchMode": map[string]string{"type": "queue_after_active"}}
	switch {
	case isFresh:
		payload["freshContext"] = true
	case raw == "" && !hasQuestion: // T3 lets no message into a turn that waits for an answer
		payload["deliveryIntent"] = "auto" // T3 puts it into the turn at work, if there is one
	}
	// Before T3 has it: the turn at work can end while T3 takes this in.
	var isLoose bool
	if err := m.change(func() {
		if isLoose = m.IsLoose; isLoose { // files take a while
			return
		}
		m.Trying, m.Pending, m.isChanged = &send, messagePrefix+send.ID, true
		if strings.HasPrefix(send.ID, guestMark) { // it may go into the turn at work
			m.hasGuest[m.currentRun()] = true
		}
	}); err != nil {
		return err
	}
	if isLoose {
		return errApart
	}
	if err := m.server.Call(ctx, "orchestration.dispatchCommand", payload, nil); err != nil {
		return err
	}
	return m.change(m.landed)
}

func isFromGuest(in c3types.Inbound) bool {
	return in.Sender.Guest != "" || slices.ContainsFunc(in.Merged, func(source c3types.MergedSource) bool { return source.Sender.Guest != "" })
}

func (m *member) known() (thread t3.Thread) {
	m.locked(func() { thread = m.view.thread })
	return thread
}

const nowAutoText = "This thread had full access. C3 set it to Auto, so risky steps are asked first; how much it asks depends on the agent."

// askBeforeActing takes full access from a thread that a chat steers.
func (m *member) askBeforeActing(ctx context.Context, thread t3.Thread, send handover) error {
	if thread.RuntimeMode != "full-access" {
		return nil
	}
	err := m.order(ctx, handover{ID: send.ID + ":auto"}, "the change to Auto", "thread.runtime-mode.set", map[string]any{"runtimeMode": "auto"},
		nowAutoText)
	if err == nil { // T3's own word on it can come after the next message
		m.locked(func() { m.view.thread.RuntimeMode = "auto" })
	}
	return err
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
	name := cutName(filepath.Base(strings.ReplaceAll(attachment.Name, `\`, "/")))
	if attachment.Name == "" {
		name = filepath.Base(path)
	}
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
	waiting, err := m.fetch(ctx, 50, false)
	if err != nil {
		return err
	}
	ready := slices.IndexFunc(waiting, isUnheard)
	if m.isStuck = ready >= 0; ready < 0 {
		ready = len(waiting)
	}
	if ready == 0 {
		m.isBehind.Store(false)
		return nil
	}
	if err := m.handOver(ctx, waiting[:ready]); err != nil {
		return err
	}
	taken, err := m.fetch(ctx, ready, true)
	if err != nil {
		return err
	}
	return m.handOver(ctx, taken) // the same ones, unless the queue changed in between
}

// isUnheard says whether an inbound holds a voice note that has no words yet. The broker sends it again then.
func isUnheard(in c3types.Inbound) bool {
	return strings.Contains(in.Text, ": transcription in progress") &&
		slices.ContainsFunc(in.Attachments, func(attachment c3types.Attachment) bool { return attachment.Kind == "voice" })
}

func (m *member) fetch(ctx context.Context, limit int, isTaking bool) ([]c3types.Inbound, error) {
	id := fmt.Sprint(m.session.NextID.Add(1))
	answers := make(chan ipc.FetchQueueResp, 1)
	m.session.FetchMu.Lock()
	m.session.Fetches[id] = answers
	m.session.FetchMu.Unlock()
	if err := m.conn.WriteJSON(ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: id, Limit: limit, Ack: isTaking}); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case answer := <-answers:
		if answer.Err != "" {
			return nil, errors.New("the broker's queue: " + answer.Err)
		}
		return answer.Messages, nil
	}
}
