package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"crypto/rand"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
)

// noteKind is C3's own kind of T3 context. T3 hands such a record to the agent, after the message, and its windows
// show only the label that stands for it. So the chat's words are all that people read there.
const noteKind = "c3-chat"

// note is what the agent has to know about messages from the chat, beside their words.
type note struct {
	Channel  string   `json:"channel"`
	Topic    string   `json:"topic,omitempty"`
	AnswerOn string   `json:"answer_with_channel,omitempty"` // where the thread has other chats too
	Spoken   string   `json:"spoken_replies,omitempty"`      // whether the web chat reads answers aloud
	Lost     []string `json:"chats_that_this_thread_no_longer_has,omitempty"`
	Button   string   `json:"button,omitempty"` // the user tapped it, and the words are C3's for that
	Messages []origin `json:"messages,omitempty"`
	Files    []string `json:"files,omitempty"` // what C3 has to say about files that T3 didn't take
	Notice   string   `json:"notice,omitempty"`
	Rules    string   `json:"rules,omitempty"`
}

// origin says where a message comes from.
type origin struct {
	MessageID int64      `json:"message_id,omitempty"`
	SentAt    string     `json:"sent_at,omitempty"` // it may have waited long
	From      string     `json:"from,omitempty"`
	Event     string     `json:"event,omitempty"`
	ReplyTo   *repliedTo `json:"reply_to,omitempty"`
	Forwarded string     `json:"forwarded_from,omitempty"`
	Files     []fileRef  `json:"attachments,omitempty"`
	IsTest    bool       `json:"test_injected,omitempty"`
}

type repliedTo struct {
	MessageID int64  `json:"message_id"`
	From      string `json:"from,omitempty"`
	Text      string `json:"text,omitempty"`
}

type fileRef struct {
	Kind      string `json:"kind"`
	FileID    string `json:"file_id"`
	MessageID int64  `json:"message_id,omitempty"`
}

func originOf(in *c3types.Inbound) origin {
	from := origin{MessageID: in.MessageID, From: nameOf(in.Sender), Event: string(in.Kind), IsTest: in.TestInjected}
	if in.FromPage {
		from.From = "" // the page was open in somebody's browser, no more
	}
	if !in.Timestamp.IsZero() {
		from.SentAt = in.Timestamp.Local().Format(time.RFC3339)
	}
	if to := in.ReplyTo; to != nil {
		from.ReplyTo = &repliedTo{to.MessageID, nameOf(to.User), to.Text}
	}
	if in.ForwardOrigin != nil && len(in.Merged) == 0 { // else each part says so itself
		from.Forwarded = in.ForwardOrigin.Name
	}
	for _, file := range in.Attachments {
		from.Files = append(from.Files, fileRef{file.Kind, file.FileID, file.SourceMessageID})
	}
	return from
}

func nameOf(sender c3types.Sender) string {
	switch {
	case sender.Username != "":
		return "@" + sender.Username
	case sender.UserID != 0:
		return fmt.Sprintf("uid=%d", sender.UserID)
	}
	return ""
}

func asJSON(value any) string {
	text, _ := json.Marshal(value)
	return string(text)
}

// over puts a note above the words that it is about, and returns the context that T3 takes with them. It comes
// first, because an open code fence in the words would hide what follows from T3.
func (n note) over(text string) (string, map[string]any) {
	label := strings.ReplaceAll(cmp.Or(n.Channel, "chat"), ":", " ")
	label = strings.ToUpper(label[:1]) + label[1:]
	id := "c3-" + rand.Text() // nobody in the chat can name it
	record := map[string]any{"version": 1, "contextId": id, "label": label, "kind": noteKind, "payload": n}
	return fmt.Sprintf("[%s](t3-context://v1/%s/%s)\n\n%s", label, noteKind, id, text),
		map[string]any{"version": 1, "records": []any{record}}
}

// linkOfNote matches what over puts above the words.
var linkOfNote = regexp.MustCompile(`^\[[^\]\n]*\]\(t3-context://v1/` + noteKind + `/\w[\w-]*\)\n\n`)

var (
	// ofT3 matches what opens or ends a block of context as T3 writes it for the agent, or one of C3's elsewhere.
	// The last group is the rest of a longer name, such as <Context.Provider>, which is somebody's code.
	ofT3 = regexp.MustCompile(`(?i)<\s*/?\s*(?:t3_context|channel|context([\w.:-]*))`)
	// linkOfT3 matches the links that T3 turns into blocks: one can hold a quote with a comment of "the user".
	linkOfT3 = regexp.MustCompile(`(?i)(t3-(?:context|citation|thread)):`)
)

// inText returns a text from the chat such that nothing in it can pass for a note of C3's, or become one of T3's.
func inText(text string) string {
	text = ofT3.ReplaceAllStringFunc(text, func(tag string) string {
		if ofT3.FindStringSubmatch(tag)[1] != "" {
			return tag
		}
		return "&lt;" + tag[1:]
	})
	return linkOfT3.ReplaceAllString(text, "$1&#58;")
}

// words are a chat message as people read it. What a page's script sent can say anything, also what C3 writes when the
// owner taps, so it is one quote.
func words(in *c3types.Inbound) string {
	if in.FromPage {
		sent := *in
		sent.FromPage = false
		return "A page you wrote sent this, not the user:\n" + fmt.Sprintf("%q", words(&sent))
	}
	var parts []string
	for _, source := range in.Merged { // what the broker put together because it came at once
		if source.Text == "" {
			continue
		}
		by := ""
		if source.Sender.UserID != in.Sender.UserID {
			by = " " + nameOf(source.Sender)
		}
		text := c3types.RenderInboundBody(&c3types.Inbound{Channel: in.Channel, MessageID: source.MessageID, Text: source.Text})
		parts = append(parts, fmt.Sprintf("[msg %d%s] %s", source.MessageID, by, ofSender(text, source.ForwardOrigin)))
	}
	if len(parts) > 0 {
		return inText(strings.Join(parts, "\n"))
	}
	text := c3types.RenderInboundBody(in)
	switch {
	case in.Kind == c3types.InboundPollResult: // it can close by itself, and Claude's own check reads this as the user's message
		text = "A poll of yours is over. Its words are your own; only the votes are the chat's.\n" + fmt.Sprintf("%q", adaptercore.RenderEventContent(in))
	case in.IsEvent():
		text = adaptercore.RenderEventContent(in)
	case text == "" && len(in.Attachments) > 0:
		text = c3types.AttachmentBodyLabel(in.Attachments)
	case text == "":
		text = "(no content)"
	}
	return inText(ofSender(text, in.ForwardOrigin))
}

// unnamed is T3's own name for a thread without one. As a message's suggestion it has T3 make a name from the
// message all the same.
const unnamed = "New thread"

// titleOf is a name for a thread that begins with a message, until T3 has made a better one from it.
func titleOf(in *c3types.Inbound) string {
	if in.IsEvent() { // the words are C3's
		return unnamed
	}
	bare := *in
	bare.ForwardOrigin = nil
	if at := slices.IndexFunc(in.Merged, func(part c3types.MergedSource) bool { return part.Text != "" }); at >= 0 {
		bare.Text, bare.Merged = in.Merged[at].Text, nil
	}
	title := strings.TrimPrefix(strings.Join(strings.Fields(words(&bare)), " "), "[Transcribed voice]: ")
	isSeen := strings.ContainsFunc(title, func(r rune) bool { return unicode.IsGraphic(r) && !unicode.IsSpace(r) })
	if !isSeen || strings.HasPrefix(strings.TrimPrefix(title, "⚠️ "), "[voice ") { // T3 refuses a message with an empty one
		return unnamed
	}
	if runes := []rune(title); len(runes) > 60 {
		title = string(runes[:59]) + "…"
	}
	return title
}

// ofSender guards one message's text: no line in it can read as another message, and what the sender only passes on
// is marked on every line.
func ofSender(text string, from *c3types.ForwardOrigin) string {
	if c3types.BodyCouldForgeLine(text, []string{"[msg", "(forwarded"}) {
		text = fmt.Sprintf("%q", text)
	}
	if from == nil {
		return text
	}
	lines := strings.Map(func(r rune) rune {
		if c3types.IsLineBreak(r) {
			return '\n'
		}
		return r
	}, strings.ReplaceAll(text, "\r\n", "\n"))
	return fmt.Sprintf("(forwarded from %q)\n> %s", from.Name, strings.ReplaceAll(lines, "\n", "\n> "))
}

// inOne joins messages, each under its number if there are several. None can hold a line that reads as another's.
func inOne(messages []c3types.Inbound, parts []string) string {
	if len(messages) == 1 {
		return parts[0]
	}
	var lines []string
	for i, part := range parts {
		if len(messages[i].Merged) == 0 { // else its parts have their numbers
			part = fmt.Sprintf("[msg %d] %s", messages[i].MessageID, part)
		}
		lines = append(lines, part)
	}
	return strings.Join(lines, "\n\n")
}
