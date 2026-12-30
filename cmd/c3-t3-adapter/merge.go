package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/t3"
)

// What T3 takes with one message, beside textLimit and noteLimit.
const (
	filesLimit  = 100
	imagesLimit = 80 << 20 // bytes of all its images
)

// queuedMessage is a message in T3's queue with all that the agent is to get, as T3 has it: somebody can have changed it in
// T3's window, and the thread's stream leaves out C3's note and the files.
type queuedMessage struct {
	run, id string
	model   t3.Model
	isFree  bool   // it takes the thread's model as it is when its turn begins
	words   string // below the link of C3's note
	about   note
	files   []json.RawMessage
	isPlain bool // else a part of it would be lost in another message: a command, a tap, a fresh start, or what T3's window put in
}

// readQueue returns those of some runs that still wait in T3, the next first.
func (m *member) readQueue(ctx context.Context, runs []t3.Run) (waiting []queuedMessage, err error) {
	var raw struct{ Runs, Messages json.RawMessage }
	if err := m.server.Call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": m.id, "fields": []string{"runs", "messages"}}, &raw); err != nil {
		if errors.Is(err, t3.ErrLost) || errors.Is(err, context.DeadlineExceeded) { // this only read, so there is no doubt
			err = t3.ErrDown
		}
		return nil, err
	}
	type message struct {
		ID, Text               string
		FollowsThreadSelection bool
		Attachments            []json.RawMessage
		Context                struct{ Records []json.RawMessage }
	}
	known, areRunsKnown := lenient[[]t3.Run](raw.Runs)
	messages, areMessagesKnown := lenient[[]message](raw.Messages)
	if !areRunsKnown || !areMessagesKnown {
		return nil, errors.New("C3 can't read T3's queue. Send them one by one from /t3 waiting")
	}
	for _, run := range runs {
		at := slices.IndexFunc(known, func(one t3.Run) bool { return one.ID == run.ID })
		if at < 0 || known[at].Status != "queued" {
			continue
		}
		one := queuedMessage{run: run.ID, id: run.UserMessageID, model: known[at].ModelSelection}
		if of := slices.IndexFunc(messages, func(m message) bool { return m.ID == one.id }); of >= 0 {
			from := messages[of]
			one.isFree, one.files = from.FollowsThreadSelection, from.Attachments
			one.words, one.about, one.isPlain = readNote(from.Text, from.Context.Records)
			one.isPlain = one.isPlain && !known[at].FreshContext
		}
		waiting = append(waiting, one)
	}
	return waiting, nil
}

// readNote takes a message apart again that over made. isWhole is false for any other.
func readNote(text string, records []json.RawMessage) (words string, about note, isWhole bool) {
	link := linkOfNote.FindString(text)
	if link == "" || len(records) != 1 {
		return text, about, false
	}
	record, isRead := lenient[struct {
		ContextID, Kind string
		Payload         json.RawMessage
	}](records[0])
	about, isNote := lenient[note](record.Payload)
	return text[len(link):], about, isRead && isNote && record.Kind == noteKind &&
		strings.HasSuffix(link, "/"+record.ContextID+")\n\n") && about.Button == "" && about.Channel != "" && len(about.Messages) > 0
}

// holds says whether another message is in this one already, whole. An edit has the number and time of the old message, so its
// words count only up to where the next message begins. What has no number or id is never the same as another.
func (q queuedMessage) holds(other queuedMessage) bool {
	return (strings.HasSuffix(q.words, underNumber(other)) || strings.Contains(q.words, underNumber(other)+"\n\n[msg ")) &&
		!slices.ContainsFunc(other.about.Messages, func(one origin) bool {
			return one.MessageID == 0 || !slices.ContainsFunc(q.about.Messages, func(mine origin) bool { return reflect.DeepEqual(mine, one) })
		}) &&
		!slices.ContainsFunc(other.files, func(one json.RawMessage) bool {
			return fileID(one) == "" || !slices.ContainsFunc(q.files, func(mine json.RawMessage) bool { return fileID(mine) == fileID(one) })
		})
}

func fileID(raw json.RawMessage) string {
	file, _ := lenient[t3.Attachment](raw)
	return file.ID
}

// merge makes one message of as many as go together, from the first on, as inOne does with what comes at once. count
// is how many those are: one that would lose something in another ends them, and so does a limit of T3's. A message
// that an earlier try has put into the first already counts too, but goes in no second time.
func merge(waiting []queuedMessage) (count int, all queuedMessage) {
	if len(waiting) == 0 || !waiting[0].isPlain {
		return min(len(waiting), 1), all
	}
	all = waiting[0]
	for count = 1; count < len(waiting); count++ {
		next := waiting[count]
		isSameModel := all.isFree && next.isFree || all.model.InstanceID != "" && reflect.DeepEqual(all.model, next.model)
		if !next.isPlain || !isSameModel || next.about.Channel != all.about.Channel {
			break
		}
		if all.holds(next) {
			continue
		}
		both := all
		both.words, both.about = underNumber(all)+"\n\n"+underNumber(next), all.about.with(next.about)
		both.files = slices.Concat(all.files, next.files)
		if !fitsT3(both) {
			break
		}
		all = both
	}
	return count, all
}

// underNumber puts the words of a message under its number in the chat, unless they have theirs. Nobody in the chat can
// begin a message like that (ofSender).
func underNumber(one queuedMessage) string {
	if strings.HasPrefix(one.words, "[msg ") {
		return one.words
	}
	return fmt.Sprintf("[msg %d] %s", one.about.Messages[0].MessageID, one.words)
}

// with is a note about the messages of two, the later one second. What only one of them can say is the later's.
func (n note) with(later note) note {
	both := later
	if later.Rules == "" {
		both.Rules, both.Notice = n.Rules, cmp.Or(later.Notice, n.Notice)
	}
	both.Messages = slices.Concat(n.Messages, later.Messages)
	both.Files = slices.Concat(n.Files, later.Files)
	both.Lost = slices.Clone(n.Lost)
	for _, name := range later.Lost {
		if !slices.Contains(both.Lost, name) {
			both.Lost = append(both.Lost, name)
		}
	}
	return both
}

// fitsT3 says whether T3 takes all of that as one message. It would drop a note that is too long without a word.
func fitsT3(one queuedMessage) bool {
	text, _ := one.about.over(one.words)
	if size(text) > textLimit || size(asJSON(one.about)) > noteLimit || len(one.files) > filesLimit {
		return false
	}
	images, ids := 0, map[string]bool{}
	for _, raw := range one.files {
		file, isRead := lenient[t3.Attachment](raw)
		if !isRead || file.ID == "" || ids[file.ID] {
			return false
		}
		if ids[file.ID] = true; file.Type == "image" || strings.HasPrefix(strings.ToLower(file.MIMEType), "image/") { // T3 counts a large one sent as a file too
			images += file.SizeBytes
		}
	}
	return images <= imagesLimit
}
