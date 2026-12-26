package broker

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// The lists of /t3's card: the recent threads with the older ones behind them, the archived ones, and those that /t3
// find found. A list only grows at its end, so a number on the card stays the same thread's.

const (
	t3ListArchived = "a" // in front of a thread's number; the recent ones have nothing there
	t3ListFound    = "f"

	t3PickBack = "back-" // and an archived thread's number: bring it back and connect it
)

// t3Place reads a list and a place in it, such as "12" or "a3".
func t3Place(text string) (list string, at int, ok bool) {
	if strings.HasPrefix(text, t3ListArchived) || strings.HasPrefix(text, t3ListFound) {
		list, text = text[:1], text[1:]
	}
	number, err := strconv.ParseUint(text, 10, 16)
	return list, int(number), err == nil
}

func (c *t3Card) list(name string) []ipc.T3Thread {
	switch name {
	case t3ListArchived:
		return c.archived
	case t3ListFound:
		return c.found
	}
	return c.threads
}

func (c *t3Card) threadAt(place string) (thread ipc.T3Thread, list string, at int, ok bool) {
	list, at, ok = t3Place(place)
	if ok = ok && at < len(c.list(list)); ok {
		thread = c.list(list)[at]
	}
	return thread, list, at, ok
}

// listAt says which list a choice shows, and from where on.
func (c *t3Card) listAt(choice string) (list string, from int, ok bool) {
	place, isList := strings.CutPrefix(choice, t3ViewThreads)
	if !isList {
		return "", 0, false
	}
	list, from, ok = t3Place(place)
	return list, from / t3CardThreads * t3CardThreads, ok || place == ""
}

// needsT3 says whether the adapter has to be asked before a page can be shown: a page that isn't full gets the older
// threads too, or the next one would leave them out.
func (c *t3Card) needsT3(list string, from int) bool {
	return list == t3ListArchived && !c.hasArchived || list == "" && c.older != "" && from+t3CardThreads > len(c.threads)
}

// listView shows one page of a list.
func (c *t3Card) listView(list string, from int, now time.Time, add func(label, choice string)) string {
	threads := c.list(list)
	if from >= len(threads) { // T3 had no more
		from = max(0, len(threads)-1) / t3CardThreads * t3CardThreads
	}
	here, next := "connected here now", "Older ›"
	text := "Which thread should go on here?\n"
	if c.about != "" {
		text, here = "Which thread should go on in that chat?\n", "connected there now"
	}
	switch {
	case list == t3ListArchived && len(threads) == 0:
		text = "No thread is archived."
	case list == t3ListArchived:
		text = "🗄 Archived. " + text
	case list == t3ListFound && len(threads) == 0:
		text = "Nothing found for “" + c.query + "”. The messages of archived threads aren't searched."
	case list == t3ListFound:
		text, next = "🔎 “"+c.query+"”. "+text, "More ›"
	case len(threads) == 0:
		text = "No thread was used lately."
	}
	isElsewhere := false
	for i := from; i < min(from+t3CardThreads, len(threads)); i++ {
		thread, sign := threads[i], ""
		if thread.State != "" {
			sign = stateSign(thread.State, thread.NeedsUser)
		}
		about := []string{sign + t3Title(thread, 80)}
		if thread.State != "" && thread.State != "idle" && list != t3ListArchived {
			about = append(about, thread.State)
		}
		if thread.Folder != "" {
			about = append(about, shortened(filepath.Base(thread.Folder), t3NameLength))
		}
		if used, err := time.Parse(time.RFC3339, thread.UsedAt); err == nil {
			about = append(about, t3Age(now.Sub(used)))
		}
		if thread.ID == c.thread {
			about = append(about, here)
		} else if chat := c.chats[thread.ID]; chat != "" {
			about, isElsewhere = append(about, "now in "+chat), isElsewhere || chat != t3InWeb // the web chat stays with it
		}
		text += fmt.Sprintf("\n%d. %s", i+1, strings.Join(about, " · "))
		if thread.Line != "" {
			text += "\n    " + shortened(strings.Join(strings.Fields(thread.Line), " "), 140)
		}
		add(fmt.Sprintf("%d. %s", i+1, sign+t3Title(thread, 30)), list+strconv.Itoa(i))
	}
	if isElsewhere {
		text += "\n\nA thread from another chat leaves that one."
	}
	if list == "" && c.about == "" {
		text += "\n\nTo look for one, send /t3 find and some words."
	} else if list == "" {
		text += "\n\nTo look for one, send /t3 find and some words there."
	}
	if list == t3ListFound { // the first page of its card
		for _, more := range []string{c.missing, c.taken} {
			if more != "" {
				text += "\n\n" + more
			}
		}
	}

	if from+t3CardThreads < len(threads) || list == "" && c.older != "" && from+t3CardThreads == len(threads) {
		add(next, t3ViewThreads+list+strconv.Itoa(from+t3CardThreads))
	} else if list == "" && c.older != "" { // T3's last answer had nothing new
		add(next, t3ViewThreads+list+strconv.Itoa(from))
	}
	if list != t3ListArchived {
		add("🗄 Archived", t3ViewThreads+t3ListArchived+"0")
	}
	switch {
	case from > 0:
		add("‹ Back", t3ViewThreads+list+strconv.Itoa(from-t3CardThreads))
	case list == t3ListArchived && c.query != "":
		add("‹ Back", t3ViewThreads+t3ListFound+"0")
	case list == t3ListArchived && (len(c.threads) > 0 || c.older != ""):
		add("‹ Back", t3ViewThreads)
	default:
		add("‹ Back", t3ViewStart)
	}
	return text
}

// showT3List gets what a page of a list needs from T3 and puts it on the card, if that still shows what it did at the tap.
func (b *Broker) showT3List(card *t3Card, id string, shown int, req ipc.T3Request, choice string) {
	defer recoverGoroutine("broker.showT3List")
	answer, err := b.askT3(t3ListLimit, req)
	card.mu.Lock()
	defer card.mu.Unlock()
	if b.t3CardOf(id) != card || card.shown != shown {
		return
	}
	_, from, _ := card.listAt(choice)
	if err != nil && req.Action == ipc.T3Older && from < len(card.threads) { // the recent ones are here all the same
		card.older = ""
		text, buttons := card.view(id, choice, time.Now())
		b.editT3Card(card, text+"\n\nThe older threads are missing: "+sentenceOf(err), buttons)
		return
	}
	if err != nil {
		text := sentenceOf(err)
		if card.about != "" {
			text = card.about + "\n\n" + text
		}
		b.editT3Card(card, text, [][]c3types.Button{{{Text: "‹ Back", Data: t3CardPrefix + id + ":" + t3ViewStart}}})
		return
	}
	if req.Action == ipc.T3Archived {
		card.archived, card.hasArchived = answer.Threads, true
	} else {
		for _, thread := range answer.Threads {
			if !slices.ContainsFunc(card.threads, func(other ipc.T3Thread) bool { return other.ID == thread.ID }) { // it was used since
				card.threads = append(card.threads, thread)
			}
		}
		card.older = answer.Older
	}
	text, buttons := card.view(id, choice, time.Now())
	b.editT3Card(card, text, buttons)
}

func sentenceOf(err error) string { return strings.TrimSuffix(err.Error(), ".") + "." }

// checkT3Query says no to what T3's search would refuse. It counts as T3 does.
func checkT3Query(query string) error {
	if length := utf16Len(query); length < 2 || length > 200 {
		return errors.New("Put 2 to 200 characters behind it, such as: /t3 find invoice")
	}
	return nil
}

// findForT3Card puts the threads with a query on a card. The lines that matched are for the owner's private chat only.
func (b *Broker) findForT3Card(card *t3Card, query string) error {
	answer, err := b.askT3(t3ListLimit, ipc.T3Request{Action: ipc.T3Find, Query: query})
	if err != nil {
		return fmt.Errorf("T3's threads can't be searched: %w", err)
	}
	card.query, card.found, card.missing = query, answer.Threads, answer.Text
	if card.chat.HasTopic || card.chat.ChatID < 0 {
		for i := range card.found {
			card.found[i].Line = ""
		}
	}
	return nil
}
