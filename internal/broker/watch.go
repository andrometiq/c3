package broker

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const (
	watchFileEvery = 5 * time.Second
	watchClock     = 30 * time.Second
	watchLate      = 2 * time.Minute // and an event says so
	watchPosts     = 10              // at one pace, then half as fast
	watchSlowest   = time.Hour
	watchUnheard   = 50              // events without a word from the user pause a watch
	watchChatPace  = 3 * time.Second // between two events of one chat; the rest waits and counts together
	watchTextLimit = 3800            // of Telegram's characters; it takes 4096
	watchRetryMost = 5 * time.Minute // between two tries to send a post
	watchBlind     = time.Hour       // without a look at a file, and the chat hears it
	mostHanging    = 10              // looks at files that don't answer

	watchNameLimit = 100 // characters
	watchNoteLimit = 1000
	watchTimeForm  = "Mon 2 Jan 2006, 15:04 MST"
)

// StartWatches begins to look at the watches. The channels must be there by then, for what is late already.
func (b *Broker) StartWatches() { go b.runWatches() }

func (b *Broker) runWatches() {
	wasAsleep := false
	for {
		b.lookAtWatches(wasAsleep)
		wait, before := b.watches.pause(), b.watches.now()
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-b.watches.wake:
		case <-b.ctx.Done():
			timer.Stop()
			return
		}
		timer.Stop()
		wasAsleep = b.watches.now().Sub(before) > wait+time.Minute
	}
}

// pause is how long nothing can happen. It is short, because timers stand still while the computer sleeps.
func (w *watches) pause() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	wait, now := watchClock, w.now()
	for _, watch := range w.file.Watches {
		if watch.File != "" || watch.isTask() {
			if !watch.IsPaused || watch.IsUntold {
				wait = min(wait, watchFileEvery)
			}
		} else if watch.IsUntold {
			wait = min(wait, watchChatPace)
		} else {
			wait = min(wait, max(0, watch.At.Sub(now)))
		}
	}
	return wait
}

// lookAtWatches is one round: what happened is written down, then posted, then ticked off. So a stop of C3 in between can
// make a post come twice, but loses none.
func (b *Broker) lookAtWatches(wasAsleep bool) {
	defer recoverGoroutine("watches")
	w := b.watches
	files, _, err := w.of(func(watch *watch) bool { return watch.File != "" && !watch.IsPaused })
	states, unseen := w.lookAt(files)
	due := b.duePosts(states, unseen, wasAsleep, err)

	var posts sync.WaitGroup
	for chat, ids := range due {
		posts.Go(func() {
			defer recoverGoroutine("watches")
			defer w.hasPosted(chat)
			for _, id := range ids {
				if id == 0 {
					b.postWatchNotice(chat)
				} else {
					b.postWatch(id)
				}
			}
		})
	}
	all := make(chan struct{})
	go func() { posts.Wait(); close(all) }()
	limit := time.NewTimer(w.postLimit)
	defer limit.Stop()
	select {
	case <-all:
	case <-limit.C:
	}
}

// duePosts writes down what happened and says what to post where.
func (b *Broker) duePosts(states map[int]fileState, unseen map[int]string, wasAsleep bool, err error) map[RouteKey][]int {
	w := b.watches
	owner, isKnown := b.ownerChat()
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if err != nil && w.logOnce(err) {
		w.file.Notice = "⚠️ C3's watches don't run: " + err.Error()
	}
	wasOff := err == nil && w.started.IsZero() // until this round
	if wasOff {
		w.started = now
		w.afterStart()
	}
	b.startTasks(now)
	w.unseen = unseen
	due, next := map[RouteKey][]int{}, map[RouteKey]*watch{}
	if w.file.Notice != "" && isKnown && w.canTry(0, now) && !w.posting[owner] {
		due[owner] = []int{0}
	}
	for _, watch := range w.file.Watches {
		if wasOff && watch.IsUntold {
			event := *watch.Event
			event.Held = "C3 was off"
			watch.Event = &event
		}
		state, isSeen := states[watch.ID]
		switch {
		case watch.IsPaused:
		case !watch.At.IsZero() && !watch.IsUntold && !now.Before(watch.At):
			why := ""
			if watch.At.Before(w.started) {
				why = "C3 was off"
			} else if wasAsleep {
				why = "the computer was asleep"
			}
			watch.Event, watch.IsUntold, w.isDirty = &watchEvent{At: watch.At, Why: why}, true, true
		case isSeen && state != watch.Seen:
			watch.happened(now, whatChanged(watch.Seen, state))
			if wasOff {
				watch.Event.Why = "C3 was off"
			}
			watch.Seen, w.isDirty = state, true
		}
		if isSeen && !watch.BlindSince.IsZero() {
			watch.BlindSince, watch.IsBlind, w.isDirty = time.Time{}, false, true
		} else if unseen[watch.ID] != "" && (watch.BlindSince.IsZero() || watch.BlindSince.After(now)) {
			watch.BlindSince, w.isDirty = now, true
		}
		if !w.isDue(watch, now) || !w.canTry(watch.ID, now) || w.showing[watch.ID] || w.posting[watch.Chat] {
			continue
		}
		if watch.IsUnshown || watch.isBlindLong(now) {
			due[watch.Chat] = append(due[watch.Chat], watch.ID)
		} else if other := next[watch.Chat]; other == nil || watch.LastPost.Before(other.LastPost) {
			next[watch.Chat] = watch // the one that waits longest
		}
	}
	for chat, watch := range next {
		due[chat] = append(due[chat], watch.ID)
	}
	_ = w.save() // is logged, and what C3 can't write down it says all the same
	for chat := range due {
		w.posting[chat] = true
	}
	return due
}

func (w *watches) hasPosted(chat RouteKey) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.posting, chat)
}

// canTry says whether the next try to send a watch's post is due, under mu. 0 is the notice to the owner. A try that is far
// away was set before somebody set the clock back.
func (w *watches) canTry(id int, now time.Time) bool {
	at := w.retries[id].at
	return !now.Before(at) || at.Sub(now) > watchRetryMost
}

// tryLater spaces out the tries, under mu.
func (w *watches) tryLater(id int, err error) {
	retry := w.retries[id]
	retry.at = w.now().Add(min(watchRetryMost, time.Minute<<min(retry.failures, 6)))
	retry.failures++
	w.retries[id] = retry
	log.Printf("watch %d: nobody could be told, try %d: %v", id, retry.failures, err)
}

func whatChanged(from, to fileState) string {
	switch {
	case !from.IsThere:
		return "is there now"
	case !to.IsThere:
		return "is gone"
	}
	return "changed"
}

// happened records an event of a file.
func (watch *watch) happened(now time.Time, what string) {
	event := &watchEvent{At: now, What: what}
	if last := watch.Event; last != nil && watch.IsUntold {
		event.More = last.More + 1
	} else if last != nil && now.Sub(last.At) >= time.Hour {
		watch.Posts = 0
	}
	watch.Event, watch.IsUntold = event, true
	watch.Unheard++
	watch.IsPaused = watch.IsRepeated && watch.Unheard >= watchUnheard
}

// pace is the least time between two posts: it doubles with every ten.
func (watch *watch) pace() time.Duration {
	if watch.Posts == 0 {
		return 0
	}
	return min(watchSlowest, time.Second<<min(watch.Posts/watchPosts, 12))
}

// isDue: there is something to say of a watch, under mu. A last post in the future is from before the clock was set back.
func (w *watches) isDue(watch *watch, now time.Time) bool {
	isOver := func(last time.Time, pace time.Duration) bool { return last.After(now) || !now.Before(last.Add(pace)) }
	return watch.IsUnshown || watch.isBlindLong(now) ||
		watch.IsUntold && isOver(watch.LastPost, watch.pace()) && isOver(w.lastEvent[watch.Chat], watchChatPace)
}

func (watch *watch) isBlindLong(now time.Time) bool {
	return !watch.IsBlind && !watch.BlindSince.IsZero() && now.Sub(watch.BlindSince) >= watchBlind
}

// postWatch says what there is to say of a watch: that it was made, if C3 stopped before that, that its file can't be looked
// at, and its last event. A watch that can't have another event is gone then.
func (b *Broker) postWatch(id int) {
	w := b.watches
	w.mu.Lock()
	defer w.mu.Unlock()
	hasFailed := w.retries[id].failures > 0
	for {
		found, now := w.find(id), w.now()
		if found == nil || !w.isDue(found, now) { // stopped meanwhile, or all is said
			return
		}
		var shown func(*watch)
		watch, text := *found, ""
		isOver := !watch.IsRepeated && (watch.Event == nil || !watch.Event.IsTrouble)
		buttons := [][]c3types.Button{watch.button("Stop", watchStop, false)}
		switch {
		case watch.IsUnshown:
		case watch.isBlindLong(now):
			text = fmt.Sprintf("👁 C3 hasn't been able to look at this for an hour: %s. It goes on trying.\n%s", cmp.Or(w.unseen[id], "no reason known"), watch.text())
		default:
			text = watch.eventText(now, hasFailed)
			if isOver {
				buttons = nil
			} else if watch.IsPaused {
				buttons = slices.Insert(buttons, 0, watch.button("Go on", watchGo, false))
			}
		}
		err := w.unlocked(func() (err error) {
			if watch.IsUnshown {
				shown, err = b.showWatch(watch)
				return err
			}
			return b.tellWatch(watch.Chat, text, buttons)
		})
		if found = w.find(id); found == nil {
			return
		}
		if err != nil && !errors.Is(err, errNoCard) {
			w.tryLater(id, err)
			return
		}
		delete(w.retries, id)
		w.isDirty = true
		switch {
		case err != nil: // no card, and another try would fail as well
			found.IsUnshown = false
			found.failed(w.now(), strings.TrimSuffix("needs a tap, as "+found.Task.Why, ", as ")+", but "+err.Error(), "")
		case watch.IsUnshown:
			shown(found)
		case watch.isBlindLong(now):
			found.IsBlind = !found.BlindSince.IsZero() // C3 may have seen the file during the post
		default:
			log.Printf("watch %d fired and was told", id)
			found.Posts++
			found.LastPost = w.now()
			w.lastEvent[found.Chat] = found.LastPost
			if found.Event == watch.Event {
				found.IsUntold = false
			} else { // another one came during the post
				event := *found.Event
				event.More -= watch.Event.More + 1
				found.Event = &event
			}
			if isOver {
				w.drop(id)
			}
		}
		_ = w.save()
	}
}

// unlocked gives mu back while something is sent, and has it again after a panic too.
func (w *watches) unlocked(send func() error) error {
	w.mu.Unlock()
	defer w.mu.Lock()
	return send()
}

func (b *Broker) postWatchNotice(owner RouteKey) {
	w := b.watches
	w.mu.Lock()
	defer w.mu.Unlock()
	notice := w.file.Notice
	if err := w.unlocked(func() error { return b.tellWatch(owner, notice, nil) }); err != nil {
		w.tryLater(0, err)
		return
	}
	delete(w.retries, 0)
	if w.file.Notice == notice {
		w.file.Notice = ""
	}
	if w.isLoaded { // else the file isn't C3's to write
		w.isDirty = true
		_ = w.save()
	}
}

var errChatClosed = errors.New("C3's allowlist no longer admits it")

// isOpenChat: a chat can be taken from the allowlists while its watches wait.
func (b *Broker) isOpenChat(chat RouteKey) bool {
	mf := b.Mappings()
	return mf.IsUserAllowed(chat.ChatID) || mf.IsGroupAllowed(chat.ChatID) || b.isGuestChat(chat) // a person's own chat has their id
}

// isNotTaken: nothing was sent, and trying again won't help.
func isNotTaken(err error) bool {
	return errors.Is(err, errChatClosed) || errors.Is(err, errNoOwner) || errors.Is(err, errNoCard) || errors.Is(err, channel.ErrRefused)
}

// tellWatch says something of a watch in its chat, or to the owner if the chat doesn't take it: the topic may be gone.
func (b *Broker) tellWatch(chat RouteKey, text string, buttons [][]c3types.Button) error {
	if _, _, ok := b.promptChat(chat); !ok {
		return errNoOwner
	}
	send := func(to RouteKey, text string) error {
		if !b.isOpenChat(to) {
			return errChatClosed
		}
		ch, err := b.Channel(to.Channel)
		if err != nil {
			return err
		}
		args := c3types.ReplyArgs{Channel: to.Channel, ChatID: to.ChatID, TopicID: topicPointer(to), Text: cutRow(text, watchTextLimit), Markup: c3types.MarkupNone, DisableLinkPreview: true}
		if ch.Capabilities().InlineKeyboards {
			args.Buttons = buttons
		} else if len(buttons) > 0 {
			args.Text += "\n\nTo stop it, ask the agent here or send /watch in the private chat with the bot."
		}
		_, err = b.sendNotice(args)
		return err
	}
	err := send(chat, text)
	if owner, isKnown := b.ownerChat(); isNotTaken(err) && isKnown && owner != chat && !b.isGuestChat(chat) {
		return send(owner, fmt.Sprintf("⚠️ C3 couldn't say this in %s (%v):\n%s", b.routeLabel(chat), err, text))
	}
	return err
}

// showWatch says in the chat that a watch was made, or asks for the owner's tap on its command. shown writes that down.
func (b *Broker) showWatch(made watch) (shown func(*watch), err error) {
	if made.isTask() {
		return b.askForTask(made)
	}
	return func(found *watch) { found.IsUnshown = false }, b.tellWatch(made.Chat, "👁 "+made.text(), [][]c3types.Button{made.button("Stop", watchStop, false)})
}

const watchUnshown = "The watch is made, but C3 couldn't show it in the chat just now. It tries again, so it can stand there twice."

// startWatch adds a watch and shows it in its chat. One that nobody can have seen isn't kept. Of any other failure nobody knows
// whether it arrived, so the loop shows the watch again, and made is unshown.
func (b *Broker) startWatch(wanted watch) (watch, error) {
	made, err := b.watches.add(wanted)
	if err != nil {
		return watch{}, err
	}
	w := b.watches
	defer func() { // also after a panic
		w.mu.Lock()
		delete(w.showing, made.ID)
		w.mu.Unlock()
		w.nudge() // it can have fired already
	}()
	shown, err := b.showWatch(made)
	_, _, _ = w.change(made.ID, isAnyWatch, func(found *watch) {
		if isNotTaken(err) {
			w.drop(made.ID)
		} else if err != nil {
			w.tryLater(made.ID, err)
		} else {
			shown(found)
		}
		made = *found
	})
	if isNotTaken(err) {
		return watch{}, fmt.Errorf("the watch wasn't made, because it can't be shown in the chat: %w", err)
	}
	return made, nil
}

func isAnyWatch(*watch) bool { return true }

// newWatch looks at what a watch is to wait for. at is a time or zero, file a full path or empty.
func (b *Broker) newWatch(chat RouteKey, at time.Time, file, name, note string) (watch, error) {
	wanted := watch{Chat: chat, At: at, Name: watchWords(name), Note: watchWords(note)}
	switch {
	case isBoardRoute(chat):
		return watch{}, errors.New("a board can't have watches. Make it in a topic")
	case len([]rune(wanted.Name)) > watchNameLimit:
		return watch{}, fmt.Errorf("that name is too long. %d characters are the most", watchNameLimit)
	case len([]rune(wanted.Note)) > watchNoteLimit:
		return watch{}, fmt.Errorf("those words are too many. %d characters are the most", watchNoteLimit)
	}
	if err := refuseKeys(name, note, file); err != nil {
		return watch{}, err
	}
	if file == "" {
		return wanted, nil
	}
	if b.watches.hanging() >= mostHanging {
		return watch{}, fmt.Errorf("C3 waits for %d files or folders that don't answer, and looks at no new ones until then", mostHanging)
	}
	wanted.File = filepath.Clean(file)
	states, unseen := b.watches.lookAt([]watch{wanted})
	if why := unseen[0]; why != "" {
		return watch{}, errors.New("C3 can't look at that file: " + why)
	}
	wanted.Seen = states[0]
	return wanted, nil
}

// c3sOwn has C3's keys and folders. C3 writes there with every event, so a watch would also set itself off.
func c3sOwn() ([]os.FileInfo, error) {
	secrets, err := c3Secrets()
	if err != nil {
		return nil, err
	}
	folder, err := c3dir.State()
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(folder, 0o700); err != nil { // the watches are kept there
		return nil, err
	}
	info, err := os.Stat(folder)
	return append(secrets, info), err
}

var errC3sOwn = errors.New("it is one of C3's own files")

// refuseOwn looks where a path leads and where its last name is, as openableMedia does. Of a path that isn't there yet it
// looks at the part that is.
func refuseOwn(path string, own []os.FileInfo) error {
	for _, path := range []string{path, filepath.Dir(path)} {
		real, err := filepath.EvalSymlinks(path)
		for err != nil && isMissing(err) && path != filepath.Dir(path) {
			path = filepath.Dir(path)
			real, err = filepath.EvalSymlinks(path)
		}
		if err != nil {
			return withoutPath(err)
		}
		if isSecret(real, own) {
			return errC3sOwn
		}
	}
	return nil
}

// withoutPath: a path can hold anything, and this goes to a chat.
func withoutPath(err error) error {
	if inner := (*fs.PathError)(nil); errors.As(err, &inner) {
		return inner.Err
	}
	return err
}

// statFile looks at a file from outside. It opens nothing, so a pipe can't hold it up.
func statFile(path string) (fileState, error) {
	info, err := os.Stat(path)
	if err != nil && isMissing(err) {
		return fileState{}, nil
	}
	if err != nil {
		return fileState{}, withoutPath(err)
	}
	return fileState{IsThere: true, Size: info.Size(), Modified: info.ModTime().UnixNano(), Inode: inodeOf(info)}, nil
}

type fileLook struct {
	done  chan struct{}
	state fileState
	err   error

	isLate bool // nobody waits for it any more
}

// hanging counts the looks that nobody waits for any more.
func (w *watches) hanging() (count int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, look := range w.looks {
		if look.isLate {
			count++
		}
	}
	return count
}

// lookAt looks at the files of some watches, by number. A network folder can hang for ever: such a look goes on by itself,
// there is only one at a time for a path, and unseen says so. A path can come to lead to C3's own files later, so each look
// checks that.
func (w *watches) lookAt(list []watch) (states map[int]fileState, unseen map[int]string) {
	states, unseen = map[int]fileState{}, map[int]string{}
	begun, own := make([]*fileLook, len(list)), sync.OnceValues(c3sOwn)
	w.mu.Lock()
	for i, watch := range list {
		path := watch.File
		look := w.looks[path]
		if look == nil {
			look = &fileLook{done: make(chan struct{})}
			w.looks[path] = look
			go func() {
				defer close(look.done)
				look.state, look.err = w.stat(path)
				if files, err := own(); err != nil {
					look.err = fmt.Errorf("C3 can't tell its own files apart: %w", withoutPath(err))
				} else if look.err == nil {
					look.err = refuseOwn(path, files)
				}
				w.mu.Lock()
				delete(w.looks, path)
				w.mu.Unlock()
			}()
		}
		begun[i] = look
	}
	w.mu.Unlock()
	limit := time.NewTimer(w.lookLimit)
	defer limit.Stop()
	isOver := false
	for i, look := range begun {
		if !isOver {
			select {
			case <-look.done:
			case <-limit.C:
				isOver = true
			}
		}
		select {
		case <-look.done:
			if states[list[i].ID] = look.state; look.err != nil {
				delete(states, list[i].ID)
				unseen[list[i].ID] = look.err.Error()
			}
		default:
			unseen[list[i].ID] = "it doesn't answer"
			w.mu.Lock()
			look.isLate = true
			w.mu.Unlock()
		}
	}
	return states, unseen
}

// heardIn: the user wrote in a chat, so its watches may go on. Those of a guest chat speak in the owner's.
func (b *Broker) heardIn(chat RouteKey) {
	w := b.watches
	owner, isKnown := b.ownerChat()
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, watch := range w.file.Watches {
		if (watch.Chat == chat || isKnown && chat == owner && b.isGuestChat(watch.Chat)) && watch.Unheard > 0 && !watch.IsPaused {
			watch.Unheard, w.isDirty = 0, true // the next look saves it
		}
	}
}

// watchWords makes one line of somebody's words, without what could turn or hide the text beside them. The two joiners that
// some scripts need stay.
func watchWords(text string) string {
	return strings.Map(func(r rune) rune {
		if !unicode.IsPrint(r) && r != '\u200c' && r != '\u200d' {
			return -1
		}
		return r
	}, strings.Join(strings.Fields(text), " "))
}

// printed shows what a command printed, on lines of their own that nothing in it can leave, in as many of Telegram's characters
// as limit.
func (event *watchEvent) printed(limit int) (text string) {
	if event == nil || event.Output == "" {
		return ""
	}
	for _, line := range strings.Split(event.Output, "\n") {
		line = "\n" + autoValueLinePrefix + visible(line)
		if limit -= utf16Len(line); limit < 0 {
			for limit < 0 {
				_, size := utf8.DecodeLastRuneInString(line)
				limit += utf16Len(line[len(line)-size:])
				line = line[:len(line)-size]
			}
			return text + line + "…"
		}
		text += line
	}
	return text
}

// waitsFor says what a watch waits for.
func (watch *watch) waitsFor() string {
	what := permCut(permLine(watch.File)) + " changes"
	switch {
	case watch.isTask():
		return "runs " + permCut(permLine(watch.Task.Text)) + " " + watch.Task.often(watch.IsRepeated)
	case watch.File == "":
		return watch.At.Format(watchTimeForm)
	case !watch.Seen.IsThere:
		what = permCut(permLine(watch.File)) + " is there (it isn't now)"
	}
	if watch.IsRepeated {
		what += ", each time"
	}
	return what
}

// noteLine has the words of whoever made the watch on a line that can't pass for one of C3's.
func (watch *watch) noteLine() string {
	if watch.Note == "" {
		return ""
	}
	return "\n" + autoValueLinePrefix + visible(watch.Note)
}

// text says which watch this is.
func (watch *watch) text() string {
	text := ""
	if watch.ID != 0 { // else it isn't made yet
		text = fmt.Sprintf("Watch %d: ", watch.ID)
	}
	if watch.Name != "" {
		text += watch.Name + ": "
	}
	return text + watch.waitsFor() + watch.noteLine()
}

func (watch *watch) eventText(now time.Time, hasFailed bool) string {
	event, name := *watch.Event, ""
	if watch.Name != "" {
		name = watch.Name + ": "
	}
	late := now.Sub(event.At)
	if !watch.At.IsZero() {
		mark := ""
		if late >= watchLate {
			if event.Why = cmp.Or(event.Why, event.Held); event.Why == "" && hasFailed {
				event.Why = "the chat couldn't be reached"
			}
			mark = "(" + strings.TrimSuffix(fmt.Sprintf("%s late: %s", lateBy(late), event.Why), ": ") + ") "
		}
		return "👁 " + mark + name + cmp.Or(watch.Note, "it is "+event.At.Format(watchTimeForm))
	}
	text := "👁 " + name + permCut(permLine(watch.File)) + " " + event.What
	if watch.isTask() {
		text = "👁 " + cmp.Or(name, cutRow(permLine(watch.Task.Text), watchRowLimit)+": ") + event.What
	}
	if event.Why != "" {
		text += " while " + event.Why
	}
	if late >= watchLate {
		if text += ", " + event.At.Format(watchTimeForm); event.Held != "" && event.Why == "" {
			text += " (" + event.Held + " since)"
		}
	}
	if event.More > 0 {
		text += fmt.Sprintf(" (%d more since the last post)", event.More)
	}
	text += watch.noteLine()
	if watch.Note != "" && event.Output != "" {
		text += "\nIt printed:"
	}
	text += event.printed(taskShows)
	if event.IsTrouble {
		text += fmt.Sprintf("\n\n⏸ Watch %d is paused.", watch.ID)
	} else if watch.IsPaused {
		text += fmt.Sprintf("\n\n⏸ Watch %d is paused: it fired %d times without a word from you here.", watch.ID, watch.Unheard)
	}
	return text
}

func lateBy(late time.Duration) string {
	switch {
	case late < 2*time.Hour:
		return fmt.Sprintf("%d min", int(late.Minutes()))
	case late < 48*time.Hour:
		return fmt.Sprintf("%d hours", int(late.Hours()))
	}
	return fmt.Sprintf("%d days", int(late.Hours()/24))
}
