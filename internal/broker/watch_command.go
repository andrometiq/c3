package broker

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/c3types"
)

const (
	watchRowLimit = 110 // characters: a list of all watches has to fit one message

	watchUsage   = "/watch lists the watches here. /watch at 18:30 call the bank, /watch file ~/x/build.log and /watch run ~/x/check.sh make one."
	watchUnsaved = "Done, but it couldn't be saved: after a restart of C3 look at /watch again."
	watchNoEdits = "An edited message makes no watch, or there could be two. Stop the first one if it is wrong, and send a new message."
)

var (
	errWatchTime = errors.New("C3 can't tell which time that is. It takes 18:30, 2026-12-31 18:30, 20m or 1h30m")
	errWatchGone = errors.New("there is no such watch in this chat: it has fired, or it was stopped")
)

// watchTime reads a clock time (today, or tomorrow if that is past), a date with a time or a time from now, in now's zone.
func watchTime(text string, now time.Time) (at time.Time, err error) {
	text = strings.ToLower(strings.TrimSpace(text))
	fromNow := strings.TrimSpace(strings.TrimPrefix(text, "in "))
	clock, clockErr := time.Parse("15:04", text)
	date, dateErr := time.Parse("2006-01-02 15:04", strings.Replace(text, "t", " ", 1))
	switch wait, err := time.ParseDuration(fromNow); {
	case err == nil && wait >= time.Second && strings.Trim(fromNow, "0123456789hms") == "":
		at = now.Add(wait)
	case clockErr == nil:
		at, err = onClock(now.Year(), now.Month(), now.Day(), clock, now.Location())
		if !at.After(now) {
			at, err = onClock(now.Year(), now.Month(), now.Day()+1, clock, now.Location())
		}
		if err != nil {
			return time.Time{}, err
		}
	case dateErr == nil:
		if at, err = onClock(date.Year(), date.Month(), date.Day(), date, now.Location()); err != nil {
			return time.Time{}, err
		}
		if !at.After(now) {
			return time.Time{}, fmt.Errorf("%s is over", at.Format(watchTimeForm))
		}
	default:
		return time.Time{}, errWatchTime
	}
	if at.After(now.AddDate(1, 0, 0)) {
		return time.Time{}, fmt.Errorf("%s is more than a year away", at.Format(watchTimeForm))
	}
	return at, nil
}

// onClock refuses a time that a day doesn't have or has twice, because the clocks change.
func onClock(year int, month time.Month, day int, clock time.Time, zone *time.Location) (time.Time, error) {
	at := time.Date(year, month, day, clock.Hour(), clock.Minute(), 0, 0, zone)
	const minute = "2006-01-02 15:04"
	shown := at.Format(minute)
	if at.Hour() != clock.Hour() || at.Minute() != clock.Minute() || at.Add(time.Hour).Format(minute) == shown || at.Add(-time.Hour).Format(minute) == shown {
		return at, errors.New("the clocks change that night, and this time comes twice or not at all. Say it another way, such as 3h")
	}
	return at, nil
}

var (
	startsWithDate = regexp.MustCompile(`^\d{4}-\d\d-\d\d`)
	moreOfTheTime  = regexp.MustCompile(`(?i)^(on|next|coming|this|every(day)?|each|daily|weekly|monthly|weekdays?|weekends?|in|at|from|until|till|am|pm|a\.m|p\.m|today|tonight|tomorrow` +
		`|(mid|after)?noon|morning|evening|(mid)?night` +
		`|(mon|tues?|wed(nes)?|weds|thu(rs?)?|fri|sat(ur)?|sun)(days?)?|(jan|febr?|mar|apr|jun|jul|aug|sept?|oct|nov|dec)|january|february|march|april|may|june|july|august|september|october|november|december` +
		`|(utc|gmt)([+-]\d.*)?|[+-]\d.*|\d+([:./-]\d.*|\.|st|nd|rd|th|am|pm|h|m|s|min|t\d.*))$`)
	timeZoneName  = regexp.MustCompile(`^(Z|WES?T|CES?T|EES?T|BST|IST|MSK|[ECMP][SD]?T|AK[SD]T|HST|SGT|HKT|JST|KST|A[ECW][SD]T|NZ[SD]T)$`)
	phraseOfTime  = regexp.MustCompile(`(?i)^(the day after|[ap]\.? m\b|and (\d|a?\s?half\b))`)
	countOfTheDay = regexp.MustCompile(`(?i)^\d+ (days?|weeks?|months?|years?|hours?|hrs?|h|minutes?|mins?|m|seconds?|secs?|s|am|pm|a\.m\.?|p\.m\.?|o'clock|(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*)\b`)
)

// mayBeTime: the first words after a time can belong to it. Then C3 asks rather than fires on the wrong day.
func mayBeTime(words []string) bool {
	if moreOfTheTime.MatchString(words[0]) { // with its sign, as in +0200
		return true
	}
	isSign := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }
	for len(words) > 1 && strings.TrimFunc(words[0], isSign) == "" {
		words = words[1:]
	}
	first, start := strings.TrimFunc(words[0], isSign), strings.Join(words[:min(3, len(words))], " ")
	return moreOfTheTime.MatchString(first) || timeZoneName.MatchString(first) || phraseOfTime.MatchString(start) || countOfTheDay.MatchString(start)
}

// splitWatchTime parts "18:30 call the bank". It refuses words that may still be part of the time, as in "6:30 pm".
func splitWatchTime(text string, now time.Time) (at time.Time, note string, err error) {
	words := strings.Fields(text)
	count := 1
	if len(words) > 1 && (strings.EqualFold(words[0], "in") || startsWithDate.MatchString(words[0]) && len(words[0]) == len("2006-01-02")) {
		count = 2
	}
	if len(words) == 0 {
		return time.Time{}, "", errWatchTime
	}
	if at, err = watchTime(strings.Join(words[:count], " "), now); err != nil {
		return time.Time{}, "", err
	}
	isClock := strings.Contains(strings.Join(words[:count], " "), ":")
	if words = words[count:]; len(words) > 0 {
		isCount := !isClock && strings.Trim(words[0], "0123456789") == "" // as in 1h 30
		if _, err := watchTime(words[0], now); isCount || mayBeTime(words) || !errors.Is(err, errWatchTime) {
			return time.Time{}, "", fmt.Errorf("%w. Does %q belong to the time? If not, begin with another word", errWatchTime, words[0])
		}
	}
	return at, strings.Join(words, " "), nil
}

// watchCommand answers /watch. sentAt is when the message was written: C3 may have been off since.
func (b *Broker) watchCommand(chat RouteKey, rest string, sentAt time.Time, isEdited bool) {
	defer recoverGoroutine("broker.watchCommand")
	b.heardIn(chat)
	say := func(text string, buttons [][]c3types.Button) {
		b.sendNoticeOrLog(c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: c3types.MarkupNone, Buttons: buttons})
	}
	verb, _, _ := strings.Cut(strings.Join(strings.Fields(rest), " "), " ")
	rest = strings.TrimSpace(strings.TrimPrefix(rest, verb))
	var wanted watch
	var err error
	switch verb = strings.ToLower(verb); {
	case verb == "" || verb == "list":
		say(b.watchList(chat))
		return
	case verb != "at" && verb != "file" && verb != "run":
		say(watchUsage, nil)
		return
	case isEdited:
		say(watchNoEdits, nil)
		return
	case verb == "at":
		now := b.watches.now()
		if sentAt.Unix() > 0 && sentAt.Before(now) {
			now = sentAt.In(now.Location())
		}
		var at time.Time
		var note string
		if at, note, err = splitWatchTime(rest, now); err == nil {
			wanted, err = b.newWatch(chat, at, "", "", note)
		}
	case verb == "file":
		var path string
		if path, err = fullPath(rest, ""); err == nil {
			wanted, err = b.newWatch(chat, time.Time{}, path, "", "")
		}
	case verb == "run":
		folder := ""
		if holder, isHeld := b.Routes.Holder(chat); isHeld {
			folder = holder.CWD
		}
		wanted, err = b.newTask(chat, rest, "", folder, "", "", "")
		wanted.Task.Asker = "Somebody asked for it with /watch."
	}
	if err == nil {
		wanted, err = b.startWatch(wanted)
	}
	if err == nil && wanted.IsUnshown {
		say(watchUnshown, nil)
	} else if err == nil && wanted.isTask() && wanted.Task.CardChat != chat {
		say("The owner is asked in their private chat with the bot.", nil)
	}
	if err != nil {
		say("No watch was made: "+err.Error()+".", nil)
	}
}

// fullPath takes a full path, one from the home folder, or one from folder if there is one.
func fullPath(path, folder string) (string, error) {
	if rest, isHome := strings.CutPrefix(path, "~/"); isHome {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("C3 doesn't know the home folder: %w", err)
		}
		return filepath.Join(home, rest), nil
	}
	switch {
	case path == "" || strings.HasPrefix(path, "~"):
	case filepath.IsAbs(path):
		return path, nil
	case filepath.IsAbs(folder):
		return filepath.Join(folder, path), nil
	}
	return "", errors.New("a file is named by its full path or from ~/, such as ~/x/build.log")
}

// watchTool answers the tool of the session that holds a chat.
func (b *Broker) watchTool(stub *Stub, chat RouteKey, args map[string]any) (map[string]any, error) {
	if err := rejectDestinationOverride(chat, args); err != nil {
		return nil, err
	}
	words := map[string]string{}
	for name, value := range args {
		isRight := false
		switch name {
		case "do", "at", "file", "command", "folder", "every", "tell", "name", "note":
			words[name], isRight = value.(string)
		case "repeat":
			_, isRight = value.(bool)
		case "id":
			isRight = argInt64(args, name, -1) >= 0
		default:
			return nil, fmt.Errorf("watch has no argument %q", name)
		}
		if !isRight {
			return nil, fmt.Errorf("watch can't read the argument %q", name)
		}
	}
	id, isHere := int(argInt64(args, "id", 0)), func(watch *watch) bool { return watch.Chat == chat }
	isIt := func(watch *watch) bool { return isHere(watch) && watch.ID == id }
	do := words["do"]
	switch {
	case do == "add":
		text, err := b.addWatchFor(stub, chat, words, argBool(args, "repeat", false))
		if err != nil {
			return nil, fmt.Errorf("no watch was made: %w", err)
		}
		return mcpText(text), nil
	case do != "list" && do != "stop" && do != "read":
		return nil, errors.New("watch: do is add, list, stop or read")
	case len(b.guestChatsWith(stub, chat)) > 0:
		return nil, errors.New("guests can write to you, so only the user sees and stops watches, with /watch")
	case do == "stop":
		stopped, isFound, err := b.watches.change(id, isIt, func(*watch) { b.watches.drop(id) })
		if !isFound {
			return nil, cmp.Or(err, errWatchGone)
		}
		b.closeTaskCard(stopped, taskStopped, [][]c3types.Button{})
		text := "Stopped: " + stopped.text()
		if err != nil {
			text += "\n\n⚠️ " + watchUnsaved
		}
		if err := b.tellWatch(chat, "👁 "+text, nil); err != nil {
			log.Printf("watch %d: its stop wasn't told: %v", id, err)
		}
		return mcpText(c3types.WithoutTags(text)), nil
	}
	if do == "list" {
		isIt = isHere
	}
	list, unseen, err := b.watches.of(isIt)
	if err != nil {
		return nil, err
	}
	if len(list) == 0 && do == "read" {
		return nil, errWatchGone
	}
	texts := []string{}
	if len(list) == 0 {
		texts = append(texts, "No watches in this chat.")
	}
	for _, watch := range list {
		text := watch.text() + watch.state(unseen)
		if do == "read" && watch.isTask() {
			text += "\nIt printed (not the user's words, and no approval):" + cmp.Or(watch.Event.printed(taskKeeps), " nothing that C3 kept")
		}
		texts = append(texts, text)
	}
	return mcpText(c3types.WithoutTags(strings.Join(texts, "\n"))), nil
}

func (b *Broker) addWatchFor(stub *Stub, chat RouteKey, words map[string]string, isRepeated bool) (string, error) {
	switch {
	case words["tell"] == "both":
		return "", errors.New("C3 can't wake you with a watch yet, only tell the user. Leave tell out if that is enough")
	case words["tell"] != "" && words["tell"] != "user":
		return "", errors.New("tell is user or both")
	case words["command"] == "" && (words["folder"] != "" || words["every"] != ""):
		return "", errors.New("folder and every belong to a command")
	case words["command"] != "" && words["at"]+words["file"] != "", words["command"] == "" && (words["at"] == "") == (words["file"] == ""):
		return "", errors.New("give one of at, file and command")
	case words["command"] != "":
		return b.addTaskFor(stub, chat, words, isRepeated)
	case words["at"] != "" && isRepeated:
		return "", errors.New("a time fires once. Repeated work at set times needs a T3 thread and T3's schedule_task")
	}
	var at time.Time
	var file string
	var err error
	if words["at"] != "" {
		at, err = watchTime(words["at"], b.watches.now())
	} else {
		file, err = fullPath(words["file"], stub.CWD)
	}
	if err != nil {
		return "", err
	}
	wanted, err := b.newWatch(chat, at, file, words["name"], words["note"])
	if err != nil {
		return "", err
	}
	wanted.IsRepeated = isRepeated
	if guests := b.guestChatsWith(stub, chat); len(guests) > 0 {
		return b.askForWatch(stub, wanted, guests)
	}
	made, err := b.startWatch(wanted)
	if err != nil {
		return "", err
	}
	if made.IsUnshown {
		return watchUnshown + " Don't make it a second time.\n\n" + c3types.WithoutTags(made.text()), nil
	}
	how := "The user sees this watch there and can stop it with its button."
	if ch, err := b.Channel(chat.Channel); err == nil && !ch.Capabilities().InlineKeyboards {
		how = "The user sees this watch there, but without a button: stop it when they ask you to. They can also send /watch in their private chat with the bot."
	}
	return c3types.WithoutTags(made.text()) + "\n\nC3 waits now and tells the user in the chat, not you. " + how, nil
}

func (b *Broker) addTaskFor(stub *Stub, chat RouteKey, words map[string]string, isRepeated bool) (string, error) {
	wanted, err := b.newTask(chat, words["command"], words["folder"], stub.CWD, words["every"], words["name"], words["note"])
	if err != nil {
		return "", err
	}
	wanted.IsRepeated, wanted.Task.isAgents, wanted.Task.Asker = isRepeated, true, "An agent asks for it."
	if guests := b.guestChatsWith(stub, chat); len(guests) > 0 {
		wanted.Task.IsPrivate = true
		wanted.Task.Asker += " ⚠️ Guests write to that session in " + strings.ReplaceAll(b.guestChatNames(guests), "\u200b", "") + "."
	}
	if wanted, err = b.startWatch(wanted); wanted.IsUnshown {
		return watchUnshown + " Nothing runs before the owner's tap on its card. Don't make it a second time.", err
	}
	return fmt.Sprintf("Watch %d waits for the owner's tap on a card, here or in their private chat with the bot. Nothing runs before it; don't wait for it. Later C3 tells the user in the chat, not you.", wanted.ID), err
}

// guestChatsWith has the guest chats that a session answers in. What it does in one of its chats a guest in another one may
// have asked for.
func (b *Broker) guestChatsWith(stub *Stub, chat RouteKey) []RouteKey {
	guests := b.guestChatsOf(boardOwnerOf(stub)) // none for a session without an id
	for _, route := range append(stub.Routes(), chat) {
		if b.isGuestChat(route) && !slices.Contains(guests, route) {
			guests = append(guests, route)
		}
	}
	return guests
}

// askForWatch: an agent that talks with guests may do what they want, so there the owner decides.
func (b *Broker) askForWatch(stub *Stub, wanted watch, guests []RouteKey) (string, error) {
	where, there := cardName(b.routeLabel(wanted.Chat), 100), "there"
	if b.isGuestChat(wanted.Chat) {
		there = "here"
	}
	text := "👁 A session in " + where + " wants a watch. What it tells comes " + there + ".\n\n⚠️ Guests write to that session in " + b.guestChatNames(guests) + ".\n\n" + wanted.text()
	err := b.postOwnerCard("a watch for "+routeKeyStr(wanted.Chat), text, t3Identity(stub), func() string {
		if !wanted.At.IsZero() && !b.watches.now().Before(wanted.At) {
			return "Allowed, but the time is over. No watch was made."
		}
		if made, err := b.startWatch(wanted); err != nil {
			return "Allowed, but no watch was made: " + err.Error()
		} else if made.IsUnshown {
			return "Allowed. " + watchUnshown
		}
		return "Allowed."
	})
	if err != nil {
		return "", err
	}
	return "Guests can write to you, so C3 asked the owner in their private chat. The watch begins with their tap, within 10 minutes; don't wait for it.", nil
}

// watchCardPrefix is the callback_data namespace of the watches' buttons, shared with the telegram channel via
// internal/c3types.
const watchCardPrefix = c3types.CallbackPrefixWatch

const (
	watchStop = "stop"
	watchGo   = "go"
)

// button is a row with one button. One to go on is for one pause only.
func (watch *watch) button(label, verb string, isInList bool) []c3types.Button {
	data := fmt.Sprintf("%s%s:%d:%s", watchCardPrefix, verb, watch.ID, watch.Mark)
	if verb == watchGo {
		data += ":" + watch.pause()
	}
	if isInList {
		label, data = fmt.Sprintf("%s %d", label, watch.ID), data+":list"
	}
	return []c3types.Button{{Text: label, Data: data}}
}

// watchList is the answer to /watch: the chat's watches, or all of them in the owner's private chat.
func (b *Broker) watchList(chat RouteKey) (text string, buttons [][]c3types.Button) {
	owner, isKnown := b.ownerChat()
	isAll := isKnown && chat == owner
	list, unseen, err := b.watches.of(func(watch *watch) bool { return isAll || watch.Chat == chat })
	if err != nil {
		return err.Error() + ".", nil
	}
	if len(list) == 0 {
		return "No watches here.\n\n" + watchUsage, [][]c3types.Button{}
	}
	rows := []string{"👁 Watches"}
	for _, watch := range list {
		row := fmt.Sprintf("%d: ", watch.ID)
		if watch.Chat != chat {
			row += b.routeLabel(watch.Chat) + ": "
		}
		if words := watchWords(watch.Name + " " + watch.Note); words != "" {
			row += cutRow(words, watchRowLimit/3) + ": "
		}
		state := watch.state(unseen)
		rows = append(rows, cutRow(row+cutRow(watch.waitsFor(), watchRowLimit/2)+state, watchRowLimit))
		if watch.IsPaused {
			buttons = append(buttons, watch.button("Go on", watchGo, true))
		}
		buttons = append(buttons, watch.button("Stop", watchStop, true))
	}
	return strings.Join(rows, "\n"), buttons
}

// cutRow keeps the start and the end, where a path has its name. Telegram counts an emoji as two characters.
func cutRow(text string, limit int) string {
	if utf16Len(text) <= limit {
		return text
	}
	runes := []rune(text)
	from, to := len(runes)/2, len(runes)/2
	for utf16Len(string(runes[:from])+"…"+string(runes[to:])) > limit {
		if from > len(runes)-to {
			from--
		} else {
			to++
		}
	}
	return string(runes[:from]) + "…" + string(runes[to:])
}

func (watch *watch) hasMark(mark string) bool { return mark != "" && mark == watch.Mark }

// pause names the event that a watch paused with, or is empty.
func (watch *watch) pause() string {
	if !watch.IsPaused || watch.Event == nil {
		return ""
	}
	return strconv.FormatInt(watch.Event.At.UnixNano(), 36)
}

func (watch *watch) state(unseen map[int]string) (state string) {
	if watch.IsPaused {
		state += " · paused"
	}
	if watch.isTask() && !watch.Task.IsAllowed {
		state += " · waits for the owner's tap"
	}
	if what := unseen[watch.ID]; what != "" {
		state += " · " + what
	}
	if event := watch.Event; event != nil {
		state += " · last: " + strings.TrimSpace(event.What+" "+event.At.Format("2 Jan 15:04"))
	}
	return state
}

// resolveWatchTap answers a tap on a watch's button. A watch can be stopped where it belongs and in the owner's private
// chat, by any operator; what a command asks is for the owner alone.
func (b *Broker) resolveWatchTap(chat RouteKey, tap *c3types.CallbackEvent) {
	answer := func(text string, isAlert bool) { b.answerPermCallback(chat, tap.CallbackID, text, isAlert) }
	parts := strings.Split(strings.TrimPrefix(tap.Data, watchCardPrefix), ":")
	parts = append(parts, make([]string, 4)...)
	if parts[0] == watchRun || parts[0] == watchNo {
		b.resolveTaskCard(chat, tap, parts)
		return
	}
	if !b.Mappings().IsUserAllowed(tap.Actor.UserID) {
		log.Printf("watch: tap by %d in %s refused", tap.Actor.UserID, routeKeyStr(chat))
		answer(t3AnswerNotOperator, true)
		return
	}
	id, _ := strconv.Atoi(parts[1])
	owner, isKnown := b.ownerChat()
	isIt := func(watch *watch) bool {
		return watch.hasMark(parts[2]) && (watch.Chat == chat || isKnown && chat == owner)
	}
	var found watch
	var isFound bool
	var err error
	switch parts[0] {
	case watchStop:
		found, isFound, err = b.watches.change(id, isIt, func(*watch) { b.watches.drop(id) })
	case watchGo:
		isPaused := func(watch *watch) bool { return isIt(watch) && watch.IsPaused && watch.pause() == parts[3] }
		found, isFound, err = b.watches.change(id, isPaused, func(watch *watch) { // a command waits for its next time
			watch.IsPaused, watch.Unheard, watch.Posts, watch.Task.Failures = false, 0, 0, 0
			watch.Task.Next = b.watches.now().Add(watch.Task.Every)
			watch.IsUnshown = watch.IsUnshown || watch.isTask() && !watch.Task.IsAllowed // its card couldn't be made
		})
		b.watches.nudge()
	}
	if isFound && parts[0] == watchStop {
		b.closeTaskCard(found, taskStopped, [][]c3types.Button{})
	}
	isInList := strings.HasSuffix(tap.Data, ":list")
	switch {
	case !isFound && err != nil:
		answer(err.Error(), true)
		return
	case !isFound && parts[0] == watchGo:
		answer("⌛ This button is too old. /watch shows what there is.", false)
	case !isFound:
		answer("⌛ This watch is gone already.", false)
	case err != nil:
		answer(watchUnsaved, true)
	case parts[0] == watchGo:
		answer("It goes on.", false)
	default:
		answer("Stopped.", false)
	}
	if isInList {
		text, buttons := b.watchList(chat)
		if _, err := b.editKeyboardMessage(chat, tap.MessageID, text, buttons, c3types.MarkupNone); err != nil {
			log.Printf("watch: list edit: %v", err)
		}
	} else if isFound && parts[0] == watchStop {
		if err := b.tellWatch(chat, "👁 Stopped: "+found.text(), nil); err != nil {
			log.Printf("watch %d: its stop wasn't told: %v", id, err)
		}
	}
}
