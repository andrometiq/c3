package broker

import (
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	watchRun = "run"
	watchNo  = "no"

	taskUnseen = "C3 asks again if a file named above changes. C3 doesn't see which other files a program or a script reads or starts: make, npm, git or python -m take those of the folder, and you aren't asked again when they change. A script around them doesn't help. A program can also take a name from another folder (make -C): then the text shown isn't what runs. A change during a run is only noticed afterwards."
)

const taskStopped = "⏹ The watch was stopped."

var errNoCard = errors.New("there is no card")

// newTask looks at a command that a watch is to run. It runs in folder, else in the session's, else in the home folder.
func (b *Broker) newTask(chat RouteKey, text, folder, sessions, every, name, note string) (watch, error) {
	if !canRunTasks {
		return watch{}, errors.New("C3 can't run a command on Windows. It can wait for a time or a file")
	}
	if b.isGuestChat(chat) {
		return watch{}, errTaskGuests
	}
	wanted, err := b.newWatch(chat, time.Time{}, "", name, note)
	if err != nil {
		return watch{}, err
	}
	task := watchTask{Text: strings.TrimSpace(text)}
	task.Every, err = time.ParseDuration(cmp.Or(every, taskEvery.String()))
	switch {
	case err != nil || task.Every < taskEvery || task.Every > taskDay:
		return watch{}, errors.New("a command runs again after a time from 1m to 24h, such as 5m")
	case len([]rune(task.Text)) > taskLimit:
		return watch{}, fmt.Errorf("the command is too long. %d characters are the most; put it in a script", taskLimit)
	}
	if folder, err = fullPath(cmp.Or(folder, sessions, "~/"), sessions); err == nil {
		task.Folder, err = filepath.EvalSymlinks(folder)
	}
	if err != nil {
		return watch{}, fmt.Errorf("C3 can't use that folder: %w", withoutPath(err))
	}
	if err := refuseKeys(text, folder); err != nil {
		return watch{}, err
	}
	if task.Words, err = splitCommand(task.Text); err != nil {
		return watch{}, err
	}
	if len(task.Words) == 0 {
		return watch{}, errors.New("that is no command")
	}
	name = task.Words[0]
	if task.Words[0] = task.findProgram(name); task.Words[0] == "" {
		return watch{}, fmt.Errorf("C3 finds no program %s that it could run", permCut(permLine(name)))
	}
	files, _, err := task.look()
	for _, file := range files {
		if !file.isCode {
			err = fmt.Errorf("the command names %s, which is no script, and you would be asked again at each change of it. %s", permCut(permLine(file.Path)), taskWayOut)
		}
	}
	wanted.Task = task
	return wanted, err
}

// taskChat is where the card of a command goes: into its own chat if the owner can tap there, else into the owner's private
// chat.
func (b *Broker) taskChat(watch watch, owner RouteKey) RouteKey {
	chat := watch.Chat
	isAnothers := chat.ChatID != owner.ChatID && b.Mappings().IsUserAllowed(chat.ChatID) // another operator's private chat
	if watch.Task.IsPrivate || isAnothers || chat.Channel != owner.Channel || !b.isOpenChat(chat) {
		return owner
	}
	return chat
}

// taskCard is the text of a command's card, and the file above it if that is too long.
func (b *Broker) taskCard(made watch) (text string, file []byte, files []taskFile, err error) {
	task := made.Task
	files, missing, err := task.look()
	if b.isGuestChat(made.Chat) {
		err = errTaskGuests
	}
	if err != nil {
		return "", nil, nil, err
	}
	lead := cutRow(task.Asker, 300) + "\n"
	if task.Why != "" {
		if slices.ContainsFunc(files, func(file taskFile) bool { return !file.isCode }) {
			task.Why += ", and that is no script. " + taskWayOut
		}
		lead = "⚠️ C3 asks again, as " + cutRow(task.Why, 600) + ".\n\n" + lead
	}
	var fields []inputField
	var input []string
	add := func(name string, lines ...string) {
		if text := strings.Join(lines, "\n"); text != "" {
			key, _ := json.Marshal(name)
			value, _ := json.Marshal(text)
			fields, input = append(fields, inputField{name, value}), append(input, string(key)+":"+string(value))
		}
	}
	add("command", task.Text)
	add("Program, started directly", task.Words[0])
	short := permFields(fields, math.MaxInt)
	add("what it is for, in the agent's words", strings.TrimSpace(made.Name+"\n"+made.Note))
	var named, unread []string
	for _, file := range files {
		list := &named
		if file.text == "" {
			list = &unread
		}
		if *list = append(*list, file.Path); file.Real != file.Path {
			*list = append(*list, "which leads to", file.Real)
		}
	}
	add("files", named...)
	add("files, their text not shown", unread...)
	add("C3 finds no file for", missing...)
	long := permFields(fields, math.MaxInt)
	for _, file := range files {
		add(file.Path, file.text)
	}
	asks := ipc.PermissionReq{ToolName: fmt.Sprintf("the command of watch %d", made.ID), Folder: task.Folder, Input: json.RawMessage("{" + strings.Join(input, ",") + "}")}
	asks.Preview = "How often: " + task.often(made.IsRepeated) + "\nWho hears it: " + permName(seen(b.routeLabel(made.Chat), 100)) +
		"\nIt runs on this computer with all your rights, outside every agent's sandbox and checks. " + taskUnseen
	if err := refusePermKeys(asks); err != nil {
		return "", nil, nil, err
	}
	req := asks
	file, err = writePermInput(&req, lead, "")
	if file != nil { // all of it is there, and what is asked stands on the card as well
		req = asks
		if file, err = writePermInput(&req, lead+long, ""); err != nil {
			req = asks
			file, err = writePermInput(&req, lead+short, "")
		}
	}
	return permPromptText(req.ToolName, req.Preview), file, files, err
}

// askForTask posts the card of a command, in the way of the approval cards. asked writes down what the owner then allows.
func (b *Broker) askForTask(made watch) (asked func(*watch), err error) {
	owner, isKnown := b.ownerChat()
	if !isKnown {
		return nil, errNoOwner
	}
	text, file, files, err := b.taskCard(made)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errNoCard, err)
	}
	sums, _ := json.Marshal(files)
	mark := fmt.Sprintf("%.8x", sha256.Sum256([]byte(text+string(sums))))
	buttons := [][]c3types.Button{made.button("Run it", watchRun, false), made.button("No", watchNo, false)}
	for _, row := range buttons {
		row[0].Data += ":" + mark
	}
	ch, err := b.Channel(owner.Channel)
	if err != nil {
		return nil, err
	}
	for _, chat := range slices.Compact([]RouteKey{b.taskChat(made, owner), owner}) { // the topic may be gone
		card := c3types.ReplyArgs{Channel: chat.Channel, ChatID: chat.ChatID, TopicID: topicPointer(chat), Text: text, Markup: c3types.MarkupNone, Buttons: buttons}
		var cardID int64
		if file == nil {
			cardID, err = sendPrompt(ch, card)
		} else {
			cardID, err = b.sendPermWithFile(ch, card, "watch "+mark, file)
		}
		if err == nil {
			return func(found *watch) {
				found.IsUnshown = false
				found.Task.Files, found.Task.CardID, found.Task.CardChat, found.Task.CardText, found.Task.Print = files, cardID, chat, text, mark
			}, nil
		}
		if !isNotTaken(err) { // the card can be there, or can come later
			break
		}
	}
	return nil, err
}

// resolveTaskCard answers a tap on a command's card. Only the owner's own tap on the last card counts, and only once.
func (b *Broker) resolveTaskCard(chat RouteKey, tap *c3types.CallbackEvent, parts []string) {
	if !b.isOwnersTap(chat, tap) {
		return
	}
	id, _ := strconv.Atoi(parts[1])
	isIt := func(watch *watch) bool {
		task := &watch.Task
		return watch.hasMark(parts[2]) && !task.IsAllowed && !watch.IsUnshown && task.CardID == tap.MessageID && task.CardChat == chat && task.Print == parts[3]
	}
	answer, outcome, buttons := "❌ No", "❌ Not allowed. The watch is gone.", [][]c3types.Button{}
	do := func(found *watch) {
		b.watches.refused[found.Chat] = b.watches.now()
		b.watches.drop(id)
	}
	if parts[0] == watchRun {
		answer, outcome = "✅ Allowed", "✅ Allowed. C3 runs it now."
		do = func(found *watch) {
			buttons = append(buttons, found.button("Stop", watchStop, false))
			task := &found.Task
			task.IsAllowed, task.Failures, task.Next = true, 0, time.Time{}
			task.CardID, task.CardText, task.Why = 0, "", ""
		}
	}
	before, isFound, err := b.watches.change(id, isIt, do)
	switch {
	case !isFound && err != nil:
		answer = err.Error()
	case !isFound:
		answer = "⌛ This card is no longer active. /watch shows what there is."
	case err != nil:
		answer = watchUnsaved
	}
	b.answerPermCallback(chat, tap.CallbackID, answer, !isFound || err != nil)
	if !isFound {
		return
	}
	log.Printf("watch %d: its command: %s by the owner", id, answer)
	b.watches.nudge()
	b.closeTaskCard(before, outcome, buttons)
}

// closeTaskCard writes below a command's card what came of it, if it still waits.
func (b *Broker) closeTaskCard(watch watch, outcome string, buttons [][]c3types.Button) {
	task := watch.Task
	if task.CardID == 0 {
		return
	}
	if _, err := b.editKeyboardMessage(task.CardChat, task.CardID, task.CardText+"\n\n"+outcome, buttons, c3types.MarkupNone); err != nil {
		log.Printf("watch %d: card edit: %v", watch.ID, err)
	}
}

func (task watchTask) often(isRepeated bool) string {
	every := "every " + strings.Replace(strings.Replace(task.Every.String(), "m0s", "m", 1), "h0m", "h", 1)
	if isRepeated {
		return every + ", and it tells each time it ends well and has printed something"
	}
	return every + ", until it ends well and has printed something"
}
