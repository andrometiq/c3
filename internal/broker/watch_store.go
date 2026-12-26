package broker

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/osutil"
)

const (
	watchVersion     = 2 // of watches.json; a C3 that knows less must not write the file
	mostWatches      = 30
	mostWatchesAChat = 10
)

// A watch waits without an agent: for a time, for a file that changes, or for a command. It belongs to one chat.
type watch struct {
	ID         int         `json:"id"`
	Mark       string      `json:"mark"` // random, in its buttons, for a list that began anew
	Made       time.Time   `json:"made"`
	Chat       RouteKey    `json:"chat"`
	Name       string      `json:"name,omitempty"`
	Note       string      `json:"note,omitempty"`
	At         time.Time   `json:"at,omitzero"`
	File       string      `json:"file,omitempty"`
	Seen       fileState   `json:"seen,omitzero"` // the file when C3 last looked
	Task       watchTask   `json:"command,omitzero"`
	IsRepeated bool        `json:"repeat,omitempty"`
	Event      *watchEvent `json:"event,omitempty"` // the last one
	IsUntold   bool        `json:"untold,omitempty"`
	Posts      int         `json:"posts,omitempty"` // without an hour's rest between two events
	LastPost   time.Time   `json:"last_post,omitzero"`
	Unheard    int         `json:"unheard,omitempty"` // events since the user's last word in the chat
	IsPaused   bool        `json:"paused,omitempty"`
	IsUnshown  bool        `json:"unshown,omitempty"`    // the chat hasn't seen yet that it was made
	BlindSince time.Time   `json:"blind_since,omitzero"` // C3 can't look at the file
	IsBlind    bool        `json:"blind,omitempty"`      // and the chat knows
}

type watchEvent struct {
	At   time.Time `json:"at"` // when it was due, or when C3 saw the change
	What string    `json:"what,omitempty"`
	More int       `json:"more,omitempty"` // events since the last post, besides this one
	Why  string    `json:"why,omitempty"`  // why C3 saw it late
	Held string    `json:"held,omitempty"` // why C3 says it late

	Output    string `json:"output,omitempty"`  // what the command printed
	IsTrouble bool   `json:"trouble,omitempty"` // the command failed, and the watch pauses
}

// fileState has the time as a number, so that == compares it.
type fileState struct {
	IsThere  bool   `json:"there,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Modified int64  `json:"modified,omitempty"`
	Inode    uint64 `json:"inode,omitempty"`
}

type watchFile struct {
	Version int      `json:"version"`
	Next    int      `json:"next"`             // no number is used twice: an old button must not stop a new watch
	Notice  string   `json:"notice,omitempty"` // for the owner, until it was sent
	Watches []*watch `json:"watches"`
}

// watches are kept in memory and in watches.json. mu is held while the file is written, but never while C3 looks at a
// watched file or sends something.
type watches struct {
	now  func() time.Time
	stat func(path string) (fileState, error)
	wake chan struct{}

	lookLimit time.Duration // for all files of one round
	postLimit time.Duration // for all its posts; those that take longer go on by themselves

	mu       sync.Mutex
	isLoaded bool
	isDirty  bool // the file doesn't have the last change yet
	path     string
	file     watchFile
	complain string               // the last trouble with the file that was logged
	started  time.Time            // of the loop, once it could read the file
	looks    map[string]*fileLook // still going on, by path
	unseen   map[int]string       // why C3 couldn't look at a watch's file just now
	retries  map[int]uploadRetry  // of posts that nobody took
	showing  map[int]bool         // startWatch is about to show them
	posting  map[RouteKey]bool    // chats that a post is on its way to: the next one waits for it

	lastEvent map[RouteKey]time.Time // that a chat heard of

	taskDay  time.Duration // the longest run of a command
	isEnding bool          // C3 stops
	runs     sync.WaitGroup
	running  map[int]context.CancelCauseFunc // the commands that run, by watch
	asked    map[RouteKey][]time.Time        // when the agents of a chat asked for a command
	refused  map[RouteKey]time.Time          // when the owner last said No to one
}

func newWatches() *watches {
	return &watches{
		// Without Go's own clock reading, which stands still while the computer sleeps.
		now:  func() time.Time { return time.Now().Round(0) },
		stat: statFile, wake: make(chan struct{}, 1), lookLimit: 2 * time.Second, postLimit: 2 * time.Second,
		looks: map[string]*fileLook{}, unseen: map[int]string{}, retries: map[int]uploadRetry{}, showing: map[int]bool{}, posting: map[RouteKey]bool{}, lastEvent: map[RouteKey]time.Time{},
		taskDay: taskDay, running: map[int]context.CancelCauseFunc{}, asked: map[RouteKey][]time.Time{}, refused: map[RouteKey]time.Time{},
	}
}

// load reads the file once, under mu. One that is damaged is put aside and the owner told; one that can't be read, or
// that a newer C3 wrote, stays as it is, and nothing works until it can be read.
func (w *watches) load() error {
	if w.isLoaded {
		return nil
	}
	folder, err := c3dir.State()
	if err != nil {
		return fmt.Errorf("C3 has no folder for its watches: %w", err)
	}
	w.path = filepath.Join(folder, "watches.json")
	file := watchFile{Version: watchVersion}
	data, err := os.ReadFile(w.path)
	switch {
	case errors.Is(err, fs.ErrNotExist):
	case err != nil:
		return fmt.Errorf("C3 can't read its watches: %w", err)
	default:
		var head struct {
			Version int `json:"version"`
		}
		if json.Unmarshal(data, &head) == nil && head.Version > watchVersion { // its watches may be of any shape
			return errors.New("a newer C3 made the list of watches, and this one can't read it. Update C3")
		}
		file.Version = 0
		if err = json.Unmarshal(data, &file); err != nil || file.Version < 1 || !file.isSound() {
			aside := w.path + ".damaged-" + w.now().Format("20060102-150405")
			if err := os.Rename(w.path, aside); err != nil {
				return fmt.Errorf("C3's list of watches is damaged and can't be put aside: %w", err)
			}
			log.Printf("watches: the list was damaged and is now %s", aside)
			file = watchFile{Version: watchVersion, Notice: "⚠️ C3's list of watches was damaged, so none of them runs any more. " +
				"What is left of it is in " + aside + ". Make again those that you still need."}
			w.isDirty = true
		}
	}
	for _, watch := range file.Watches {
		file.Next = max(file.Next, watch.ID+1)
		watch.IsUntold = watch.IsUntold && watch.Event != nil
		watch.Mark = cmp.Or(watch.Mark, strconv.FormatInt(watch.Made.Unix(), 10)) // as the buttons of the first version have it
	}
	file.Version, file.Next = watchVersion, max(file.Next, 1)
	w.file, w.isLoaded = file, true
	return nil
}

// isSound: the numbers are as C3 writes them. Others could stop its loop or run what nobody allowed.
func (file *watchFile) isSound() bool {
	seen := map[int]bool{}
	for _, watch := range file.Watches {
		if watch == nil || watch.ID < 1 || seen[watch.ID] || watch.Posts < 0 || watch.Unheard < 0 || watch.Event != nil && watch.Event.More < 0 {
			return false
		}
		seen[watch.ID] = true
		task := &watch.Task
		if watch.isTask() && (len(task.Words) == 0 || !filepath.IsAbs(task.Words[0]) || !filepath.IsAbs(task.Folder) || task.Every < taskEvery || task.Every > taskDay || task.Failures < 0) ||
			!watch.isTask() && (task.IsAllowed || watch.At.IsZero() && watch.File == "") {
			return false
		}
	}
	return file.Next >= 0
}

// save writes the file if something changed, under mu. After an error the next look tries again.
func (w *watches) save() error {
	if !w.isDirty {
		return nil
	}
	data, err := json.MarshalIndent(w.file, "", "\t")
	if err == nil {
		err = os.MkdirAll(filepath.Dir(w.path), 0o700)
	}
	if err == nil {
		err = osutil.WriteFileAtomic(w.path, data, 0o600)
	}
	w.isDirty = err != nil
	w.logOnce(err)
	return err
}

// logOnce logs a trouble that comes back with every look only when it is another one.
func (w *watches) logOnce(err error) (isNew bool) {
	text := ""
	if err != nil {
		text = err.Error()
	}
	if isNew = text != "" && text != w.complain; isNew {
		log.Printf("watches: %s", text)
	}
	w.complain = text
	return isNew
}

// find is the watch with a number, under mu, or nil.
func (w *watches) find(id int) *watch {
	for _, watch := range w.file.Watches {
		if watch.ID == id {
			return watch
		}
	}
	return nil
}

// add gives a watch its number and keeps it, or says why not.
func (w *watches) add(wanted watch) (watch, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.load(); err != nil {
		return watch{}, err
	}
	inChat, waiting, now := 0, 0, w.now()
	for _, other := range w.file.Watches {
		if other.Chat == wanted.Chat {
			inChat++
		}
		if other.isTask() && !other.Task.IsAllowed && (other.IsUnshown || other.Task.CardID != 0) {
			waiting++
		}
	}
	asked := slices.DeleteFunc(slices.Clone(w.asked[wanted.Chat]), func(at time.Time) bool { return at.After(now) || now.Sub(at) >= time.Hour })
	switch {
	case inChat >= mostWatchesAChat:
		return watch{}, fmt.Errorf("this chat has %d watches, the most it can have. Stop one first", inChat)
	case len(w.file.Watches) >= mostWatches:
		return watch{}, fmt.Errorf("C3 has %d watches, the most it can have. Stop one first", len(w.file.Watches))
	}
	if wanted.isTask() {
		switch {
		case waiting >= mostCards:
			return watch{}, fmt.Errorf("%d commands wait for the owner's tap already, the most there can be", waiting)
		case wanted.Task.isAgents && now.Sub(w.refused[wanted.Chat]).Abs() < PairTTL:
			return watch{}, errors.New("the owner said No to a command in this chat less than 10 minutes ago")
		case wanted.Task.isAgents && len(asked) >= mostAsked:
			return watch{}, fmt.Errorf("this chat's agents had %d cards for commands within an hour, the most there can be", len(asked))
		case wanted.Task.isAgents:
			w.asked[wanted.Chat] = append(asked, now)
		}
	}
	wanted.ID, wanted.Mark, wanted.Made, wanted.IsUnshown = w.file.Next, rand.Text()[:10], now, true
	kept := wanted
	w.file.Next++
	w.file.Watches = append(w.file.Watches, &kept)
	w.isDirty = true
	if err := w.save(); err != nil {
		w.drop(wanted.ID)
		return watch{}, fmt.Errorf("the watch can't be saved: %w", err)
	}
	w.showing[wanted.ID] = true
	w.nudge()
	return wanted, nil
}

// nudge has the loop look now.
func (w *watches) nudge() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// drop forgets a watch and ends its command, under mu. The caller saves.
func (w *watches) drop(id int) {
	if stop := w.running[id]; stop != nil {
		stop(errTaskOver)
	}
	w.file.Watches = slices.DeleteFunc(w.file.Watches, func(watch *watch) bool { return watch.ID == id })
	delete(w.retries, id)
	delete(w.unseen, id)
	w.isDirty = true
}

// change looks for a watch that is isWanted's, does something with it and saves. It returns the watch as it was before.
func (w *watches) change(id int, isWanted func(*watch) bool, do func(*watch)) (before watch, isFound bool, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.load(); err != nil {
		return watch{}, false, err
	}
	found := w.find(id)
	if found == nil || !isWanted(found) {
		return watch{}, false, nil
	}
	before = *found
	do(found)
	w.isDirty = true
	return before, true, w.save()
}

// of returns a copy of each watch that isWanted, and why C3 can't look at the file of some, or what their command does.
func (w *watches) of(isWanted func(*watch) bool) (list []watch, unseen map[int]string, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.load(); err != nil {
		return nil, nil, err
	}
	unseen = map[int]string{}
	for _, watch := range w.file.Watches {
		if isWanted(watch) {
			list = append(list, *watch)
			if why := w.unseen[watch.ID]; why != "" {
				unseen[watch.ID] = "can't be looked at: " + why
			} else if w.running[watch.ID] != nil {
				unseen[watch.ID] = "runs now"
			} else if len(w.running) >= mostTasks && w.canRun(watch, w.now()) {
				unseen[watch.ID] = fmt.Sprintf("waits until one of %d others has run", mostTasks)
			}
		}
	}
	return list, unseen, nil
}
