package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// threadState is what C3 must still know about a connected thread after a restart. T3 has the rest.
type threadState struct {
	Folder   string // where the agent works; to the broker a part of who this is, so it never changes
	IsLoose  bool   // it has no topic, or lost it, and C3 doesn't ask for one
	Sequence int64  // of the last event that changed something here

	LastRun int64               // the highest ordinal of a run seen
	Open    map[string][]string // the runs not finished yet, each with the runs whose background tasks were pending as it began
	Closed  []string            // the requests and blocked commands that can't be decided in chat any more, newest last

	TasksOf map[string][]t3.Task // the background tasks pending at Sequence, by agent; null from an older C3

	Handed []string  // the chat messages T3 has, newest last; each key names its chat too
	Trying *handover // one that T3 may or may not have

	Stuck  string // the run that went on after /stop
	Offers int64  // how often C3 offered to kill the agent; each /stop does it anew

	IsFresh bool   // the next message starts with an empty context
	FullRun string // the last run seen at work with full access: Antigravity's keeps it when the thread loses it

	Access *access `json:",omitempty"` // what C3 did about full access; an older C3 drops it, and asks again

	Chats []*chatState // for now always one
}

// chatState is what C3 must still know about one of a thread's chats.
type chatState struct {
	Route     string // as ipc.RouteID names it; empty until the thread had a topic
	Notice    string // the broker's word on it as it was attached: that it has guests
	HasGuests bool   // and a guest has written there

	Replied string     // the run in which the agent last replied to it
	Pending string     // the message handed over since then, by T3's id for it
	Said    []string   // the items that were passed on or told about, newest last
	Answers []string   // the requests answered here, newest last
	Outbox  []outgoing // not sent yet

	Given  map[string]map[string]any // the answers to requests still open, by question
	CameAt map[string]time.Time      // when each open question came here, by request and card

	Refused   int64             // how often T3 has refused a message
	StoppedAt int64             // the /stop that went ahead of waiting messages; they wait for one that came after it
	Told      map[string]string // what a line was last sent about, by subject

	NeedsSheet bool   // the next note carries the rules for this chat
	Agent      string // who has the rules, as T3 names its set-ups of agents

	posted    []card
	isRefused map[string]bool // the questions that the broker couldn't post
	unsent    map[string]int  // how often a card couldn't be sent
}

// chat is the one chat that a thread has for now. Who has a message or a card at hand takes the chat from that.
func (s *threadState) chat() *chatState { return s.Chats[0] }

// chatOf returns the chat that a message came from, nil if the thread doesn't have that one now.
func (s *threadState) chatOf(in *c3types.Inbound) *chatState {
	for _, chat := range s.Chats {
		if chat.Route == "" || in.DrainedFrom != "" || chat.Route == ipc.RouteID(in.Channel, in.ChatID, in.TopicID) {
			return chat
		}
	}
	return nil
}

// handover is one message to T3, made of one or more of the chat's.
type handover struct {
	ID    string
	Keys  []string
	IsRaw bool   // a slash command as typed, without C3's note
	IsTap bool   // a tap on Allow, in C3's own words
	Agent string // whom it was written for: only that one has the rules then
	Try   int64  // T3 answers a repeat of a refused command with the old refusal, so the next try has another number
}

func (h handover) command() string { return fmt.Sprintf("c3:cmd:%s:%d", h.ID, h.Try) }

// outgoing is one message to chat.
type outgoing struct {
	Text      string
	Images    []string
	IsNotice  bool // C3's own line; where guests read the chat, the owner gets it instead
	IsShared  bool // an answer that may be meant for somebody at T3; guests get ForGuests instead, or nothing
	ForGuests string
	IsAsking  bool   // a question; when guests aren't to read it, the owner hears that it waits in T3
	Asks      string // which one, for CameAt
	IsTrying  bool   // it may have been sent
	Offer     string `json:",omitempty"` // the card with a button that takes its place, if there is still something to offer
	isCard    bool   // and that is on its way
	Doubts    int    // for the line that says so: how often this may have been sent itself
}

// store keeps the state of every connected thread in one file. Its lock guards the states themselves too.
type store struct {
	sync.Mutex
	path    string
	threads map[string]*threadState
	told    []string // the news that the owner has (news.go)
	left    []leftThread
}

// leftThread is the thread that had a session when a terminal opened it, so that /t3 brings back that one. The id of a
// thread that T3 began doesn't tell.
type leftThread struct{ Agent, Session, Thread string }

func openStore(folder string) (*store, error) {
	s := &store{path: filepath.Join(folder, "threads.json"), threads: map[string]*threadState{}}
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err == nil {
		var file savedFile
		file, err = readFile(data)
		s.threads, s.told, s.left = file.Threads, file.Told, file.Left
	}
	switch {
	case errors.Is(err, errNewer):
		return nil, fmt.Errorf("t3: %s is %w; update C3. The file stays as it is, and messages from chat wait in their topics", s.path, err)
	case err != nil: // starting without it would send old answers again
		return nil, fmt.Errorf("t3: %s can't be read; move it away and connect the threads again: %w", s.path, err)
	}
	return s, nil
}

// fileVersion is of threads.json. The first had no number, and the threads at its top.
const fileVersion = 2

type savedFile struct {
	Version int
	Threads map[string]*threadState
	Told    []string     `json:",omitempty"`
	Left    []leftThread `json:",omitempty"`
}

var errNewer = errors.New("from a newer C3")

func readFile(data []byte) (file savedFile, err error) {
	var about struct{ Version int }
	if err := json.Unmarshal(data, &about); err != nil {
		return file, err
	}
	if about.Version > fileVersion {
		return file, errNewer
	}
	if about.Version == fileVersion {
		err = json.Unmarshal(data, &file)
	} else {
		file.Threads, err = readFirst(data)
	}
	if err == nil && file.Threads == nil {
		err = errors.New("it is empty")
	}
	for _, thread := range file.Threads {
		if thread == nil || len(thread.Chats) != 1 || thread.Chats[0] == nil {
			err = errors.New("a thread in it is empty, or hasn't one chat")
		}
	}
	return file, err
}

// readFirst reads a file of the first version, in which a thread had the fields of its one chat among its own.
func readFirst(data []byte) (threads map[string]*threadState, err error) {
	var old map[string]*struct {
		threadState
		chatState
		Chat string
	}
	if err := json.Unmarshal(data, &old); err != nil || old == nil {
		return nil, err
	}
	threads = map[string]*threadState{}
	for id, both := range old {
		if threads[id] = nil; both == nil {
			continue
		}
		thread, chat := both.threadState, both.chatState
		chat.Route, thread.Chats = both.Chat, []*chatState{&chat}
		for _, key := range chat.Said {
			if about, isCard := strings.CutPrefix(key, cardMark); isCard { // some were closed, others only told about
				thread.Closed = append(thread.Closed, about)
			}
		}
		threads[id] = &thread
	}
	return threads, nil
}

// thread returns the state of a thread, new if there is none. The caller holds the lock.
func (s *store) thread(id string) *threadState {
	state := s.threads[id]
	if state == nil {
		state = &threadState{IsLoose: true, Chats: []*chatState{{NeedsSheet: true}}}
		s.threads[id] = state
	}
	if state.Open == nil {
		state.Open = map[string][]string{}
	}
	if chat := state.chat(); chat.Told == nil {
		chat.Told = map[string]string{}
	}
	return state
}

// connected are the threads that have a topic.
func (s *store) connected() []string {
	s.Lock()
	defer s.Unlock()
	ids := slices.Sorted(maps.Keys(s.threads))
	return slices.DeleteFunc(ids, func(id string) bool { return s.threads[id].IsLoose })
}

// save writes the file. The caller holds the lock.
func (s *store) save() error {
	data, err := json.Marshal(savedFile{fileVersion, s.threads, s.told, s.left})
	if err != nil {
		return err
	}
	folder := filepath.Dir(s.path)
	if err := errors.Join(os.MkdirAll(folder, 0o700), os.Chmod(folder, 0o700)); err != nil {
		return err
	}
	temporary := s.path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.Write(data)
	if err := errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	return os.Rename(temporary, s.path)
}

// remember adds an entry to a list that keeps the last 200.
func remember(list *[]string, entry string) {
	*list = append(*list, entry)
	*list = (*list)[max(0, len(*list)-200):]
}

// leave notes which thread had a session, for the last 200. The caller holds the lock.
func (s *store) leave(session ipc.T3Session, thread string) error {
	s.left = slices.DeleteFunc(s.left, func(old leftThread) bool { return old.Agent == session.Agent && old.Session == session.ID })
	s.left = append(s.left, leftThread{session.Agent, session.ID, thread})
	s.left = s.left[max(0, len(s.left)-200):]
	return s.save()
}

// leftIn returns the sessions that a thread had when a terminal opened them.
func (s *store) leftIn(thread string) (sessions []ipc.T3Session) {
	s.Lock()
	defer s.Unlock()
	for _, left := range s.left {
		if left.Thread == thread {
			sessions = append(sessions, ipc.T3Session{Agent: left.Agent, ID: left.Session})
		}
	}
	return sessions
}

// leftBy returns the thread that had a session, or nothing.
func (s *store) leftBy(session ipc.T3Session) string {
	s.Lock()
	defer s.Unlock()
	for _, left := range s.left {
		if left.Agent == session.Agent && left.Session == session.ID {
			return left.Thread
		}
	}
	return ""
}
