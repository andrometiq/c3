package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// threadState is what C3 must still know about a connected thread after a restart. T3 has the rest.
type threadState struct {
	Folder    string // where the agent works; to the broker a part of who this is, so it never changes
	IsLoose   bool   // it has no topic, or lost it, and C3 doesn't ask for one
	Chat      string // the last chat it had
	Notice    string // the broker's word on it as it was attached: that it has guests
	HasGuests bool   // and a guest has written there
	Sequence  int64  // of the last event that changed something here

	LastRun int64               // the highest ordinal of a run seen
	Open    map[string][]string // the runs not finished yet, each with the runs whose background tasks were pending as it began
	Replied string              // the run in which the agent last replied to the chat
	Pending string              // the message handed over since then, by T3's id for it
	Said    []string            // the items that were passed on or told about, newest last
	Answers []string            // the requests answered in chat, newest last
	Outbox  []outgoing          // not sent to chat yet

	Given  map[string]map[string]any // the chat's answers to requests still open, by question
	CameAt map[string]time.Time      // when each open question came to the chat, by request and card

	Handed    []string          // the chat messages T3 has, newest last
	Trying    *handover         // one that T3 may or may not have
	Refused   int64             // how often T3 has refused a message
	StoppedAt int64             // the /stop that went ahead of waiting messages; they wait for one that came after it
	Told      map[string]string // what a line was last sent about, by subject

	IsFresh    bool   // the next message starts with an empty context
	NeedsSheet bool   // and the next note carries the rules for this chat
	Agent      string // who has the rules, as T3 names its set-ups of agents
	FullRun    string // the last run seen at work with full access: Antigravity's keeps it when the thread loses it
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
	Doubts    int    // for the line that says so: how often this may have been sent itself
}

// store keeps the state of every connected thread in one file. Its lock guards the states themselves too.
type store struct {
	sync.Mutex
	path    string
	threads map[string]*threadState
}

func openStore(folder string) (*store, error) {
	s := &store{path: filepath.Join(folder, "threads.json"), threads: map[string]*threadState{}}
	data, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err == nil {
		err = json.Unmarshal(data, &s.threads)
	}
	if err == nil && (s.threads == nil || slices.Contains(slices.Collect(maps.Values(s.threads)), nil)) {
		err = errors.New("a thread in it is empty")
	}
	if err != nil { // starting without it would send old answers again
		return nil, fmt.Errorf("t3: %s can't be read; move it away and connect the threads again: %w", s.path, err)
	}
	return s, nil
}

// thread returns the state of a thread, new if there is none. The caller holds the lock.
func (s *store) thread(id string) *threadState {
	state := s.threads[id]
	if state == nil {
		state = &threadState{NeedsSheet: true, IsLoose: true}
		s.threads[id] = state
	}
	if state.Open == nil {
		state.Open = map[string][]string{}
	}
	if state.Told == nil {
		state.Told = map[string]string{}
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
	data, err := json.Marshal(s.threads)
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
