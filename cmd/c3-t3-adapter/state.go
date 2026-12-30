package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/osutil"
	"github.com/Andrometiq/c3/internal/t3"
)

// threadState is what C3 must still know about a connected thread after a restart. T3 has the rest.
type threadState struct {
	Folder   string // where the agent works; refreshed when T3 changes the thread's worktree or project
	Sequence int64  // of the last event that changed something here

	LastRun int64               // the highest ordinal of a run seen
	Open    map[string][]string // the runs not finished yet, each with the runs whose background work began it; null until T3 shows the message
	Ended   [][]string          `json:",omitempty"` // the last 100 that T3 began and that ended, each followed by those same runs

	Conversations map[string]string `json:",omitempty"` // the agent's own id for each, by T3's id for it
	Anew          time.Time         `json:",omitzero"`  // since when one of them is new, until the chat hears of it or a rollback explains it
	TakenBack     int               `json:",omitempty"` // how many runs rollbacks have taken out

	TasksOf map[string][]t3.Task // the background tasks pending at Sequence, by agent; null from an older C3

	Handed []string // the chat messages T3 has, newest last; each key names its chat too

	Lost []string // the names of chats that went, until the agent has been told

	Refused int64 // how often T3 has refused a message; it answers a number that it knows with the old refusal

	Stuck  string // the run that went on after /stop
	Offers int64  // how often C3 offered to kill the agent; each /stop does it anew

	IsFresh              bool                // the next message starts with an empty context
	Fresh                string              `json:",omitempty"` // the last message that took that, by T3's id, or byItsWords
	SessionGrants        map[string][]string `json:",omitempty"` // granted providerThreadID -> non-guest chat routes held when acceptForSession was granted
	SessionGrantFallback *sessionGrant       `json:",omitempty"` // fallback acceptForSession scope when T3 had not reported a providerThreadID yet
	FullRun              string              // the last run seen at work with full access: Antigravity's keeps it when the thread loses it
	RunSheet             map[string]string   `json:",omitempty"` // non-board sheet reply mode ("asked" or "direct"), by run id (or message id until its run starts)
	DeniedFiles          map[string][]string `json:",omitempty"` // file paths the user denied in a reply approval, by run ("*" denies all)

	TimedOutReq        []string     `json:",omitempty"` // the approvals that C3 declined because nobody answered, newest last
	PendingTimeoutCont *timeoutCont `json:",omitempty"` // the run after which C3 has the agent go on, because one of them ended it
	TimeoutContStreak  int          `json:",omitempty"` // how often C3 did so without a sign of the owner between
	TimeoutContAt      time.Time    `json:",omitzero"`  // when it last did
	TimeoutContinued   []string     `json:",omitempty"` // the approvals after which it did, newest last
	Noted              []string     `json:",omitempty"` // messages about a tap, a reaction or a vote, which nobody wrote, by T3's id, newest last

	Woken time.Time `json:",omitzero"` // the last waking that the broker told of

	Compacted int64 `json:",omitempty"` // the last compaction seen, by T3's number for it, which counts on from run to run

	Access       *access    `json:",omitempty"` // what C3 did about full access; an older C3 drops it, and asks again
	Strict       string     `json:",omitempty"` // the mode at the owner's tap on the page, until C3 sees the thread without full access and without a yes
	PendingModel *modelPick `json:",omitempty"` // an agent change waiting for a turn or background work to end

	Chats  []*chatState // what it holds, by the broker's word (syncChats): Telegram, web, boards by number; often none
	Output string       // the route of the one that all answers go to; empty: each goes to the chat that asked
	Past   []*chatState `json:",omitempty"` // what is known of chats that it has lost, newest last, for when it gets one back

	LeftAt time.Time `json:",omitzero"` // since when C3 doesn't serve it; without a chat it is forgotten some time later
}

const (
	mostPast         = 5
	keptAlone        = 30 * 24 * time.Hour
	maxSessionGrants = 20
)

// sessionGrant records a fallback acceptForSession approval when T3 had not
// yet reported a ProviderThreadID for the granted conversation.
type sessionGrant struct {
	RunID     string   `json:",omitempty"` // run in which the grant was recorded (used to promote to SessionGrants once ProviderThreadID is reported)
	Chats     []string `json:",omitempty"` // non-guest chat routes held when granted
	ResetMsgs []string `json:",omitempty"` // freshContext message IDs dispatched while fallback is active; clears once one actually starts running
}

func (g *sessionGrant) clone() *sessionGrant {
	if g == nil {
		return nil
	}
	return &sessionGrant{
		RunID:     g.RunID,
		Chats:     slices.Clone(g.Chats),
		ResetMsgs: slices.Clone(g.ResetMsgs),
	}
}

func cloneSessionGrants(src map[string][]string) map[string][]string {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]string, len(src))
	for k, v := range src {
		dst[k] = slices.Clone(v)
	}
	return dst
}

func (s *threadState) hasSessionGrant() bool {
	return len(s.SessionGrants) > 0 || s.SessionGrantFallback != nil
}

// alone is what stays of a thread that C3 no longer serves, so that no message goes in twice or past a /stop when it
// gets a chat back. It is nil if nothing has to.
func (s *threadState) alone() *threadState {
	if len(s.Past) == 0 && s.Strict == "" && !s.hasSessionGrant() {
		return nil
	}
	return &threadState{
		Folder: s.Folder, Handed: s.Handed, Refused: s.Refused, Past: s.Past, Strict: s.Strict,
		SessionGrants: cloneSessionGrants(s.SessionGrants), SessionGrantFallback: s.SessionGrantFallback.clone(),
		Compacted: s.Compacted, LeftAt: time.Now(),
	}
}

// chatState is what C3 must still know about one of a thread's chats.
type chatState struct {
	Route     string // as ipc.RouteID names it; it never changes, but an older file can lack it (syncChats)
	Name      string // the topic's, "web", or "board:<name>"
	Notice    string // the broker's word on a Telegram chat as it was attached: that it has guests
	HasGuests bool   // and a guest has written there

	Replied         string     // the run in which the agent last replied to it with text
	RepliedAt       int64      // and the last item of that run then
	SpokeRun        string     `json:",omitempty"` // the run in which the agent last sent any reply (including media-only)
	DirectReplied   string     `json:",omitempty"` // the run in which a hook-approved text reply answered directly without prompting
	DirectRepliedAt int64      `json:",omitempty"` // and the last item of that run when that hook-approved reply landed
	Pending         string     // the message handed over since then, by T3's id for it
	Trying          *handover  // one that T3 may or may not have
	Asked           []asked    // the messages from here that T3 was given, newest last
	Said            []string   // the items that were passed on or told about, newest last
	Answers         []string   // the requests answered here, newest last
	Closed          []string   // the requests and blocked commands that can't be decided here any more, newest last
	Outbox          []outgoing // not sent yet

	Given  map[string]map[string]any // the answers to requests still open, by question
	CameAt map[string]time.Time      // when each open question came here, by request and card

	StoppedAt int64             // the /stop that went ahead of waiting messages; they wait for one that came after it
	Told      map[string]string // what a line was last sent about, by subject

	Spoken string `json:",omitempty"` // ON or OFF, once the web chat has said whether replies are read aloud there

	NeedsSheet  bool   // the next note carries the rules for this chat
	Agent       string // who has the rules, as T3 names its set-ups of agents
	Sheet       string `json:",omitempty"` // the message that carried them, by T3's id
	SheetReply  string `json:",omitempty"` // "", "asked" (Antigravity skips `reply`), or "direct" (uses `reply`)
	SheetDigest string `json:",omitempty"` // of the rules that the agent has (sheetDigest); an older C3 noted none, so they go once more

	isLeaving bool // the broker says that it went, and not yet which chats are left; nothing goes in from it
	posted    []card
	tapped    map[string]string // allow, deny, accepted, sent or chat, by card: a yes counts for what that card showed
	isRefused map[string]bool   // the questions that the broker couldn't post
	unsent    map[string]int    // how often a card couldn't be sent
	heldSince time.Time         // T3 holds a message from here back
	pause     time.Duration     // of its outbox, after a message that couldn't be sent
	restsTill time.Time
}

// asked is one message to T3, by T3's id and by the chat's own for the last that it was made of.
type asked struct {
	Message string
	ID      int64
}

func newChatState(route string) *chatState {
	chat := &chatState{Route: route, NeedsSheet: true}
	chat.makeMaps()
	return chat
}

// lose notes what outlives the loss of a chat. The rest is new when it comes back: what was on its way isn't sent later.
func (s *threadState) lose(chat *chatState) {
	if chat.Route == "" { // from an older file, and nobody knows which it was
		return
	}
	kept := &chatState{Route: chat.Route, Name: chat.Name, Notice: chat.Notice, HasGuests: chat.HasGuests, NeedsSheet: true, Agent: chat.Agent,
		Trying: chat.Trying, StoppedAt: chat.StoppedAt, // else a message goes in twice, or past a /stop
		Replied: chat.Replied, RepliedAt: chat.RepliedAt, SpokeRun: chat.SpokeRun, DirectReplied: chat.DirectReplied, DirectRepliedAt: chat.DirectRepliedAt, Pending: chat.Pending, Asked: slices.Clone(chat.Asked), // else an answer comes twice, or as a reply to nothing
		Answers: slices.Clone(chat.Answers), Closed: slices.Clone(chat.Closed), // else what was decided there can be decided again
		Said: slices.Clone(chat.Said), Told: maps.Clone(chat.Told)}
	// What was put in words comes again, or no answer to it would count. So does a line that wasn't sent yet, or that is
	// about what may be over by then.
	kept.Said = slices.DeleteFunc(kept.Said, func(key string) bool { return strings.HasPrefix(key, cardMark) })
	maps.DeleteFunc(kept.Told, func(about, _ string) bool {
		return strings.HasPrefix(about, "held") || slices.Contains([]string{"away", "waiting", "T3", "terminal"}, about) ||
			slices.ContainsFunc(chat.Outbox, func(line outgoing) bool { return line.About == about })
	})
	kept.makeMaps()
	if s.Past = append(s.Past, kept); len(s.Past) > mostPast { // rather one that nothing depends on
		at := slices.IndexFunc(s.Past, func(chat *chatState) bool { return chat.StoppedAt == 0 && chat.Trying == nil && !chat.HasGuests })
		s.Past = slices.Delete(s.Past, max(0, at), max(0, at)+1)
	}
}

// takeBack returns the state for a chat that the thread gets. Even one that it had before is another object, by which
// whatever still works for the lost one sees that.
func (s *threadState) takeBack(route string) *chatState {
	at := slices.IndexFunc(s.Past, func(chat *chatState) bool { return chat.Route == route })
	if at < 0 {
		return newChatState(route)
	}
	chat := s.Past[at]
	s.Past = slices.Delete(s.Past, at, at+1)
	return chat
}

// makeMaps makes those that are written to, as a file has some of them not at all.
func (chat *chatState) makeMaps() {
	if chat.Told == nil {
		chat.Told = map[string]string{}
	}
	chat.isRefused, chat.unsent, chat.tapped = map[string]bool{}, map[string]int{}, map[string]string{}
}

func (chat *chatState) channel() string {
	name, _, _ := strings.Cut(chat.Route, "/")
	return name
}

func (chat *chatState) isTelegram() bool { return chat.channel() == "telegram" }

func (chat *chatState) isBoard() bool { return chat.channel() == channel.BoardChannelName }

// fullName is how C3 names the chat to the agent once it is gone.
func (chat *chatState) fullName() string {
	if chat.isTelegram() && chat.Name != "" {
		return "the Telegram chat " + strconv.Quote(chat.Name)
	}
	return chat.selector()
}

// isNamed says whether the agent means this chat by a name: its selector, what kind of chat it is, or the topic's name.
func (chat *chatState) isNamed(name string) bool {
	name = strings.TrimSpace(name)
	names := []string{chat.selector(), chat.channel(), chat.Route}
	if !chat.isTelegram() || !isSelector(chat.Name) {
		names = append(names, chat.Name)
	}
	return name != "" && slices.ContainsFunc(names, func(one string) bool { return strings.EqualFold(one, name) })
}

// isSelector says whether a name means a chat of a kind. A topic can be called that too.
func isSelector(name string) bool {
	name = strings.ToLower(name)
	return name == "telegram" || name == "web" || strings.HasPrefix(name, channel.BoardSelectorPrefix)
}

// selector is how the agent names the chat.
func (chat *chatState) selector() string {
	if chat.isBoard() {
		return cmp.Or(chat.Name, chat.Route)
	}
	return chat.channel()
}

// mayHaveGuests is for whose turn is whose, and for offers. What guests may read, only the broker knows.
func (chat *chatState) mayHaveGuests() bool {
	return chat.isTelegram() && (chat.Notice != "" || chat.HasGuests)
}

// telegram returns the one chat that can have buttons, nil if the thread has none.
func (s *threadState) telegram() *chatState {
	if len(s.Chats) > 0 && s.Chats[0].isTelegram() {
		return s.Chats[0]
	}
	return nil
}

// chatOf returns the chat that a message came from, nil if the thread doesn't have that one now.
func (s *threadState) chatOf(in *c3types.Inbound) *chatState {
	if chat := s.chatAt(routeOf(in)); s.takesFrom(chat) {
		return chat
	}
	return nil
}

// takesFrom says whether a message from a chat may go in.
func (s *threadState) takesFrom(chat *chatState) bool { return s.has(chat) && !chat.isLeaving }

func (s *threadState) chatAt(route string) *chatState {
	for _, chat := range s.Chats {
		if chat.Route == route {
			return chat
		}
	}
	return nil
}

// has says whether the thread still has a chat. One that was lost and taken back is another one.
func (s *threadState) has(chat *chatState) bool { return slices.Contains(s.Chats, chat) }

// modelPick is an agent change chosen while a turn or background work kept T3 from taking it.
type modelPick struct {
	Target t3.Model // instanceId and model slug; options are settled at the switch
	From   t3.Model // instanceId and model slug when picked, to spot a change in T3 meanwhile
	Done   string   // "<model> (<agent>)", as chooseModel says it
	Chat   string   // route of the chat that picked it
}

// handover is one message to T3, made of one or more of the chat's.
type handover struct {
	ID    string
	Keys  []string
	IsRaw bool // a slash command as typed, without C3's note
	IsTap bool // a tap on Allow, in C3's own words

	IsFresh bool `json:",omitempty"` // it starts with an empty context
	IsNow   bool `json:",omitempty"` // explicit /now barge-in into the turn at work

	Agent       string // whom it was written for: only that one has the rules then
	Rules       string `json:",omitempty"` // the route of the chat whose rules those are, if not of its own
	SheetReply  string `json:",omitempty"` // the SheetReply value this handover carries (preserved across retries)
	SheetDigest string `json:",omitempty"` // the SheetDigest that the chat has with it, or sheetInDoubt
	Compacted   int64  `json:",omitempty"` // the thread's as it was first tried
	Try         int64  // T3 answers a repeat of a refused command with the old refusal, so the next try has another number

	after *timeoutCont // what timed out, if C3 has the agent go on after it (timeout.go)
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
	About     string `json:",omitempty"` // its subject in Told
	ReplyTo   int64  `json:",omitempty"` // the message on a board that it answers
	Doubts    int    // for the line that says so: how often this may have been sent itself

	Files []string `json:",omitempty"`
	Run   string   `json:",omitempty"` // whose answer it is; unknown if a version before this one kept it
	For   []string `json:",omitempty"` // the chats that it comes here for: they get it themselves if guests turn out to read this one
}

// store keeps the state of every connected thread in one file. Its lock guards the states themselves too.
type store struct {
	sync.Mutex
	path    string
	threads map[string]*threadState
	told    []string // the news that the owner has (news.go)
	left    []leftThread
	older   []byte // the file as an older C3 left it, until the first save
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
		if s.threads, s.told, s.left = file.Threads, file.Told, file.Left; file.Version < fileVersion {
			s.older = data
		}
	}
	switch {
	case errors.Is(err, errNewer):
		return nil, fmt.Errorf("t3: %s is %w; update C3. The file stays as it is, and messages from chat wait in their topics", s.path, err)
	case err != nil: // starting without it would send old answers again
		return nil, fmt.Errorf("t3: %s can't be read; move it away and connect the threads again: %w", s.path, err)
	}
	return s, nil
}

// fileVersion is of threads.json. The first had no number, and the threads at its top. In the second, each thread had
// exactly one chat.
const fileVersion = 3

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
	switch {
	case about.Version > fileVersion:
		err = errNewer
	case about.Version == fileVersion:
		err = json.Unmarshal(data, &file)
	case about.Version == 2:
		file, err = readSecond(data)
	default:
		file.Threads, err = readFirst(data)
	}
	if err == nil && file.Threads == nil {
		err = errors.New("it is empty")
	}
	for _, thread := range file.Threads {
		if thread == nil || slices.Contains(thread.Chats, nil) || slices.Contains(thread.Past, nil) {
			return file, cmp.Or(err, errors.New("a thread or a chat in it is empty"))
		}
		for _, chat := range slices.Concat(thread.Chats, thread.Past) {
			chat.makeMaps()
		}
		if len(thread.Chats) == 0 && thread.LeftAt.IsZero() { // C3 ended while it served it
			thread.LeftAt = time.Now().UTC().Round(0) // as it is read again
		}
	}
	return file, err
}

// readSecond reads a file of the second version. Its threads decided for all chats what can't be decided any more, and
// its chats counted what T3 refused.
func readSecond(data []byte) (savedFile, error) {
	var old struct {
		Threads map[string]*struct {
			threadState
			IsLoose bool
			Trying  *handover
			Closed  []string
			Chats   []*struct {
				chatState
				Refused int64
			}
		}
		Told []string
		Left []leftThread
	}
	if err := json.Unmarshal(data, &old); err != nil || old.Threads == nil {
		return savedFile{}, err
	}
	file := savedFile{Threads: map[string]*threadState{}, Told: old.Told, Left: old.Left}
	for id, was := range old.Threads {
		if was == nil || len(was.Chats) != 1 || was.Chats[0] == nil {
			return savedFile{}, errors.New("a thread in it is empty, or hasn't one chat")
		}
		thread, chat := was.threadState, was.Chats[0].chatState
		thread.Refused, chat.Closed, chat.Trying = was.Chats[0].Refused, was.Closed, was.Trying
		thread.keepChat(&chat, was.IsLoose)
		file.Threads[id] = &thread
	}
	return file, nil
}

// keepChat gives a thread the one chat that it had in an older file, unless it had lost that. For one whose name isn't
// known, the broker says which it is. In both cases what began there may not count for the next.
func (s *threadState) keepChat(chat *chatState, isLoose bool) {
	if chat.Trying != nil {
		chat.Trying.IsFresh = s.IsFresh
	}
	if !isLoose {
		s.Chats = []*chatState{chat}
	}
	if !isLoose && chat.Route != "" {
		return
	}
	if s.Access != nil {
		s.dropYes()
	}
	if chat.Route == "" {
		chat.Trying = nil // its id may not tell whose it is
	}
	if isLoose {
		s.lose(chat)
	}
}

// readFirst reads a file of the first version, in which a thread had the fields of its one chat among its own.
func readFirst(data []byte) (threads map[string]*threadState, err error) {
	var old map[string]*struct {
		threadState
		chatState
		IsLoose bool
		Chat    string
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
		chat.Route = both.Chat
		for _, key := range chat.Said {
			if about, isCard := strings.CutPrefix(key, cardMark); isCard { // some were closed, others only told about
				chat.Closed = append(chat.Closed, about)
			}
		}
		thread.keepChat(&chat, both.IsLoose)
		threads[id] = &thread
	}
	return threads, nil
}

// thread returns the state of a thread, new if there is none. The caller holds the lock.
func (s *store) thread(id string) *threadState {
	state := s.threads[id]
	if state == nil {
		state = &threadState{}
		s.threads[id] = state
	}
	if state.Open == nil {
		state.Open = map[string][]string{}
	}
	return state
}

// connected are the threads that have a chat.
func (s *store) connected() []string {
	s.Lock()
	defer s.Unlock()
	ids := slices.Sorted(maps.Keys(s.threads))
	return slices.DeleteFunc(ids, func(id string) bool { return len(s.threads[id].Chats) == 0 })
}

// save writes the file. The caller holds the lock.
func (s *store) save() error {
	maps.DeleteFunc(s.threads, func(_ string, thread *threadState) bool {
		return len(thread.Chats) == 0 && thread.Strict == "" && !thread.hasSessionGrant() && !thread.LeftAt.IsZero() && time.Since(thread.LeftAt) > keptAlone
	})
	data, err := json.Marshal(savedFile{fileVersion, s.threads, s.told, s.left})
	if err != nil {
		return err
	}
	folder := filepath.Dir(s.path)
	if err := errors.Join(os.MkdirAll(folder, 0o700), os.Chmod(folder, 0o700)); err != nil {
		return err
	}
	if s.older != nil { // that C3 can't read what comes now, and somebody may want to go back to it
		if err := osutil.WriteFileAtomicNoFollow(s.path+".before-3", s.older, 0o600); err != nil {
			return err
		}
		s.older = nil
	}
	return osutil.WriteFileAtomicNoFollow(s.path, data, 0o600)
}

// remember adds an entry to a list that keeps the last 200.
func remember[T any](list *[]T, entry T) {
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
