package ipc

import (
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
)

// Frames about T3 Code. `c3-t3-adapter run` holds one broker connection per connected thread, which opens
// with an ordinary hello, and one for itself, which opens with T3Hello and carries T3Request and T3Answer.
const (
	OpT3Hello        Op = "t3_hello"         // adapter → broker, as the first frame
	OpT3Request      Op = "t3_request"       // broker → adapter
	OpT3Answer       Op = "t3_answer"        // adapter → broker
	OpT3News         Op = "t3_news"          // adapter → broker
	OpT3NewsTaken    Op = "t3_news_taken"    // broker → adapter
	OpT3Queued       Op = "t3_queued"        // adapter → broker (thread conn): update or clear an in-memory waiting card (only when broker accepts CapabilityT3Queued)
	OpT3Policy       Op = "t3_policy"        // adapter → broker (thread conn): update whether T3 Antigravity auto-policy is allowed now (only when broker accepts CapabilityT3Policy)
	OpT3PolicyAck    Op = "t3_policy_ack"    // broker → adapter (thread conn): acknowledges OpT3Policy once stored on the stub
	OpT3Config       Op = "t3_config"        // broker → adapter (thread conn): T3ConfigMsg, right after the hello ack and after each reload of the settings
	OpT3HookReply    Op = "t3_hook_reply"    // broker → adapter (thread conn): notifies that C3's T3 Antigravity hook auto-approved a non-media c3_t3.reply call
	OpT3Adapter      Op = "t3_adapter"       // `c3-broker t3` → broker
	OpT3AdapterReply Op = "t3_adapter_reply" // broker → `c3-broker t3`
)

// T3Hello opens the adapter's own connection. It gets no answer, and a newer one takes its place.
type T3Hello struct {
	Op              Op  `json:"op"` // = OpT3Hello
	PID             int `json:"pid"`
	ProtocolVersion int `json:"protocol_version"`
}

const (
	T3Threads = "threads" // list the recent threads, the latest first, after those that wait for the operator
	T3Connect = "connect" // connect ThreadID to a chat
	T3New     = "new"     // make a thread in Folder and connect it
	T3Import  = "import"  // have a thread go on with Session, and connect it
	T3Release = "release" // have the threads that go on with Session end their agent and let go of their chats; ThreadID has just lost one to Session
	T3Name    = "name"    // give ThreadID the name Title
	T3Status  = "status"  // tell what ThreadID is doing, for /status and the page about it
	T3Restart = "restart" // end ThreadID's agent, so that the next message starts another
	T3LetGo   = "let_go"  // have ThreadID let go of Chat, and end its agent if it has no other

	T3SetMode    = "set_mode"    // set ThreadID to Mode, which is never full access
	T3FullAccess = "full_access" // note the owner's yes to full access for ThreadID in Chat; only the owner's own tap may ask for it

	T3Older     = "older"     // list the threads behind Cursor
	T3Archived  = "archived"  // list the archived threads
	T3Find      = "find"      // list the threads that have Query in their title or messages
	T3Archive   = "archive"   // archive ThreadID, which keeps its chats
	T3Unarchive = "unarchive" // bring ThreadID back, and with Attach connect it

	T3Commands = "commands" // list what a person can have the agent of ThreadID do
	T3Steps    = "steps"    // list what that agent did, the last first, or tell all of Item; Chat is where it will be read
	T3Waiting  = "waiting"  // the same of the messages in T3's queue for ThreadID, the next first
	T3Changes  = "changes"  // list the files of the last run that changed any, or tell the diff of Item; Chat is where it will be read
	T3SendNow  = "send-now" // have Item, one of those, go in now
	T3SendAll  = "send-all" // and all others that T3QueuedMsg counted with it, as one message
	T3TakeOut  = "take-out" // or never
)

// T3Request asks for one of the actions above. Several can be open at once.
type T3Request struct {
	Op       Op     `json:"op"` // = OpT3Request
	ID       string `json:"id"` // for T3Answer; unique, so also good for T3's commandId
	Action   string `json:"action"`
	ThreadID string `json:"thread_id,omitempty"`
	Folder   string `json:"folder,omitempty"` // of the chat, if C3 knows one
	Title    string `json:"title,omitempty"`

	Session  *T3Session  `json:"session,omitempty"`
	Sessions []T3Session `json:"sessions,omitempty"` // with T3Threads: those that could go on in T3
	// Threads, with T3Release, are the ones that have a chat by the broker's word, and ThreadID, if there is one.
	Threads []string `json:"threads,omitempty"`
	IsSure  bool     `json:"is_sure,omitempty"` // the operator says that nothing else has Session open
	// Open are the sessions that terminals have open now: a thread that goes on with one of them isn't connected.
	Open []T3Session `json:"open,omitempty"`
	Chat string      `json:"chat,omitempty"` // of ThreadID, as RouteID names it
	Mode string      `json:"mode,omitempty"`
	// Instance is the agent that the owner saw on the page, as AgentStatus.Instance names it. A yes is for no other.
	Instance string `json:"instance,omitempty"`
	// Agreed is T3Answer.Asked of the question to which the operator said yes. It is good for exactly that.
	Agreed string `json:"agreed,omitempty"`
	Query  string `json:"query,omitempty"`
	Cursor string `json:"cursor,omitempty"` // T3Answer.Older, as it came
	Item   string `json:"item,omitempty"`   // the ID of a step, as T3Steps or T3Waiting listed it
	// Attach is what the thread's own connection sends to claim the chat, unchanged. An operator chose it.
	Attach *AttachReq `json:"attach,omitempty"`
}

// T3Session is a terminal session by the broker's own record of it.
type T3Session struct {
	Agent  string `json:"agent"` // as t3.SessionAgents names it
	ID     string `json:"id"`    // the agent's own
	Folder string `json:"folder,omitempty"`
}

// T3SessionThread begins the id of a thread that C3 made for a terminal session; the agent and the session's id follow.
const T3SessionThread = "c3:session:"

// T3Answer answers a T3Request. With Err nothing was connected, and no name changed unless IsUnsure.
type T3Answer struct {
	Op      Op         `json:"op"` // = OpT3Answer
	ID      string     `json:"id"`
	Threads []T3Thread `json:"threads,omitempty"`
	Folders []string   `json:"folders,omitempty"` // of T3's projects, the last used first
	Text    string     `json:"text,omitempty"`    // for the operator, such as what mode the thread is in now
	Err     string     `json:"err,omitempty"`     // for the operator

	Status *AgentStatus `json:"status,omitempty"` // with T3Commands only the title and the agent

	Commands []AgentCommand `json:"commands,omitempty"`
	Own      []string       `json:"own,omitempty"` // the names that the adapter takes from a chat itself

	Steps []T3Step `json:"steps,omitempty"`

	IsUnsure   bool `json:"is_unsure,omitempty"`   // T3 may have done it in spite of Err
	IsQuestion bool `json:"is_question,omitempty"` // nothing was done: Text asks first, for the act would cut something off

	Asked string `json:"asked,omitempty"` // with IsQuestion: Text and all that it is about, for Agreed

	Older string `json:"older,omitempty"` // with Threads: T3 has more, which T3Older lists from here

	HasEach []string `json:"has_each,omitempty"` // with Threads: for each of Sessions a thread that goes on with it already, or ""

	// With T3Release: the threads that did it, and those that didn't: something is at work or waits there, T3 doesn't
	// answer, or T3's agent couldn't be ended.
	Freed   []string `json:"freed,omitempty"`
	Busy    []string `json:"busy,omitempty"`
	Unasked []string `json:"unasked,omitempty"`
	Refused []string `json:"refused,omitempty"`

	CanImport bool `json:"can_import,omitempty"` // with Threads: T3Import works with this T3
	IsRecent  bool `json:"is_recent,omitempty"`  // nothing was done: Session was used a moment ago, so ask once more
}

// T3Step is something that an agent did. Its Status can also be c3types.WorkStopped. What comes after Step is there only if it
// was asked for alone.
type T3Step struct {
	c3types.Step
	Ended  time.Time `json:"ended,omitzero"`
	Exit   int       `json:"exit,omitempty"`   // the code that a command ended with
	Input  string    `json:"input,omitempty"`  // its beginning, if it is very long
	Output string    `json:"output,omitempty"` // and of this the end, both far longer than a card can show
}

// T3MostFiles is how many files T3Changes lists at most: more could be too much for one answer.
const T3MostFiles = 1000

// T3IsMessage is the Kind of a T3Step that is a message in T3's queue. All of its text is Input.
// T3IsFile is a changed file: Object is its path, Words its line counts, Ended the turn's time, Output its diff.
const (
	T3IsMessage = "message"
	T3IsFile    = "file"
	T3IsQueued  = "queued" // its Status: it goes in by itself
	T3IsHeld    = "held"   // or not before somebody says so
)

// T3IsArchived is the State of a thread that T3 has put away. Messages for it wait.
const T3IsArchived = "archived"

type T3Thread struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Folder string `json:"folder,omitempty"`
	UsedAt string `json:"used_at,omitempty"` // RFC 3339

	State     string `json:"state,omitempty"` // "working", "idle", or what is the matter, for the operator
	NeedsUser bool   `json:"needs_user,omitempty"`

	Line string `json:"line,omitempty"` // of the message that T3Find matched, which only a private chat may show
}

// T3News says that a thread without a chat waits for the operator, failed or hit a limit. It comes again until the
// broker has taken it, by the same id.
type T3News struct {
	Op     Op       `json:"op"` // = OpT3News
	ID     string   `json:"id"`
	Thread T3Thread `json:"thread"`
}

type T3NewsTaken struct {
	Op Op     `json:"op"` // = OpT3NewsTaken
	ID string `json:"id"`
}

// T3QueuedMsg tells the broker about an owner's Telegram message currently queued in T3 behind an active turn,
// or (when RunID is empty) that no such message waits any more so any open waiting card can be dismissed.
type T3QueuedMsg struct {
	Op           Op     `json:"op"` // = OpT3Queued
	Chat         string `json:"chat"`
	RunID        string `json:"run_id,omitempty"`
	Preview      string `json:"preview,omitempty"`
	Count        int    `json:"count,omitempty"`
	RestartsTurn bool   `json:"restarts_turn,omitempty"`
}

// T3ConfigMsg gives a thread's connection the owner's settings that the adapter acts on itself. Each one replaces the
// last whole. Without one, as from an older broker, everything in it is off.
type T3ConfigMsg struct {
	Op Op `json:"op"` // = OpT3Config
	// ApprovalTimeoutSec is how long an approval card may wait before the adapter denies the request for the owner; 0 never.
	ApprovalTimeoutSec int `json:"approval_timeout_sec"`
}

// T3PolicyMsg tells the broker whether Antigravity T3 auto-policy (owner-configured
// agy_allow_commands / agy_allow_read_roots) may apply to this thread right now.
// Defaults to false (fail-closed) on the broker. When Seq > 0, the broker replies
// with T3PolicyAckMsg after storing the value so fail-closed transitions can wait
// for confirmation before dispatching non-owner turns to T3.
type T3PolicyMsg struct {
	Op             Op     `json:"op"` // = OpT3Policy
	Seq            uint64 `json:"seq,omitempty"`
	AllowAgyPolicy bool   `json:"allow_agy_policy"`
}

// T3PolicyAckMsg confirms that the broker has stored T3PolicyMsg.AllowAgyPolicy
// on the thread's stub.
type T3PolicyAckMsg struct {
	Op             Op     `json:"op"` // = OpT3PolicyAck
	Seq            uint64 `json:"seq"`
	AllowAgyPolicy bool   `json:"allow_agy_policy"`
}

// T3HookReplyMsg informs c3-t3-adapter that C3's T3 Antigravity PreToolUse hook
// just auto-approved a non-media c3_t3.reply call so the closing text in T3 is
// not duplicated after the tool reply.
type T3HookReplyMsg struct {
	Op Op `json:"op"` // = OpT3HookReply
}

// T3AdapterReq asks the broker for the state of c3-t3-adapter. With Restart it first ends the one that runs
// and starts it again if T3 support is on.
type T3AdapterReq struct {
	Op      Op   `json:"op"` // = OpT3Adapter
	Restart bool `json:"restart,omitempty"`
}

type T3AdapterReply struct {
	Op    Op     `json:"op"` // = OpT3AdapterReply
	State string `json:"state"`
}
