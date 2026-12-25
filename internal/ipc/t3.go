package ipc

// Frames about T3 Code. `c3-t3-adapter run` holds one broker connection per connected thread, which opens
// with an ordinary hello, and one for itself, which opens with T3Hello and carries T3Request and T3Answer.
const (
	OpT3Hello        Op = "t3_hello"         // adapter → broker, as the first frame
	OpT3Request      Op = "t3_request"       // broker → adapter
	OpT3Answer       Op = "t3_answer"        // adapter → broker
	OpT3News         Op = "t3_news"          // adapter → broker
	OpT3NewsTaken    Op = "t3_news_taken"    // broker → adapter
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
	T3Name    = "name"    // give ThreadID the name Title
	T3Status  = "status"  // tell what ThreadID is doing, for /status
)

// T3Request asks for one of the actions above. Several can be open at once.
type T3Request struct {
	Op       Op     `json:"op"` // = OpT3Request
	ID       string `json:"id"` // for T3Answer; unique, so also good for T3's commandId
	Action   string `json:"action"`
	ThreadID string `json:"thread_id,omitempty"`
	Folder   string `json:"folder,omitempty"` // of the chat, if C3 knows one
	Title    string `json:"title,omitempty"`
	// Attach is what the thread's own connection sends to claim the chat, unchanged. An operator chose it.
	Attach *AttachReq `json:"attach,omitempty"`
}

// T3Answer answers a T3Request. With Err nothing was connected, and no name changed unless IsUnsure.
type T3Answer struct {
	Op      Op         `json:"op"` // = OpT3Answer
	ID      string     `json:"id"`
	Threads []T3Thread `json:"threads,omitempty"`
	Folders []string   `json:"folders,omitempty"` // of T3's projects, the last used first
	Text    string     `json:"text,omitempty"`    // for the operator, such as what mode the thread is in now
	Err     string     `json:"err,omitempty"`     // for the operator

	Status *AgentStatus `json:"status,omitempty"`

	IsUnsure bool `json:"is_unsure,omitempty"` // T3 may have done it in spite of Err
}

type T3Thread struct {
	ID     string `json:"id"`
	Title  string `json:"title"`
	Folder string `json:"folder,omitempty"`
	UsedAt string `json:"used_at,omitempty"` // RFC 3339

	State     string `json:"state,omitempty"` // "working", "idle", or what is the matter, for the operator
	NeedsUser bool   `json:"needs_user,omitempty"`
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
