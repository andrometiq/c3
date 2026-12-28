package c3types

import "time"

// Work is what an agent did and does in one turn, for one chat. It is the whole picture each time, so the latest one wins and
// a lost one costs nothing. The host writes it, the broker makes lines of it, and the channel says how those look.
type Work struct {
	Chat  string    `json:"Chat"`  // as ipc.RouteID names it
	Turn  string    `json:"Turn"`  // stays when the host goes on with a turn that was cut off
	State string    `json:"State"` // WorkRunning, or how it ended
	Began time.Time `json:"Began"`
	Model string    `json:"Model,omitempty"` // what runs the turn, if known
	Steps []Step    `json:"Steps,omitempty"` // all of them, in the order they came
}

const (
	WorkRunning = "running"
	WorkDone    = "done"
	WorkStopped = "stopped"
	WorkFailed  = "failed"
)

// Step is one thing that the agent did, thought or said. It has words, or an object that its kind says enough of. All of it is plain text.
type Step struct {
	ID     string    `json:"ID"`
	Kind   string    `json:"Kind"`
	Status string    `json:"Status"`
	Words  string    `json:"Words,omitempty"`
	Object string    `json:"Object,omitempty"` // of StepRead, StepSearch, StepOpen, StepEdit and StepRun; neighbours of a kind share a line
	Began  time.Time `json:"Began,omitzero"`
}

const (
	StepThought = "thought"
	StepSaid    = "said"
	StepPlan    = "plan" // the to-do that begins now
	StepRead    = "read"
	StepSearch  = "search"
	StepOpen    = "open" // an address
	StepEdit    = "edit"
	StepRun     = "run"   // a command
	StepAgent   = "agent" // a subagent
	StepTool    = "tool"  // any other

	StepRunning   = "running"
	StepCompleted = "completed"
	StepFailed    = "failed"
)
