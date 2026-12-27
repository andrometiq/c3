package ipc

import (
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// AgentStatus is what an agent tells of itself for /status: a T3 thread through C3's adapter, any other session through
// the files that its agent keeps. What isn't known is empty, and the card leaves it out.
type AgentStatus struct {
	Title  string `json:"title,omitempty"`
	Agent  string `json:"agent,omitempty"`
	Model  string `json:"model,omitempty"`
	Effort string `json:"effort,omitempty"`
	Mode   string `json:"mode,omitempty"` // the agent's own word for it

	Options   []string `json:"options,omitempty"`    // model switches not at their default
	Instance  string   `json:"instance,omitempty"`   // T3's id for the agent, for T3Request
	Modes     []string `json:"modes,omitempty"`      // that T3SetMode can give the thread, in T3's words
	KeepsFull bool     `json:"keeps_full,omitempty"` // the owner said yes to full access: it is on, or comes with a message

	Version   string `json:"version,omitempty"` // of the agent
	T3Version string `json:"t3_version,omitempty"`

	State     string    `json:"state,omitempty"` // "working", "idle" or what it waits for
	Since     time.Time `json:"since,omitzero"`
	NeedsUser bool      `json:"needs_user,omitempty"`
	HasUnsent bool      `json:"has_unsent,omitempty"` // a message or an answer is on its way, and the answer is lost if the thread gets another chat

	Folder      string `json:"folder,omitempty"`
	PullRequest string `json:"pull_request,omitempty"`

	ContextUsed int64     `json:"context_used,omitempty"` // tokens
	ContextSize int64     `json:"context_size,omitempty"`
	CacheUntil  time.Time `json:"cache_until,omitzero"` // the prompt cache
	Cost        string    `json:"cost,omitempty"`

	Limits   []UsageLimit `json:"limits,omitempty"`
	LimitsAt time.Time    `json:"limits_at,omitzero"` // when they were true

	Work        []AgentWork `json:"work,omitempty"`
	IsWorkKnown bool        `json:"is_work_known,omitempty"` // Work is all there is, so an empty one means that nothing runs

	CanRestart  bool `json:"can_restart,omitempty"`   // C3 can end this agent, and the next message starts another
	HasOldTools bool `json:"has_old_tools,omitempty"` // it began with C3's tools as they were before an update
}

type UsageLimit struct {
	Label    string    `json:"label"`
	Percent  float64   `json:"percent"`
	ResetsAt time.Time `json:"resets_at,omitzero"`
}

// AgentCommand is something that a person can have an agent do by a line in the chat.
type AgentCommand struct {
	Name        string `json:"name"` // exactly what is sent, such as "/goal" or "$imagegen"
	Description string `json:"description,omitempty"`
	Hint        string `json:"hint,omitempty"`  // which words can follow
	Waits       bool   `json:"waits,omitempty"` // it takes a turn of its own, after the one at work
}

// AgentWork is a subagent or a command that runs beside the conversation.
type AgentWork struct {
	ID        string    `json:"-"` // T3's
	Title     string    `json:"title"`
	Agent     string    `json:"agent,omitempty"` // empty: the conversation's own
	Model     string    `json:"model,omitempty"`
	IsCommand bool      `json:"is_command,omitempty"` // a script, no agent
	Since     time.Time `json:"since,omitzero"`
	InT3      bool      `json:"in_t3,omitempty"` // T3 runs it, not the agent
	NeedsUser bool      `json:"needs_user,omitempty"`
}

// intoFolder matches what only goes to a folder before the command itself.
var intoFolder = regexp.MustCompile(`^(?:\s*cd[ \t]+(?:"[^"\\$` + "`" + `]*"|'[^']*'|[^\s"'\\$;&|` + "`" + `]+)[ \t]*(?:&&|;|\n))+`)

// ProgramOf names the program of a command line, for a command that nobody described: the rest can hold anything. It is
// empty where a setting before the program may hold a space, for the next word can be a part of a password.
func ProgramOf(command string) string {
	for _, word := range strings.Fields(command[len(intoFolder.FindString(command)):]) {
		if name, _, isSetting := strings.Cut(word, "="); isSetting && !strings.ContainsAny(name, `/"'`) {
			if strings.ContainsAny(word, "\"'`\\") || strings.Contains(word, "$(") {
				return ""
			}
			continue
		}
		return filepath.Base(strings.Trim(word, `"'();&|`)) + " …"
	}
	return ""
}
