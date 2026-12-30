// Package t3 is C3's client for a T3 Code server on this machine: the socket and its frames,
// the key and its life, the events C3 reads, and the quick check of what the server speaks.
package t3

import (
	"encoding/json"
	"slices"
	"strings"
)

// Update is one step of a thread's stream. A Snapshot replaces all that was known, as if its events had
// just happened. With no events and no snapshot, all that was stored has been sent and the rest is live.
// Lost comes alone: the stream broke off, and what is known may be out of date until one of those two comes.
type Update struct {
	Sequence int64
	Snapshot bool
	Events   []Event
	Lost     bool
}

// Event carries one record as it now is: *Thread, *Run, *Message, *Request, *ProviderThread or *TurnItem.
// If T3 left out a field C3 needs, Record is nil and Broken names what stops working (see Contract).
type Event struct {
	Type   string
	Record any
	Broken Feature
}

// The records hold what C3 uses. Their fields are T3's, matched without regard to case; one that T3
// left out or set to null is empty, but for Input, which then holds the word null.
type (
	Thread struct {
		ID, ProjectID, Title, RuntimeMode, WorktreePath string
		ArchivedAt, DeletedAt                           string // empty: neither
		ActiveProviderThreadID                          string // which of its conversations the next message goes to
		ModelSelection                                  Model
		LimitRecovery                                   struct { // what follows when the limit ends that a run ran into
			RunID      string
			AutoResume bool
		}
	}
	Run struct {
		ID, Status, UserMessageID, ProviderThreadID               string
		Ordinal                                                   int64
		ModelSelection                                            Model
		RestartContinuationOfRunID, UsageLimitContinuationOfRunID string
		RequestedAt, StartedAt, CompletedAt                       string // however it ended

		QueuePosition       int64
		QueueHeld           bool   // queued, and T3 starts it only when somebody says so
		FreshContext        bool   // started a fresh provider conversation rather than continuing the prior one
		SteerWhenReadyRunID string // queued, but only until it can go into this run
	}
	Message struct {
		ID, RunID, Role, CreatedBy, Text string
		CreatedAt                        string
		ScheduledTaskID                  string // sent by a schedule, though CreatedBy says user
		DelegatedCompletion              struct{ ParentRunID string }
		Notification                     Notification
	}
	Notification struct {
		Source struct {
			Kind, Work, ChildThreadID string    // the last: the subagent's thread, if it is about that one alone
			PullRequest               *struct{} // that T3 itself watches
		}
		SourceRunID string
	}
	// Request is what an agent waits for: an approval or an answer.
	Request struct {
		ID, Kind, Status, Decision string
		CreatedAt                  string
		NativeRequestRef           struct{ NativeID string } // the agent's own id of what it asks
		ResponseCapability         struct {
			Type, Reason     string // Reason: why it is not_resumable
			SupportsFeedback bool
		}
	}
	ProviderThread struct {
		ID, Driver             string                    // which kind of agent
		NativeThreadRef        struct{ NativeID string } // the conversation, by the agent's own id
		PendingBackgroundTasks []Task
	}
	// Task is work an agent left running. T3 0.1.17 often names only the item that started it, not the run.
	Task struct{ TaskID, Kind, RunID, ItemID string }
	// Change is what happens to one file.
	Change struct{ Operation, Path, OldPath string }
	// ApprovalOption is one choice T3 names on an approval request.
	ApprovalOption struct {
		Decision, Label, Warning string
	}
	// TurnItem is one line of a turn; Type says which fields it has.
	TurnItem struct {
		ID, Type, RunID, Status, Title, MessageID, Text string
		ChildThreadID                                   string // a subagent's; its item moves to each run that has it go on
		Ordinal                                         int64

		ToolName, ToolNonExecutionKind string
		Input                          json.RawMessage                   // a command's is a string, a tool's its arguments
		Description                    string                            // of a command, in the agent's words
		Monitor                        bool                              // a command that goes on watching
		NativeItemRef                  struct{ NativeID, Driver string } // Driver: which kind of agent

		FileName, Operation     string // of a change; with several files only Changes has them all
		Changes                 []Change
		DiffStr, OldStr, NewStr string          // a thread's stream never has them, orchestration.getTurnItem does
		Patterns                []string        // what is looked for on the web, or an address
		Pattern                 string          // and in files
		Steps                   json.RawMessage // of a to-do list

		StartedAt, UpdatedAt, CompletedAt string
		RequestID, RequestKind, Prompt    string
		Options                           []ApprovalOption           // the answers to an approval, if T3 names them
		Fields                            map[string]json.RawMessage `json:"-"` // of an approval: all of them, by T3's names
		SecretStatus                      string
		Questions                         []Question

		Notification
		Failure struct{ Class, Message, ResetAt string } // ResetAt: when a usage limit ends, if that is known
		Retry   struct{ Attempt, MaxAttempts int64 }
	}
	Question struct {
		ID, Header, Question string
		Options              []struct{ Label, Description, Value string }
		MultiSelect          bool
	}
)

func as[Record any](raw json.RawMessage) (any, error) {
	record := new(Record)
	return record, json.Unmarshal(raw, record)
}

// UnmarshalJSON also keeps the fields of an approval that C3 doesn't know: they belong to what is asked.
func (i *TurnItem) UnmarshalJSON(raw []byte) error {
	type plain TurnItem
	err := json.Unmarshal(raw, (*plain)(i))
	if err == nil && i.Type == "approval_request" {
		err = json.Unmarshal(raw, &i.Fields)
	}
	return err
}

// eventRecords are the events C3 reads, with their entry in records; a turn item's follows from its type.
var eventRecords = map[string]string{
	"thread.created": "thread", "thread.archived": "thread", "thread.unarchived": "thread", "thread.deleted": "thread",
	"thread.metadata-updated": "thread", "thread.runtime-mode-updated": "thread",
	"thread.model-selection-updated": "thread", "thread.provider-switched": "thread",
	"run.created": "run", "run.updated": "run",
	"message.updated": "message", "runtime-request.updated": "request", "provider-thread.updated": "provider thread",
}

// snapshotLists are the lists of a snapshot, with the event each entry stands for.
var snapshotLists = [][2]string{{"runs", "run.updated"}, {"messages", "message.updated"}, {"runtimeRequests", "runtime-request.updated"},
	{"providerThreads", "provider-thread.updated"}, {"turnItems", "turn-item.updated"}}

// decodeUpdate reads one entry of a thread's stream. used is false for one C3 has no use for.
func (c *Contract) decodeUpdate(raw json.RawMessage) (update Update, used bool, err error) {
	var entry struct {
		Kind                       string
		Sequence, SnapshotSequence int64
		Projection                 json.RawMessage
		Event                      struct {
			Type    string
			Payload json.RawMessage
		}
	}
	if json.Unmarshal(raw, &entry) != nil {
		return Update{}, false, errUnreadable
	}
	switch entry.Kind {
	case "synchronized":
		return Update{}, true, nil
	case "snapshot":
		return Update{Sequence: entry.SnapshotSequence, Snapshot: true, Events: c.decodeSnapshot(entry.Projection)}, true, nil
	}
	event, used := c.decodeEvent(entry.Event.Type, entry.Event.Payload)
	return Update{Sequence: entry.Sequence, Events: []Event{event}}, used, nil
}

func (c *Contract) decodeSnapshot(raw json.RawMessage) []Event {
	var projection map[string]json.RawMessage
	_ = json.Unmarshal(raw, &projection) // unreadable: every part of it is missing
	thread, _ := c.decodeEvent("thread.created", projection["thread"])
	events := []Event{thread}
	for _, list := range snapshotLists {
		var entries []json.RawMessage
		if json.Unmarshal(projection[list[0]], &entries) != nil || entries == nil {
			c.turnOff(Delivery, "snapshot: "+list[0])
		}
		for _, entry := range entries {
			if event, used := c.decodeEvent(list[1], entry); used {
				events = append(events, event)
			}
		}
	}
	return events
}

func (c *Contract) decodeEvent(kind string, payload json.RawMessage) (event Event, used bool) {
	name := eventRecords[kind]
	if kind == "turn-item.updated" {
		var item struct{ Type string }
		_ = json.Unmarshal(payload, &item)
		name = "item/" + item.Type
	}
	expected, used := records[name]
	if itemType, isItem := strings.CutPrefix(name, "item/"); isItem && !used && !slices.Contains(unusedItems, itemType) {
		item := new(TurnItem) // only for the list of steps, so what is missing turns nothing off
		err := json.Unmarshal(payload, item)
		return Event{Type: kind, Record: item}, err == nil && item.ID != ""
	}
	if !used {
		return Event{}, false
	}
	broken := func(missing string) (Event, bool) {
		if name == "request" { // a question is one too
			c.turnOff(Questions, missing)
		}
		return Event{Type: kind, Broken: c.turnOff(expected.feature, missing)}, true
	}
	var fields any
	_ = json.Unmarshal(payload, &fields)
	for _, path := range strings.Fields(expected.needs) {
		if !hasField(fields, strings.Split(path, ".")) {
			return broken(name + ": " + path)
		}
	}
	record, err := expected.decode(payload)
	if err != nil { // a field changed its type
		return broken(name)
	}
	return Event{Type: kind, Record: record}, true
}
