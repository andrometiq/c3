package main

import (
	"encoding/json"
	"math"
	"strings"
	"sync"
	"time"
)

const (
	// turnTailBytes is how much of a record's end is read at first; after that,
	// only what is added.
	turnTailBytes = 4 << 20
	// turnSettle: work that already waits in Claude Code begins right after a
	// turn's end, so a turn counts as over only a moment later.
	turnSettle = 500 * time.Millisecond
	// turnStartGrace: what C3 sends begins a turn that the record shows a moment later.
	turnStartGrace = 3 * time.Second
	// answerGrace is for a last answer without the mark that ends its turn: stop
	// hooks still run, or this Claude Code doesn't write the mark.
	answerGrace = 10 * time.Second
	// silentTurnLimit is for a turn without a word while no tool runs. The model
	// can think that long, but a prompt that was taken back at once with Esc has
	// no end in the record.
	silentTurnLimit = 15 * time.Minute
)

// turnWatch tells from Claude Code's own record whether a turn is on. Whatever
// it can't tell counts as no turn.
type turnWatch struct {
	mu         sync.Mutex
	started    time.Time // older entries prove nothing: a crash leaves its turn open
	wrote      time.Time
	path       string
	offset     int64
	discarding bool
	state      turnState
}

func (w *turnWatch) noteWrite(now time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.wrote = now
}

func (w *turnWatch) start() time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.started
}

func (w *turnWatch) isOn(path string, now time.Time) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if path != "" && path != w.path {
		if w.path != "" {
			w.started = now // /resume: that record can have an old turn that a crash left open
		}
		w.path, w.offset = path, math.MaxInt64 // noted at once: after /clear the file comes with the first prompt
	}
	size, isReadable := transcriptOffset(path)
	if !isReadable {
		w.offset = math.MaxInt64 // read it anew if it comes back
		return false
	}
	if size < w.offset {
		w.offset, w.discarding, w.state = max(0, size-turnTailBytes), false, turnState{}
	}
	for w.offset < size {
		next, _ := scanReceiptRecords(path, w.offset, &w.discarding, func(line []byte) bool {
			w.state.add(line, w.started)
			return false
		})
		if next <= w.offset {
			break // the last line isn't complete yet
		}
		w.offset = next
	}
	return w.state.isOn(now) || isWithin(now, w.wrote, turnStartGrace)
}

func isWithin(now, since time.Time, limit time.Duration) bool {
	age := now.Sub(since)
	return age >= 0 && age < limit
}

// turnState is what the record's entries, in their order, say about the turn.
type turnState struct {
	on         bool
	last       time.Time       // the turn's newest entry
	tools      map[string]bool // calls without a result
	isAnswered bool            // the newest entry is the model's last word
	ended      time.Time
}

func (s *turnState) isOn(now time.Time) bool {
	switch {
	case !s.on:
		return isWithin(now, s.ended, turnSettle)
	case len(s.tools) > 0:
		return true
	case s.isAnswered:
		return isWithin(now, s.last, answerGrace)
	default:
		return isWithin(now, s.last, silentTurnLimit)
	}
}

type turnEntry struct {
	Type                      string
	Subtype                   string
	Timestamp                 time.Time
	IsSidechain               bool
	IsMeta                    bool
	IsCompactSummary          bool
	IsVisibleInTranscriptOnly bool
	IsAPIErrorMessage         bool `json:"isApiErrorMessage"`
	Origin                    json.RawMessage
	CompactMetadata           struct{ Trigger string }
	Message                   struct {
		Model      string
		StopReason string `json:"stop_reason"`
		Content    json.RawMessage
	}
}

type turnBlock struct {
	Type      string
	Text      string
	ID        string
	ToolUseID string `json:"tool_use_id"`
}

func (s *turnState) add(line []byte, started time.Time) {
	var e turnEntry
	if json.Unmarshal(line, &e) != nil || e.IsSidechain || e.Timestamp.IsZero() || e.Timestamp.Before(started) {
		return
	}
	var blocks []turnBlock
	if json.Unmarshal(e.Message.Content, &blocks) != nil {
		var text string
		_ = json.Unmarshal(e.Message.Content, &text)
		blocks = []turnBlock{{Type: "text", Text: text}}
	}
	switch e.Type {
	case "system":
		if e.Subtype == "turn_duration" {
			s.end(e.Timestamp)
		} else if e.Subtype == "api_error" { // it tries again
			s.touch(e.Timestamp)
		} else if e.CompactMetadata.Trigger == "manual" {
			s.end(e.Timestamp) // some versions record a typed /compact as a prompt too
		}
	case "attachment":
		s.touch(e.Timestamp)
	case "assistant":
		if e.IsAPIErrorMessage || e.Message.Model == "<synthetic>" {
			s.end(e.Timestamp) // written by Claude Code instead of an answer
			return
		}
		s.begin(e.Timestamp)
		s.isAnswered = e.Message.StopReason == "end_turn" || e.Message.StopReason == "stop_sequence"
		for _, block := range blocks {
			if block.Type == "tool_use" && block.ID != "" {
				if s.tools == nil {
					s.tools = map[string]bool{}
				}
				s.tools[block.ID] = true
			}
		}
	case "user":
		s.addUser(e, blocks)
	}
}

func (s *turnState) addUser(e turnEntry, blocks []turnBlock) {
	if e.IsCompactSummary || e.IsVisibleInTranscriptOnly {
		return
	}
	isResult := false
	for _, block := range blocks {
		if strings.HasPrefix(block.Text, "[Request interrupted by user") {
			s.end(e.Timestamp) // Esc leaves no turn_duration
			return
		}
		if block.Type == "tool_result" {
			isResult = true
			delete(s.tools, block.ToolUseID)
		}
	}
	if !isResult {
		// /effort, !ls and the like: Claude Code answers them itself.
		for _, prefix := range []string{"<local-command", "<command-name>", "<bash-"} {
			if len(blocks) > 0 && strings.HasPrefix(blocks[0].Text, prefix) {
				return
			}
		}
		// Claude Code's own notes, unlike a message from a channel, have no origin.
		if e.IsMeta && (len(e.Origin) == 0 || string(e.Origin) == "null") {
			s.isAnswered = false // a stop hook can send the model back to work
			s.touch(e.Timestamp)
			return
		}
	} else if !s.on && !s.ended.IsZero() {
		return // a call that Esc ended
	}
	s.begin(e.Timestamp)
}

func (s *turnState) begin(at time.Time) {
	s.on, s.isAnswered = true, false
	if s.ended.After(at) {
		at = s.ended // it waited for that
	}
	s.touch(at)
}

func (s *turnState) touch(at time.Time) {
	if s.on && at.After(s.last) { // a queued message has the time when it came
		s.last = at
	}
}

func (s *turnState) end(at time.Time) {
	*s = turnState{ended: at}
}

// inTurn reports whether Claude Code is in a turn, as far as its record shows.
func (a *adapter) inTurn() bool { return a.turn.isOn(a.livePath(), time.Now()) }
