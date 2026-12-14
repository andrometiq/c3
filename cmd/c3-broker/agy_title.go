package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/proctree"
)

// agyTitleCallerPresence resolves the calling Antigravity process's active
// conversation id from its exclusive presence lock on Linux. Replaceable in
// tests.
var agyTitleCallerPresence = proctree.AgyCallerPresenceConversationID

// agyTitleSubagent mirrors one entry in Antigravity CLI's `subagents` array.
type agyTitleSubagent struct {
	Name   string `json:"name"`
	Role   string `json:"role"`
	Status string `json:"status"`
}

// agyTitleInput mirrors the JSON telemetry payload Antigravity CLI pipes to a
// custom terminal-title command (`"title": {"type": "command", "command": "c3-broker agy-title"}`).
type agyTitleInput struct {
	AgentState                 string             `json:"agent_state"`
	AgentStateCam              string             `json:"agentState"`
	ToolConfirmationPending    bool               `json:"tool_confirmation_pending"`
	ToolConfirmationPendingCam bool               `json:"toolConfirmationPending"`
	Subagents                  []agyTitleSubagent `json:"subagents"`
	TaskCount                  int                `json:"task_count"`
	TaskCountCam               int                `json:"taskCount"`
	ConversationID             string             `json:"conversation_id"`
	ConversationIDCam          string             `json:"conversationId"`
	SessionID                  string             `json:"session_id"`
	SessionIDCam               string             `json:"sessionId"`
	ConversationTitle          string             `json:"conversation_title"`
	ConvTitleCam               string             `json:"conversationTitle"`
	CWD                        string             `json:"cwd"`
	Workspace                  struct {
		CurrentDir string `json:"current_dir"`
		ProjectDir string `json:"project_dir"`
	} `json:"workspace"`
}

// runAgyTitle implements `c3-broker agy-title`, designed for Antigravity CLI's
// native `"title": {"type": "command", "command": "c3-broker agy-title"}`
// setting. Reads the JSON state payload on stdin, resolves the attached C3
// topic name (from mappings.json via conversation id or parent agy presence
// lock), and prints a single sanitized title line with a working/idle indicator.
func runAgyTitle(args []string) error {
	_ = args
	mpath, _ := mappings.DefaultPath()
	out := renderAgyTitle(os.Stdin, mpath)
	if out != "" {
		fmt.Println(out)
	}
	return nil
}

func renderAgyTitle(stdin io.Reader, mappingsPath string) string {
	var in agyTitleInput
	if stdin != nil {
		if raw, err := io.ReadAll(io.LimitReader(stdin, 64*1024)); err == nil && len(raw) > 0 {
			_ = json.Unmarshal(raw, &in)
		}
	}

	state := firstNonEmpty(in.AgentState, in.AgentStateCam)
	convID := firstNonEmpty(
		in.ConversationID,
		in.ConversationIDCam,
		in.SessionID,
		in.SessionIDCam,
	)
	// Prefer the calling process's authoritative presence lock over an
	// inherited ANTIGRAVITY_CONVERSATION_ID env var (which can belong to an
	// outer agy session in nested launches).
	if convID == "" && agyTitleCallerPresence != nil {
		convID = strings.TrimSpace(agyTitleCallerPresence())
	}
	if convID == "" {
		convID = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	}

	label := ""
	if convID != "" && mappingsPath != "" {
		if mf, err := mappings.Read(mappingsPath); err == nil {
			if sa, ok := mf.LookupSessionAttachment("agy", convID); ok && !sa.Detached {
				ref := primaryAgyRouteRef(sa)
				if ref.TopicID != nil {
					if tp, okReg := mf.LookupTopicByID(ref.Channel, ref.ChatID, *ref.TopicID); okReg && tp.Name != "" {
						label = tp.Name
					} else if ref.Name != "" {
						label = ref.Name
					} else {
						label = fmt.Sprintf("topic-%d", *ref.TopicID)
					}
				} else if ref.Name != "" {
					label = ref.Name
				} else if ref.Channel == "web" {
					label = "web"
				} else if ref.Channel != "" {
					label = "dm"
				}
			}
		}
	}
	if label == "" {
		label = firstNonEmpty(in.ConversationTitle, in.ConvTitleCam)
	}
	if label == "" {
		if dir := firstNonEmpty(in.Workspace.CurrentDir, in.Workspace.ProjectDir, in.CWD); dir != "" {
			if base := filepath.Base(filepath.Clean(dir)); base != "" && base != "." && base != string(filepath.Separator) {
				label = base
			}
		}
	}
	if label == "" {
		label = "agy"
	}

	label = sanitizeTitleText(label, 48)
	if label == "" {
		label = "agy"
	}
	icon := agyTitleIcon(state, in.ToolConfirmationPending || in.ToolConfirmationPendingCam, hasRunningAgySubagent(in.Subagents), max(in.TaskCount, in.TaskCountCam))
	return icon + " " + label
}

func hasRunningAgySubagent(subagents []agyTitleSubagent) bool {
	for _, sa := range subagents {
		switch strings.ToLower(strings.TrimSpace(sa.Status)) {
		case "running", "working", "active", "in_progress", "starting", "queued", "pending":
			return true
		}
	}
	return false
}

func agyTitleIcon(state string, confirmationPending bool, subagentRunning bool, taskCount int) string {
	if confirmationPending {
		return "⏸"
	}
	icon := agyTitleStateIcon(state)
	if icon == "✳" {
		if subagentRunning {
			return "⟳🤖"
		}
		if taskCount > 0 {
			return "⟳⚙"
		}
	}
	return icon
}

func agyTitleStateIcon(state string) string {
	s := strings.ToLower(strings.TrimSpace(state))
	switch {
	case s == "" || s == "idle" || s == "ready" || s == "done":
		// Stable star when idle/waiting for next instruction (matches Claude CLI).
		return "✳"
	case s == "reviewing" || s == "waiting" || s == "authenticating" ||
		strings.Contains(s, "approval") || strings.Contains(s, "confirm"):
		return "⏸"
	case s == "error" || s == "failed":
		return "⚠"
	default:
		// Working / thinking / tool_use / running / initializing.
		return "⟳"
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

// sanitizeTitleText strips control characters (including ESC, BEL, CR, LF) so
// untrusted conversation titles or topic names can never inject terminal
// control sequences, collapses whitespace, and caps length in runes.
func sanitizeTitleText(s string, maxRunes int) string {
	var b strings.Builder
	prevSpace := false
	count := 0
	for _, r := range strings.TrimSpace(s) {
		if unicode.IsControl(r) {
			continue
		}
		if unicode.IsSpace(r) {
			if prevSpace {
				continue
			}
			prevSpace = true
			r = ' '
		} else {
			prevSpace = false
		}
		if maxRunes > 0 && count >= maxRunes {
			b.WriteRune('…')
			break
		}
		b.WriteRune(r)
		count++
	}
	return strings.TrimSpace(b.String())
}
