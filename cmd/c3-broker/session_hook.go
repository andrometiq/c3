package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/agyhandoff"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

var sessionHookOwnerKey = func() (string, bool) {
	return hostid.OwnerKey(os.Getppid(), hostid.PlatformProcReaders())
}

var sessionHookAgyOwnerKey = func() (string, bool) {
	return hostid.AgyOwnerKey(os.Getppid(), hostid.PlatformProcReaders())
}

var sessionHookHasAgyHost = func() bool {
	_, ok := hostid.IdentifiedAgyHost(os.Getppid(), hostid.PlatformProcReaders())
	return ok
}

// sessionHookInput is the subset of the SessionStart hook's stdin JSON we use.
// Claude Code sends {session_id, cwd, source, transcript_path, hook_event_name};
// extra fields are ignored.
type sessionHookInput struct {
	SessionID      string `json:"session_id"`
	CWD            string `json:"cwd"`
	Source         string `json:"source"`
	TranscriptPath string `json:"transcript_path"`
}

type sessionHookAltInput struct {
	SessionID           string   `json:"sessionId"`
	ConversationID      string   `json:"conversation_id"`
	ConvID              string   `json:"conversationId"`
	CWD                 string   `json:"cwd"`
	Source              string   `json:"source"`
	TranscriptPath      string   `json:"transcript_path"`
	TranscriptPathCamel string   `json:"transcriptPath"`
	WorkspacePaths      []string `json:"workspacePaths"`
}

type agyHookSystemMessage struct {
	SystemMessage string `json:"systemMessage"`
}

type agyHookInjectStep struct {
	SystemMessage *agyHookSystemMessage `json:"systemMessage,omitempty"`
}

type agyHookOutput struct {
	InjectSteps []agyHookInjectStep `json:"injectSteps,omitempty"`
}

// runSessionHook implements `c3-broker session-hook`, wired to C3 SessionStart
// (and Antigravity PreInvocation) hooks for Claude Code, Grok Build, and
// Antigravity CLI.
//
// Claude: maps EPHEMERAL per-MCP-spawn instance id (UUID dir in $CLAUDE_ENV_FILE
// usually matches CLAUDE_CODE_SESSION_ID) → STABLE session id (stdin session_id).
// On Linux a positively identified Claude owner adds a third alias for resumes
// whose MCP child inherited a pre-selection id. All aliases share one timestamp.
//
// Grok: stdin/env already carry the stable UUID (session_id / GROK_SESSION_ID).
// We write a handoff keyed by that stable id so tools can re-read it; the Grok
// adapter primarily recovers via OpRecoverSession using active_sessions.json /
// GROK_SESSION_ID, but the handoff is a durable belt-and-suspenders record.
//
// Antigravity: writes a secret-free sessionhandoff under the Linux agy owner
// key and conversation id, and (when ANTIGRAVITY_LS_ADDRESS + CSRF token are
// present and valid) writes a volatile runtime agyhandoff entry under the agy
// owner key. Always emits valid JSON on stdout per the Antigravity hook contract.
//
// CRITICAL: NEVER touches the broker socket; ALWAYS exit 0 (hook must not break
// the user's session).
func runSessionHook() error {
	envAgyConv := strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	hasClaudeEnv := os.Getenv("CLAUDE_ENV_FILE") != ""
	agyEnvHook := envAgyConv != "" && !hasClaudeEnv

	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: read stdin: %v (ignoring)\n", err)
		if agyEnvHook {
			fmt.Println("{}")
		}
		return nil
	}
	var in sessionHookInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: parse stdin: %v (ignoring)\n", err)
		if agyEnvHook {
			fmt.Println("{}")
		}
		return nil
	}
	var alt sessionHookAltInput
	_ = json.Unmarshal(raw, &alt)

	hasConvIDInStdin := strings.TrimSpace(alt.ConversationID) != "" || strings.TrimSpace(alt.ConvID) != ""
	isAgyHook := agyEnvHook || (hasConvIDInStdin && sessionHookHasAgyHost())

	// Grok/Antigravity hooks may use sessionId camelCase or conversation_id /
	// conversationId in some payloads; accept them if session_id is empty.
	if in.SessionID == "" {
		if alt.SessionID != "" {
			in.SessionID = alt.SessionID
		} else if alt.ConversationID != "" {
			in.SessionID = alt.ConversationID
		} else if alt.ConvID != "" {
			in.SessionID = alt.ConvID
		}
		if in.CWD == "" {
			in.CWD = alt.CWD
		}
		if in.Source == "" {
			in.Source = alt.Source
		}
		if in.TranscriptPath == "" {
			in.TranscriptPath = alt.TranscriptPath
		}
	}
	if in.TranscriptPath == "" && alt.TranscriptPathCamel != "" {
		in.TranscriptPath = alt.TranscriptPathCamel
	}
	if in.CWD == "" && len(alt.WorkspacePaths) > 0 {
		in.CWD = alt.WorkspacePaths[0]
	}

	if isAgyHook {
		return runAgySessionHook(in, envAgyConv)
	}

	if in.SessionID == "" {
		if s := os.Getenv("GROK_SESSION_ID"); s != "" {
			in.SessionID = s
		}
	}
	if in.CWD == "" {
		if s := os.Getenv("GROK_WORKSPACE_ROOT"); s != "" {
			in.CWD = s
		} else if s := os.Getenv("CLAUDE_PROJECT_DIR"); s != "" {
			in.CWD = s
		}
	}

	instanceID := ""
	claudeEnvInstance := false
	if env := os.Getenv("CLAUDE_ENV_FILE"); env != "" {
		instanceID = filepath.Base(filepath.Dir(env))
		claudeEnvInstance = true
	}
	// Grok: no CLAUDE_ENV_FILE — key the handoff by the stable session id itself.
	// Only take this path when Grok env is present so Claude hooks without
	// CLAUDE_ENV_FILE still no-op (TestRunSessionHook_EmptyEnvFileNoOp).
	if (instanceID == "" || instanceID == "." || instanceID == string(filepath.Separator)) &&
		(os.Getenv("GROK_SESSION_ID") != "" || os.Getenv("GROK_HOOK_EVENT") != "") {
		claudeEnvInstance = false
		// The Grok session id arrives straight from hook stdin, so any same-user
		// process can set it. Only trust it as the handoff filename stem when it
		// is a clean base name — no path separators, no "."/".." — mirroring the
		// invariant sessionhandoff.Path enforces. A crafted id (e.g. "../x") is
		// rejected here and falls through to the no-op below, so it can never key
		// a write outside the 0700 handoff dir.
		if in.SessionID != "" && in.SessionID == filepath.Base(in.SessionID) &&
			in.SessionID != "." && in.SessionID != ".." {
			instanceID = in.SessionID
		}
	}
	if instanceID == "" || instanceID == "." || instanceID == string(filepath.Separator) || in.SessionID == "" {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: no usable instance/session id (instance=%q session_present=%v) — nothing to do\n",
			instanceID, in.SessionID != "")
		return nil
	}

	// One entry, written under the instance, stable, and (on Linux) owner keys. The adapter
	// derives its lookup key from CLAUDE_CODE_SESSION_ID (instanceIDFromEnv):
	//   - Claude Code ≤2.1.241 exports the EPHEMERAL per-MCP-spawn id there — the
	//     same id we get from CLAUDE_ENV_FILE (instanceID). <instance>.json matches.
	//   - Claude Code ≥2.1.245 exports the STABLE (resumed) session id there
	//     instead, so the adapter polls <stable>.json. Without the alias below,
	//     that file never existed and auto-reattach silently never fired.
	// The owner alias also covers pre-selection resume ids. All aliases
	// SHARE one UnixNano so the adapter's terminal-handoff walk terminates
	// on its not-newer guard instead of chasing between them; <stable>.json is
	// self-referential (StableSessionID == its own filename) and resolveTerminalHandoff
	// treats that as terminal. Each write is fail-closed (Path rejects an unsafe id);
	// we log a per-key failure but succeed as long as at least one key landed.
	entry := sessionhandoff.Entry{
		StableSessionID: in.SessionID,
		CWD:             in.CWD,
		Source:          in.Source,
		TranscriptPath:  in.TranscriptPath,
		UnixNano:        time.Now().UnixNano(),
	}
	wroteAny := false
	if err := sessionhandoff.Write(instanceID, entry); err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: write handoff (instance key %q): %v (ignoring)\n", instanceID, err)
	} else {
		wroteAny = true
	}
	// Skip the alias when the two ids are identical (the Grok branch above already
	// keyed by the stable id) so we never write the same file twice.
	if in.SessionID != instanceID {
		if err := sessionhandoff.Write(in.SessionID, entry); err != nil {
			fmt.Fprintf(os.Stderr, "c3-broker session-hook: write handoff (stable key %q): %v (ignoring)\n", in.SessionID, err)
		} else {
			wroteAny = true
		}
	}
	// Only the Claude-env branch may publish an owner alias: a nested Grok hook
	// can have an outer Claude ancestor without belonging to its conversation.
	if claudeEnvInstance {
		if key, ok := sessionHookOwnerKey(); ok && key != instanceID && key != in.SessionID {
			if err := sessionhandoff.Write(key, entry); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker session-hook: write handoff (owner key %q): %v (ignoring)\n", key, err)
			} else {
				wroteAny = true
			}
		}
	}
	if !wroteAny {
		return nil
	}

	// On a RESUMED session ONLY (never startup/clear/compact), surface any held
	// backlog into the agent's first-turn context so the durable queue drains
	// without waiting for the user to ask. Best-effort; failures print nothing.
	if in.Source == "resume" {
		cli := "claude"
		if os.Getenv("GROK_SESSION_ID") != "" || os.Getenv("GROK_HOOK_EVENT") != "" {
			cli = "grok"
		}
		printResumeBacklogHint(cli, in.SessionID)
	}
	return nil
}

// runAgySessionHook handles Antigravity CLI SessionStart and PreInvocation hooks.
// It writes a secret-free sessionhandoff under the agy owner key and conversation
// id, writes the volatile runtime agyhandoff endpoint (LS address + CSRF token)
// under the agy owner key when present and valid, and ALWAYS emits valid JSON on
// stdout and returns nil.
func runAgySessionHook(in sessionHookInput, envConvID string) error {
	convID := strings.TrimSpace(in.SessionID)
	if convID == "" {
		convID = envConvID
	}
	if err := agyhandoff.ValidateConversationID(convID); err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: agy: invalid conversation id: %v (ignoring)\n", err)
		fmt.Println("{}")
		return nil
	}

	now := time.Now().UnixNano()
	entry := sessionhandoff.Entry{
		StableSessionID: convID,
		CWD:             in.CWD,
		Source:          in.Source,
		TranscriptPath:  in.TranscriptPath,
		UnixNano:        now,
	}

	agyOwnerKey, hasAgyOwner := sessionHookAgyOwnerKey()
	wroteAny := false
	if hasAgyOwner {
		if err := sessionhandoff.Write(agyOwnerKey, entry); err != nil {
			fmt.Fprintf(os.Stderr, "c3-broker session-hook: agy: write handoff (owner key %q): %v (ignoring)\n", agyOwnerKey, err)
		} else {
			wroteAny = true
		}
	}
	if convID != agyOwnerKey {
		if err := sessionhandoff.Write(convID, entry); err != nil {
			fmt.Fprintf(os.Stderr, "c3-broker session-hook: agy: write handoff (conversation key %q): %v (ignoring)\n", convID, err)
		} else {
			wroteAny = true
		}
	}

	lsAddr := strings.TrimSpace(os.Getenv("ANTIGRAVITY_LS_ADDRESS"))
	csrfToken := os.Getenv("ANTIGRAVITY_CSRF_TOKEN")
	if hasAgyOwner && lsAddr != "" && csrfToken != "" {
		agentAPIExe := strings.TrimSpace(os.Getenv("ANTIGRAVITY_AGENTAPI_EXE"))
		if agentAPIExe != "" && agyhandoff.ValidateAgentAPIExe(agentAPIExe) != nil {
			fmt.Fprintf(os.Stderr, "c3-broker session-hook: agy: ignoring invalid ANTIGRAVITY_AGENTAPI_EXE\n")
			agentAPIExe = ""
		}
		ep := agyhandoff.LiveEndpoint{
			ConversationID: convID,
			LSAddress:      lsAddr,
			CSRFToken:      csrfToken,
			AgentAPIExe:    agentAPIExe,
			UnixNano:       now,
		}
		_ = agyhandoff.PruneDead()
		if err := agyhandoff.Write(agyOwnerKey, ep); err != nil {
			fmt.Fprintf(os.Stderr, "c3-broker session-hook: agy: write live endpoint: %v (ignoring)\n", err)
		}
	}

	if wroteAny && in.Source == "resume" {
		if hint := resumeBacklogHintText("agy", convID); hint != "" {
			writeAgyHookInjectSystemMessage(hint)
			return nil
		}
	}
	fmt.Println("{}")
	return nil
}

func writeAgyHookInjectSystemMessage(hint string) {
	payload := agyHookOutput{
		InjectSteps: []agyHookInjectStep{
			{
				SystemMessage: &agyHookSystemMessage{
					SystemMessage: hint,
				},
			},
		},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		fmt.Println("{}")
		return
	}
	fmt.Println(string(data))
}

// printResumeBacklogHint prints ONE SessionStart-context line when the resumed
// session's last-attached topic still has held messages in the durable queue,
// telling the agent to call fetch_queue at the start of its first reply.
//
// It is a filesystem-only HINT — mappings.json plus the lock-free queue store —
// and NEVER touches the broker socket (session_hook's load-bearing invariant,
// see the runSessionHook doc): any error (unresolvable path, unreadable mappings,
// no attachment, empty queue) prints nothing and returns. Slight staleness is
// acceptable: the append-only store tolerates concurrent broker writes, and this
// is only a hint. A SessionStart hook's stdout is added to the model's context
// (Claude Code hooks contract, verified 2026-07-18), so one plain line suffices —
// no structured JSON needed.
func printResumeBacklogHint(cli, stableID string) {
	if hint := resumeBacklogHintText(cli, stableID); hint != "" {
		fmt.Println(hint)
	}
}

func resumeBacklogHintText(cli, stableID string) string {
	path, err := mappings.DefaultPath()
	if err != nil {
		return ""
	}
	mf, err := mappings.Read(path)
	if err != nil {
		return ""
	}
	sa, ok := mf.LookupSessionAttachment(cli, stableID)
	if !ok {
		return ""
	}
	store, err := queue.NewStore(queue.QueueDir())
	if err != nil {
		return ""
	}
	// Mirror routeKeyFromSessionAttachment (internal/broker/attach.go), but produce
	// a queue.RouteKey directly. sa.TopicID nil ⇒ DM/no-topic (File() → "…__none").
	n, _ := store.Pending(queue.RouteKey{Channel: sa.Channel, ChatID: sa.ChatID, TopicID: sa.TopicID})
	if n <= 0 {
		return ""
	}
	name := sa.Name
	if name == "" {
		name = "the last topic"
	}
	noun := "message"
	if n > 1 {
		noun = "messages"
	}
	return fmt.Sprintf("C3: this resumed session re-attaches to Telegram topic %q — %d held %s waiting in the durable queue. At the start of your first reply, call fetch_queue to surface them to the user before proceeding.", name, n, noun)
}
