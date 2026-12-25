package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/proctree"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

var sessionHookOwnerKey = func() (string, bool) {
	return hostid.OwnerKey(os.Getppid(), hostid.PlatformProcReaders())
}

// agyHookOwnerKey names the agy process this hook runs for, as the adapter
// (agy's direct child) names its parent: boot id, pid and start time, so a
// later agy reusing the pid never adopts this conversation. Antigravity runs
// hook commands through `sh -c`, so walk past that shell to the agy ancestor.
// Supported on Linux, macOS, and Windows; elsewhere no alias is written.
var agyHookOwnerKey = func() (string, bool) {
	return hostid.ProcessKey(proctree.BestEffortCallerPID())
}

// agyHookOwnerPresence returns the exclusive presence conversation id held by
// the calling agy process on Linux (or "" when unavailable). Replaceable in
// tests so runs inside an agy session remain hermetic.
var agyHookOwnerPresence = proctree.AgyCallerPresenceConversationID

// sessionHookInput is the subset of the SessionStart hook's stdin JSON we use.
// Claude Code sends {session_id, cwd, source, transcript_path, hook_event_name};
// extra fields are ignored.
type sessionHookInput struct {
	SessionID      string `json:"session_id"`
	CWD            string `json:"cwd"`
	Source         string `json:"source"`
	TranscriptPath string `json:"transcript_path"`
}

// runSessionHook implements `c3-broker session-hook`, wired to C3 SessionStart
// hooks for Claude Code and Grok Build.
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
// CRITICAL: NEVER touches the broker socket; ALWAYS exit 0 (hook must not break
// the user's session).
func runSessionHook() error {
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: read stdin: %v (ignoring)\n", err)
		return nil
	}
	var in sessionHookInput
	if err := json.Unmarshal(raw, &in); err != nil {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: parse stdin: %v (ignoring)\n", err)
		return nil
	}
	// Grok/Antigravity hooks may use camelCase fields (sessionId, conversationId,
	// transcriptPath, hookEventName); parse them via a second pass.
	var alt struct {
		SessionID      string `json:"sessionId"`
		ConversationID string `json:"conversation_id"`
		ConvID         string `json:"conversationId"`
		RootConvID     string `json:"rootConversationId"`
		CWD            string `json:"cwd"`
		Source         string `json:"source"`
		TranscriptPath string `json:"transcript_path"`
		TranscriptCam  string `json:"transcriptPath"`
		HookEventCam   string `json:"hookEventName"`
	}
	_ = json.Unmarshal(raw, &alt)
	if in.SessionID == "" {
		if alt.SessionID != "" {
			in.SessionID = alt.SessionID
		} else if alt.ConversationID != "" {
			in.SessionID = alt.ConversationID
		} else if alt.ConvID != "" {
			in.SessionID = alt.ConvID
		}
	}
	if in.CWD == "" {
		in.CWD = alt.CWD
	}
	if in.Source == "" {
		in.Source = alt.Source
	}
	if in.TranscriptPath == "" {
		if alt.TranscriptPath != "" {
			in.TranscriptPath = alt.TranscriptPath
		} else if alt.TranscriptCam != "" {
			in.TranscriptPath = alt.TranscriptCam
		}
	}
	if in.SessionID == "" {
		if s := os.Getenv("ANTIGRAVITY_CONVERSATION_ID"); s != "" {
			in.SessionID = s
		} else if s := os.Getenv("GROK_SESSION_ID"); s != "" {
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
	agyHook := false
	if env := os.Getenv("CLAUDE_ENV_FILE"); env != "" {
		instanceID = filepath.Base(filepath.Dir(env))
		claudeEnvInstance = true
	}
	// Grok / Antigravity: no CLAUDE_ENV_FILE — key the handoff by the stable
	// session id itself. Only take this path when Grok or Antigravity markers
	// are present so Claude hooks without CLAUDE_ENV_FILE still no-op
	// (TestRunSessionHook_EmptyEnvFileNoOp).
	isGrokEnv := os.Getenv("GROK_SESSION_ID") != "" || os.Getenv("GROK_HOOK_EVENT") != ""
	isAgyEnv := os.Getenv("ANTIGRAVITY_CONVERSATION_ID") != "" || (alt.HookEventCam == "SessionStart" && alt.ConvID != "" && !claudeEnvInstance && !isGrokEnv)
	if (instanceID == "" || instanceID == "." || instanceID == string(filepath.Separator)) && (isGrokEnv || isAgyEnv) {
		claudeEnvInstance = false
		agyHook = isAgyEnv && !isGrokEnv
		// Session id arrives from hook stdin, so only trust it as a handoff
		// filename stem when it is a clean base name (no path separators or dots).
		if in.SessionID != "" && in.SessionID == filepath.Base(in.SessionID) &&
			in.SessionID != "." && in.SessionID != ".." {
			instanceID = in.SessionID
		}
	}
	if instanceID == "" || instanceID == "." || instanceID == string(filepath.Separator) || in.SessionID == "" {
		fmt.Fprintf(os.Stderr, "c3-broker session-hook: no usable instance/session id (instance=%q session_present=%v) — nothing to do\n",
			instanceID, in.SessionID != "")
		if agyHook {
			fmt.Println("{}")
		}
		return nil
	}
	if agyHook {
		// Never overwrite the parent agy process's owner handoff or inject
		// backlog hints from a nested subagent or a foreign peer conversation
		// woken inside another conversation's agy process.
		rootID := strings.TrimSpace(alt.RootConvID)
		convID := strings.TrimSpace(alt.ConvID)
		if convID == "" {
			convID = strings.TrimSpace(in.SessionID)
		}
		if rootID != "" && convID != "" && rootID != convID {
			fmt.Println("{}")
			return nil
		}
		if ownerCID := strings.TrimSpace(agyHookOwnerPresence()); ownerCID != "" && ownerCID != strings.TrimSpace(in.SessionID) {
			fmt.Println("{}")
			return nil
		}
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
	// Antigravity: publish an agy-owner-<boot8>_<pid>_<start> alias (the agy
	// process's identity, hostid.ProcessKey) so the sibling MCP c3-agy-adapter
	// under the same agy process can discover the active conversation ID
	// before any tool call.
	if agyHook {
		if pk, ok := agyHookOwnerKey(); ok {
			ownerKey := "agy-owner-" + pk
			if err := sessionhandoff.Write(ownerKey, entry); err != nil {
				fmt.Fprintf(os.Stderr, "c3-broker session-hook: write handoff (agy owner key %q): %v (ignoring)\n", ownerKey, err)
			} else {
				wroteAny = true
			}
		}
	}
	if !wroteAny {
		if agyHook {
			fmt.Println("{}")
		}
		return nil
	}

	// Antigravity hooks require valid JSON on stdout. Surface any held backlog
	// for a previously-attached conversation via injectSteps; otherwise print {}.
	if agyHook {
		if hint := resumeBacklogHintText("agy", in.SessionID); hint != "" {
			out, err := json.Marshal(map[string]any{
				"injectSteps": []map[string]any{
					{"systemMessage": map[string]string{"systemMessage": hint}},
				},
			})
			if err == nil {
				fmt.Println(string(out))
				return nil
			}
		}
		fmt.Println("{}")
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
	if !ok || !sa.Recoverable(time.Now(), broker.SessionAttachmentTTL) {
		return ""
	}
	routes := sa.Routes
	if len(routes) == 0 {
		routes = []mappings.RouteRef{{Channel: sa.Channel, ChatID: sa.ChatID, TopicID: sa.TopicID, Name: sa.Name}}
	}
	total, held := 0, []string(nil)
	for i, n := range countQueued(routes) {
		if n > 0 {
			total += n
			held = append(held, fmt.Sprintf("%d in %s", n, routeText(routes[i])))
		}
	}
	if total == 0 {
		return ""
	}
	noun := "message"
	if total > 1 {
		noun = "messages"
	}
	return fmt.Sprintf("C3: %d held %s waiting in the durable queue for this resumed session (%s). At the start of your first reply, call fetch_queue to surface them to the user before proceeding.", total, noun, strings.Join(held, ", "))
}

func routeText(route mappings.RouteRef) string {
	switch {
	case route.Channel == "web":
		return "the web chat"
	case route.Channel == channel.BoardChannelName:
		return cmp.Or(route.Name, "a board")
	case route.TopicID == nil && route.ChatID < 0:
		return "the group chat"
	case route.TopicID == nil:
		return "the private chat"
	case route.Name == "":
		return "the last topic"
	}
	return fmt.Sprintf("the Telegram topic %q", route.Name)
}

// countQueued tells how many messages wait for each of routes. It makes no queue folder.
func countQueued(routes []mappings.RouteRef) []int {
	counts := make([]int, len(routes))
	folder := queue.QueueDir()
	if info, err := os.Stat(folder); err != nil || !info.IsDir() {
		return counts
	}
	store, err := queue.NewStore(folder)
	if err != nil {
		return counts
	}
	for i, route := range routes {
		counts[i], _ = store.Pending(queue.RouteKey{Channel: route.Channel, ChatID: route.ChatID, TopicID: route.TopicID})
	}
	return counts
}
