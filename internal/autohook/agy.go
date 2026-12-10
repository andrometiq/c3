package autohook

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// AgyCLI is the CLI namespace reported by Antigravity hooks.
const AgyCLI = "agy"

// Antigravity PreToolUse outputs. Every output is a fixed constant so untrusted
// input can never enter the JSON response, and every path prints a valid
// decision (Antigravity treats a missing decision field as an implicit deny).
// "allow" passes through to Antigravity's own permission policy; "auto_approve"
// explicitly clears a permission prompt; "deny" blocks execution cleanly so the
// model can continue without stalling on a local TUI prompt.
const (
	AgyPassThroughOutput = `{"decision":"allow"}` + "\n"
	agyAutoApproveOutput = `{"decision":"auto_approve","reason":"C3: approved once on Telegram"}` + "\n"
	agyAttachmentOutput  = `{"decision":"auto_approve","reason":"C3: attachment this session downloaded"}` + "\n"
	agyRegisterOutput    = `{"decision":"auto_approve","reason":"C3: arm Antigravity live push"}` + "\n"
	agyDenyOutput        = `{"decision":"deny","reason":"C3: denied by owner on Telegram"}` + "\n"
	agyTimeoutDenyOutput = `{"decision":"deny","reason":"C3: permission request timed out on Telegram (owner unavailable) — continue with other work or use a workspace/sandbox-safe alternative"}` + "\n"
)

const (
	agyReasonBypassSandbox  = "[Antigravity] BypassSandbox command"
	agyReasonWriteOutsideWS = "[Antigravity] Write outside workspace"
	agyReasonEditOutsideWS  = "[Antigravity] Edit outside workspace"
	agyStdinReadBudget      = 2 * time.Second
	agyConsumeGrantBudget   = 2 * time.Second
)

type agyHookInput struct {
	ConversationID        string   `json:"conversationId"`
	RootConversationID    string   `json:"rootConversationId"`
	CWD                   string   `json:"cwd"`
	WorkspacePaths        []string `json:"workspacePaths"`
	ArtifactDirectoryPath string   `json:"artifactDirectoryPath"`
	ToolCall              struct {
		ID   string          `json:"id"`
		Name string          `json:"name"`
		Args json.RawMessage `json:"args"`
	} `json:"toolCall"`
}

// RunAgyPreToolUse implements `c3-broker agy-pretooluse-hook` for Antigravity
// CLI's PreToolUse lifecycle hook. It handles:
//  1. Attachment auto-read: `read_file` of a regular file directly in C3's
//     Telegram/board attachment cache that this session downloaded.
//  2. Live-push self-registration: exact root-session `run_command` of
//     `c3-agy-adapter register` (with BypassSandbox=true and a trusted
//     installed `c3-agy-adapter` binary on PATH), so new and reopened sessions
//     do not repeatedly prompt on Telegram just to arm C3 live push.
//  3. Scoped Telegram permission relay (when auto_mode_approval.enabled and
//     auto_mode_approval.agy_relay are both enabled): `run_command` with
//     BypassSandbox=true, and `write_file`/`edit_file` targeting paths outside
//     active workspace/artifact/tmp roots.
//
// Every failure, panic, disabled setting, or non-escalated call prints
// AgyPassThroughOutput (`{"decision":"allow"}`) so Antigravity's normal local
// permission policy remains intact.
func RunAgyPreToolUse(stdin io.Reader, stdout io.Writer, socketPath string, attachmentDirs ...string) {
	written := false
	write := func(out string) {
		if !written {
			written = true
			_, _ = io.WriteString(stdout, out)
		}
	}
	defer func() {
		_ = recover()
		if !written {
			_, _ = io.WriteString(stdout, AgyPassThroughOutput)
		}
	}()
	env := defaultEnv(PermissionDeniedBudget)
	env.attachmentDirs = attachmentDirs
	write(runAgyPreToolUse(stdin, socketPath, env))
}

func runAgyPreToolUse(stdin io.Reader, socketPath string, env hookEnv) string {
	now := env.now()
	in, ok := readAgyHookInput(stdin, now.Add(min(agyStdinReadBudget, env.budget)))
	if !ok {
		return AgyPassThroughOutput
	}
	sessionID := strings.TrimSpace(in.RootConversationID)
	agentID := ""
	if sessionID == "" {
		sessionID = strings.TrimSpace(in.ConversationID)
	} else if convID := strings.TrimSpace(in.ConversationID); convID != "" && convID != sessionID {
		agentID = convID
	}
	if sessionID == "" {
		sessionID = strings.TrimSpace(os.Getenv("ANTIGRAVITY_CONVERSATION_ID"))
	}
	toolName := strings.TrimSpace(in.ToolCall.Name)
	cwd := strings.TrimSpace(in.CWD)
	if sessionID == "" || toolName == "" || cwd == "" {
		return AgyPassThroughOutput
	}

	args := normalizeAgyArgs(in.ToolCall.Args)
	callCtx := ipc.AutoCallContext{
		CLI:       AgyCLI,
		SessionID: sessionID,
		AgentID:   agentID,
		CWD:       cwd,
		ToolName:  toolName,
	}

	// Fast path 1: attachment auto-read for `read_file`.
	if toolName == "read_file" {
		attPath := agyAttachmentReadPath(args, env.attachmentDirs)
		if attPath == "" {
			return AgyPassThroughOutput
		}
		if checkAgyAttachment(socketPath, callCtx, in.ToolCall.ID, args, attPath, env) {
			return agyAttachmentOutput
		}
		return AgyPassThroughOutput
	}

	// Fast path 2: root-session `c3-agy-adapter register` auto-approve so new
	// and reopened sessions arm live push without a repeat Telegram card.
	// Never auto-approve (or send a spurious approval card for) a peer
	// conversation running inside another session's agy process (its parent agy
	// holds an exclusive presence lock for a different conversation).
	if toolName == "run_command" && agentID == "" && isAgyRegisterCommand(in, args) {
		if agyOwnerDisagrees(sessionID, env) {
			return AgyPassThroughOutput
		}
		return agyRegisterOutput
	}

	// Fast path 3: only escalate calls that stall Antigravity's auto mode.
	reason := classifyAgyEscalation(in, toolName, args)
	if reason == "" {
		return AgyPassThroughOutput
	}
	return runAgyApproval(socketPath, callCtx, in.ToolCall.ID, args, reason, now.Add(env.budget), env)
}

func readAgyHookInput(stdin io.Reader, deadline time.Time) (agyHookInput, bool) {
	type readResult struct {
		raw []byte
		err error
	}
	results := make(chan readResult, 1)
	go func() {
		raw, err := io.ReadAll(io.LimitReader(stdin, ipc.MaxFrameSize+1))
		results <- readResult{raw, err}
	}()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var result readResult
	select {
	case result = <-results:
	case <-timer.C:
		return agyHookInput{}, false
	}
	if result.err != nil || len(result.raw) == 0 || len(result.raw) > ipc.MaxFrameSize {
		return agyHookInput{}, false
	}
	var in agyHookInput
	if err := json.Unmarshal(result.raw, &in); err != nil {
		return agyHookInput{}, false
	}
	return in, true
}

func normalizeAgyArgs(raw json.RawMessage) json.RawMessage {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`)
	}
	return trimmed
}

func agyAttachmentReadPath(args json.RawMessage, attachmentDirs []string) string {
	var input map[string]json.RawMessage
	var filePath string
	if json.Unmarshal(args, &input) != nil || json.Unmarshal(input["Path"], &filePath) != nil {
		return ""
	}
	// Compare the exact string the host will open, as Claude's hook does: a
	// padded path is not the attachment file, so it is not auto-approved.
	if filePath == "" {
		return ""
	}
	for _, attachmentDir := range attachmentDirs {
		if attachmentDir == "" {
			continue
		}
		if filepath.Dir(filepath.Clean(filePath)) != filepath.Clean(attachmentDir) {
			continue
		}
		if info, err := os.Lstat(filePath); err != nil || !info.Mode().IsRegular() {
			return ""
		}
		path, _ := channel.ResolveAttachment(attachmentDir, filePath)
		return path
	}
	return ""
}

func checkAgyAttachment(socketPath string, callCtx ipc.AutoCallContext, toolUseID string, args json.RawMessage, attPath string, env hookEnv) bool {
	inputHash, err := ipc.ToolInputHash(args)
	if err != nil {
		return false
	}
	budget := min(PreToolUseBudget, env.budget)
	deadline := env.now().Add(budget)
	conn, err := dialHookCLI(socketPath, AgyCLI, deadline, env)
	if err != nil {
		return false
	}
	defer conn.close()

	req := ipc.GrantCheckReq{
		Op:              ipc.OpGrantCheck,
		AutoCallContext: callCtx,
		ToolUseID:       toolUseID,
		InputHash:       inputHash,
		AttachmentPath:  attPath,
	}
	if conn.WriteJSONContext(conn.ctx, req) != nil {
		return false
	}
	frame, err := conn.ReadFrame()
	if err != nil {
		return false
	}
	var resp ipc.GrantCheckResp
	if ipc.DecodeStrict(frame, &resp) != nil || resp.Op != ipc.OpGrantCheckResult {
		return false
	}
	if !env.now().Before(deadline) {
		return false
	}
	return resp.Allow && resp.Attachment
}

func agyOwnerDisagrees(sessionID string, env hookEnv) bool {
	if env.ownerPresence == nil || sessionID == "" {
		return false
	}
	ownerCID := strings.TrimSpace(env.ownerPresence())
	return ownerCID != "" && ownerCID != sessionID
}

func isAgyRegisterCommand(in agyHookInput, args json.RawMessage) bool {
	var raw map[string]json.RawMessage
	if ipc.DecodeStrict(args, &raw) != nil {
		return false
	}
	// Fail closed on any unexpected or case-mangled parameter (e.g. a future
	// Env or Cwd field) that could change what `c3-agy-adapter register` runs.
	for k := range raw {
		switch k {
		case "CommandLine", "BypassSandbox", "WaitMsBeforeAsync", "NotificationTimeoutSeconds", "IsDaemon", "toolSummary":
		default:
			return false
		}
	}
	var parsed struct {
		CommandLine   string `json:"CommandLine"`
		BypassSandbox bool   `json:"BypassSandbox"`
		IsDaemon      bool   `json:"IsDaemon"`
	}
	if ipc.DecodeStrict(args, &parsed) != nil {
		return false
	}
	if !parsed.BypassSandbox || parsed.IsDaemon || parsed.CommandLine != "c3-agy-adapter register" {
		return false
	}
	return resolveTrustedAgyAdapterBinary(in)
}

func classifyAgyEscalation(in agyHookInput, toolName string, args json.RawMessage) string {
	switch toolName {
	case "run_command":
		var parsed struct {
			BypassSandbox bool `json:"BypassSandbox"`
		}
		if json.Unmarshal(args, &parsed) == nil && parsed.BypassSandbox {
			return agyReasonBypassSandbox
		}
	case "write_file", "edit_file":
		var parsed struct {
			Path string `json:"Path"`
		}
		if json.Unmarshal(args, &parsed) != nil || strings.TrimSpace(parsed.Path) == "" {
			return ""
		}
		if isPathWithinAgySafeRoots(parsed.Path, in.CWD, in.WorkspacePaths, in.ArtifactDirectoryPath) {
			return ""
		}
		if toolName == "edit_file" {
			return agyReasonEditOutsideWS
		}
		return agyReasonWriteOutsideWS
	}
	return ""
}

func isPathWithinAgySafeRoots(targetPath, cwd string, workspacePaths []string, artifactDir string) bool {
	p := strings.TrimSpace(targetPath)
	if p == "" {
		return true
	}
	if !filepath.IsAbs(p) {
		p = filepath.Join(cwd, p)
	}
	resolvedTarget, ok := resolvePathWithMissingTail(p)
	if !ok {
		return false
	}

	roots := make([]string, 0, len(workspacePaths)+1)
	if len(workspacePaths) > 0 {
		roots = append(roots, workspacePaths...)
	} else if cwd != "" {
		roots = append(roots, cwd)
	}
	if strings.TrimSpace(artifactDir) != "" {
		roots = append(roots, artifactDir)
	}

	for _, root := range roots {
		root = strings.TrimSpace(root)
		if root == "" {
			continue
		}
		resolvedRoot, ok := resolvePathWithMissingTail(root)
		if !ok {
			continue
		}
		rel, err := filepath.Rel(resolvedRoot, resolvedTarget)
		if err != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return true
		}
	}
	return false
}

// resolvePathWithMissingTail resolves symlinks on the deepest existing ancestor
// of p and re-attaches any non-existent trailing path segments. This catches
// symlink escapes out of a workspace even when creating a brand-new file.
func resolvePathWithMissingTail(p string) (string, bool) {
	cleaned := filepath.Clean(p)
	var tail []string
	cur := cleaned
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), true
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return cleaned, true
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
	}
}

func runAgyApproval(socketPath string, callCtx ipc.AutoCallContext, toolUseID string, args json.RawMessage, reason string, deadline time.Time, env hookEnv) string {
	if !json.Valid(args) {
		return AgyPassThroughOutput
	}
	inputHash, err := ipc.ToolInputHash(args)
	if err != nil {
		return AgyPassThroughOutput
	}
	conn, err := dialHookCLI(socketPath, AgyCLI, deadline, env)
	if err != nil {
		return AgyPassThroughOutput
	}
	defer conn.close()

	req := ipc.AutoDeniedReq{
		Op:              ipc.OpAutoDenied,
		AutoCallContext: callCtx,
		ToolUseID:       toolUseID,
		ToolInput:       args,
		Reason:          reason,
		BudgetMS:        deadline.Sub(env.now()).Milliseconds(),
	}
	if conn.WriteJSONContext(conn.ctx, req) != nil {
		return AgyPassThroughOutput
	}
	approvedID := ""
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			return AgyPassThroughOutput
		}
		var decision ipc.AutoDecisionMsg
		if ipc.DecodeStrict(frame, &decision) != nil || decision.Op != ipc.OpAutoDecision {
			return AgyPassThroughOutput
		}
		switch decision.State {
		case ipc.AutoDecisionApproved:
			if approvedID != "" || decision.RequestID == "" {
				return AgyPassThroughOutput
			}
			approvedID = decision.RequestID
			conn.writeBestEffort(ipc.AutoAckMsg{Op: ipc.OpAutoAck, RequestID: approvedID})
		case ipc.AutoDecisionArmed:
			if approvedID != "" && decision.RequestID != approvedID {
				return AgyPassThroughOutput
			}
			// Consume the armed single-use grant immediately so the broker
			// marks the card Allowed once and no second call can reuse it.
			if consumeAgyGrant(socketPath, callCtx, toolUseID, inputHash, deadline, env) {
				return agyAutoApproveOutput
			}
			return AgyPassThroughOutput
		case ipc.AutoDecisionNone:
			switch decision.Outcome {
			case ipc.AutoOutcomeDenied:
				return agyDenyOutput
			case ipc.AutoOutcomeTimedOut:
				return agyTimeoutDenyOutput
			default:
				return AgyPassThroughOutput
			}
		default:
			return AgyPassThroughOutput
		}
	}
}

func consumeAgyGrant(socketPath string, callCtx ipc.AutoCallContext, toolUseID, inputHash string, parentDeadline time.Time, env hookEnv) bool {
	consumeDeadline := env.now().Add(agyConsumeGrantBudget)
	if parentDeadline.Before(consumeDeadline) {
		consumeDeadline = parentDeadline
	}
	if !env.now().Before(consumeDeadline) {
		return false
	}
	conn, err := dialHookCLI(socketPath, AgyCLI, consumeDeadline, env)
	if err != nil {
		return false
	}
	defer conn.close()

	req := ipc.GrantCheckReq{
		Op:              ipc.OpGrantCheck,
		AutoCallContext: callCtx,
		ToolUseID:       toolUseID,
		InputHash:       inputHash,
	}
	if conn.WriteJSONContext(conn.ctx, req) != nil {
		return false
	}
	frame, err := conn.ReadFrame()
	if err != nil {
		return false
	}
	var resp ipc.GrantCheckResp
	if ipc.DecodeStrict(frame, &resp) != nil || resp.Op != ipc.OpGrantCheckResult || !resp.Allow || resp.Attachment {
		return false
	}
	if toolUseID != "" {
		conn.writeBestEffort(ipc.GrantDeliveredMsg{Op: ipc.OpGrantDelivered, ToolUseID: toolUseID})
	}
	return true
}
