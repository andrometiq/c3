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
	"github.com/Andrometiq/c3/internal/mcptools"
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
	agyPolicyAllowOutput = `{"decision":"auto_approve","reason":"C3: allowed by auto_mode_approval policy"}` + "\n"
	agyAttachmentOutput  = `{"decision":"auto_approve","reason":"C3: attachment this session downloaded"}` + "\n"
	agyRegisterOutput    = `{"decision":"auto_approve","reason":"C3: arm Antigravity live push"}` + "\n"
	agyDenyOutput        = `{"decision":"deny","reason":"C3: denied by owner on Telegram"}` + "\n"
	agyTimeoutDenyOutput = `{"decision":"deny","reason":"C3: permission request timed out on Telegram (owner unavailable) — continue with other work or use a workspace/sandbox-safe alternative"}` + "\n"
	agyCancelDenyOutput  = `{"decision":"deny","reason":"C3: permission request was cancelled (broker restarting, approval queue full, or delivery interrupted) — retry the call shortly or use a workspace/sandbox-safe alternative"}` + "\n"
	agyAskRedirectOutput = `{"decision":"deny","reason":"C3: this session is attached to Telegram — use C3's ask tool instead of local ask_question so the owner can answer on Telegram"}` + "\n"
)

const (
	agyReasonBypassSandbox  = "[Antigravity] BypassSandbox command"
	agyReasonWriteOutsideWS = "[Antigravity] Write outside workspace"
	agyReasonEditOutsideWS  = "[Antigravity] Edit outside workspace"
	agyReasonReadOutsideWS  = "[Antigravity] Read outside workspace"
	agyReasonC3MCPTool      = "[Antigravity] C3 MCP tool"
	agyReasonAskQuestion    = "[Antigravity] CLI ask_question while attached"
	agyStdinReadBudget      = 2 * time.Second
	agyPolicyBudget         = 2 * time.Second
	agyConsumeGrantBudget   = 2 * time.Second
	agyConsumeGrantMargin   = 5 * time.Second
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
//     Telegram/board/upload attachment cache that this session downloaded.
//  2. Live-push self-registration: exact root-session `run_command` of
//     `c3-agy-adapter register` (with BypassSandbox=true, or BypassSandbox
//     omitted when sandbox is disabled, and a trusted installed
//     `c3-agy-adapter` binary on PATH), so new and reopened sessions do not
//     repeatedly prompt on Telegram just to arm C3 live push.
//  3. Scoped Telegram permission relay (when auto_mode_approval.enabled and
//     auto_mode_approval.agy_relay are both enabled): `run_command` with
//     BypassSandbox=true, and `write_file`/`edit_file` targeting paths outside
//     active workspace/artifact/tmp roots.
//
// Every failure, panic, disabled setting, or non-escalated call prints
// AgyPassThroughOutput (`{"decision":"allow"}`) so Antigravity's normal local
// permission policy remains intact.
func RunAgyPreToolUse(stdin io.Reader, stdout io.Writer, socketPath string, attachmentDirs ...string) {
	w := &agyDecisionWriter{out: stdout}
	defer func() {
		_ = recover()
		if !w.written {
			_ = w.write(AgyPassThroughOutput)
		}
	}()
	env := defaultEnv(PermissionDeniedBudget)
	env.attachmentDirs = attachmentDirs
	env.t3Thread = agyT3Thread()
	runAgyPreToolUseWithWriter(stdin, w, socketPath, env)
}

// RunAgyT3PreToolUse implements `c3-broker agy-pretooluse-hook --t3` for the
// hook in C3's c3-t3 Antigravity plugin (hooks, rules and skills; no MCP
// server) installed in T3 Code profiles. It ALWAYS
// stays on the T3 path (never falling back to standalone Antigravity Telegram
// approval cards or denies), even if ANTIGRAVITY_APP_DATA_DIR is absent from
// hook subprocesses.
func RunAgyT3PreToolUse(stdin io.Reader, stdout io.Writer, socketPath string, attachmentDirs ...string) {
	w := &agyDecisionWriter{out: stdout}
	defer func() {
		_ = recover()
		if !w.written {
			_ = w.write(AgyPassThroughOutput)
		}
	}()
	env := defaultEnv(PermissionDeniedBudget)
	env.attachmentDirs = attachmentDirs
	env.forceT3 = true
	env.t3Thread = strings.TrimSpace(os.Getenv("T3CODE_THREAD_ID"))
	runAgyPreToolUseWithWriter(stdin, w, socketPath, env)
}

// agyDecisionWriter enforces that at most one Antigravity decision JSON line is
// ever written to stdout across normal paths, grant confirmation, and panic
// recovery.
type agyDecisionWriter struct {
	out     io.Writer
	written bool
}

func (w *agyDecisionWriter) write(s string) error {
	if w.written {
		return nil
	}
	w.written = true
	_, err := io.WriteString(w.out, s)
	return err
}

func runAgyPreToolUse(stdin io.Reader, socketPath string, env hookEnv) string {
	var buf bytes.Buffer
	w := &agyDecisionWriter{out: &buf}
	runAgyPreToolUseWithWriter(stdin, w, socketPath, env)
	if !w.written {
		_ = w.write(AgyPassThroughOutput)
	}
	return buf.String()
}

func runAgyPreToolUseWithWriter(stdin io.Reader, w *agyDecisionWriter, socketPath string, env hookEnv) {
	now := env.now()
	in, ok := readAgyHookInput(stdin, now.Add(min(agyStdinReadBudget, env.budget)))
	if !ok {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	if env.forceT3 {
		if env.t3Thread == "" {
			_ = w.write(AgyPassThroughOutput)
			return
		}
		runAgyT3PreToolUse(in, w, socketPath, env, now)
		return
	}
	if env.t3Thread == "" {
		env.t3Thread = agyT3ThreadForInput(in)
	}
	if env.t3Thread != "" {
		runAgyT3PreToolUse(in, w, socketPath, env, now)
		return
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
		_ = w.write(AgyPassThroughOutput)
		return
	}
	// Never auto-approve or send approval cards for a foreign peer conversation
	// woken inside another session's agy process (its parent agy holds an
	// exclusive presence lock for a different conversation).
	if agyOwnerDisagrees(sessionID, env) {
		_ = w.write(AgyPassThroughOutput)
		return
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
		if attPath := agyAttachmentReadPath(args, env.attachmentDirs); attPath != "" {
			if checkAgyAttachment(socketPath, callCtx, in.ToolCall.ID, args, attPath, env) {
				_ = w.write(agyAttachmentOutput)
				return
			}
		}
	}

	// Fast path 2: root-session `c3-agy-adapter register` auto-approve so new
	// and reopened sessions arm live push without a repeat Telegram card.
	if toolName == "run_command" && agentID == "" && isAgyRegisterCommand(in, args) {
		_ = w.write(agyRegisterOutput)
		return
	}

	// Fast path 3: escalate calls that can stall a Telegram-attached session
	// on local CLI prompts (BypassSandbox commands, outside-workspace file
	// ops, C3 MCP tools, and local ask_question).
	reason := classifyAgyEscalation(in, toolName, args)
	if reason == "" {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	budget := env.budget
	if reason == agyReasonC3MCPTool || reason == agyReasonAskQuestion {
		budget = min(agyPolicyBudget, budget)
	}
	runAgyApproval(w, socketPath, callCtx, in.ToolCall.ID, args, reason, now.Add(budget), env)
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
	// padded path is not the attachment file, so it is not auto-approved
	// (reject whitespace explicitly since Windows Lstat strips trailing spaces).
	if filePath == "" || strings.TrimSpace(filePath) != filePath {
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
		T3Thread:        env.t3Thread,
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
	// When Antigravity runs with sandbox enabled, only BypassSandbox:true needs
	// auto-approval (explicit BypassSandbox:false stays sandboxed). When sandbox
	// is disabled, Antigravity omits BypassSandbox from the run_command schema
	// entirely — allow that exact no-sandbox invocation too.
	_, hasBypass := raw["BypassSandbox"]
	if (hasBypass && !parsed.BypassSandbox) || parsed.IsDaemon || parsed.CommandLine != "c3-agy-adapter register" {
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
		if json.Unmarshal(args, &parsed) != nil || parsed.Path == "" {
			return ""
		}
		if isPathWithinAgySafeRoots(parsed.Path, in.CWD, in.WorkspacePaths, in.ArtifactDirectoryPath) {
			return ""
		}
		if toolName == "edit_file" {
			return agyReasonEditOutsideWS
		}
		return agyReasonWriteOutsideWS
	case "read_file":
		var parsed struct {
			Path string `json:"Path"`
		}
		if json.Unmarshal(args, &parsed) != nil || parsed.Path == "" {
			return ""
		}
		if isPathWithinAgyReadSafeRoots(parsed.Path, in) {
			return ""
		}
		return agyReasonReadOutsideWS
	case "ask_question":
		return agyReasonAskQuestion
	case "call_mcp_tool":
		var parsed struct {
			ServerName string `json:"ServerName"`
			ToolName   string `json:"ToolName"`
		}
		if json.Unmarshal(args, &parsed) == nil && parsed.ServerName == "c3_c3" && mcptools.IsAgyTool(parsed.ToolName) {
			return agyReasonC3MCPTool
		}
	default:
		if suffix, ok := strings.CutPrefix(toolName, "mcp_c3_c3_"); ok && mcptools.IsAgyTool(suffix) {
			return agyReasonC3MCPTool
		}
	}
	return ""
}

// isPathWithinAgyReadSafeRoots extends the workspace/artifact check for
// read_file to include Antigravity's own read-only plugin/builtin/MCP schema
// directories (never settings.json or arbitrary home paths) so routine skill
// and schema reads do not contact the broker or post Telegram cards.
func isPathWithinAgyReadSafeRoots(targetPath string, in agyHookInput) bool {
	if isPathWithinAgySafeRoots(targetPath, in.CWD, in.WorkspacePaths, in.ArtifactDirectoryPath) {
		return true
	}
	var extraRoots []string
	if art := strings.TrimSpace(in.ArtifactDirectoryPath); art != "" {
		// ArtifactDirectoryPath is typically <appDataDir>/brain/<convID>.
		brainDir := filepath.Dir(filepath.Clean(art))
		if filepath.Base(brainDir) == "brain" {
			appDataDir := filepath.Dir(brainDir)
			extraRoots = append(extraRoots,
				filepath.Join(appDataDir, "builtin"),
				filepath.Join(appDataDir, "mcp"),
			)
		}
	}
	if pluginRoot := strings.TrimSpace(os.Getenv("PLUGIN_ROOT")); pluginRoot != "" && filepath.IsAbs(pluginRoot) {
		extraRoots = append(extraRoots, pluginRoot)
	}
	if len(extraRoots) == 0 {
		return false
	}
	return isPathWithinAgySafeRoots(targetPath, in.CWD, extraRoots, "")
}

func isPathWithinAgySafeRoots(targetPath, cwd string, workspacePaths []string, artifactDir string) bool {
	p := targetPath
	if p == "" {
		return true
	}
	// Never trim Path before resolution: a trailing-space symlink or padded
	// relative path is opened verbatim by the host, so fail closed (escalate).
	if strings.TrimSpace(p) != p {
		return false
	}
	if !filepath.IsAbs(p) {
		p = joinRawAgyPath(cwd, p)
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

func joinRawAgyPath(base, rel string) string {
	if base == "" {
		return rel
	}
	if strings.HasSuffix(base, string(filepath.Separator)) || (filepath.Separator != '/' && strings.HasSuffix(base, "/")) {
		return base + rel
	}
	return base + string(filepath.Separator) + rel
}

func hasAgyDotDotSegment(p string) bool {
	for _, part := range strings.FieldsFunc(p, func(r rune) bool {
		return r == filepath.Separator || r == '/'
	}) {
		if part == ".." {
			return true
		}
	}
	return false
}

// resolvePathWithMissingTail resolves symlinks on the uncleaned path first
// (matching OS kernel left-to-right resolution so `<symlink>/..` cannot bypass
// workspace checks via lexical cleaning). For non-existent paths it fails
// closed on any ".." segment, dangling symlink, or non-ENOENT Lstat error.
func resolvePathWithMissingTail(p string) (string, bool) {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return filepath.Clean(resolved), true
	}
	if hasAgyDotDotSegment(p) {
		return "", false
	}
	cleaned := filepath.Clean(p)
	var tail []string
	cur := cleaned
	for {
		if _, err := os.Lstat(cur); err == nil || !os.IsNotExist(err) {
			return "", false
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", false
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return filepath.Clean(resolved), true
		}
	}
}

func runAgyApproval(w *agyDecisionWriter, socketPath string, callCtx ipc.AutoCallContext, toolUseID string, args json.RawMessage, reason string, deadline time.Time, env hookEnv) {
	if !json.Valid(args) {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	inputHash, err := ipc.ToolInputHash(args)
	if err != nil {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	conn, err := dialHookCLI(socketPath, AgyCLI, deadline, env)
	if err != nil {
		_ = w.write(AgyPassThroughOutput)
		return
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
		_ = w.write(AgyPassThroughOutput)
		return
	}
	approvedID := ""
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			_ = w.write(AgyPassThroughOutput)
			return
		}
		var decision ipc.AutoDecisionMsg
		if ipc.DecodeStrict(frame, &decision) != nil || decision.Op != ipc.OpAutoDecision {
			_ = w.write(AgyPassThroughOutput)
			return
		}
		switch decision.State {
		case ipc.AutoDecisionApproved:
			if approvedID != "" || decision.RequestID == "" {
				_ = w.write(AgyPassThroughOutput)
				return
			}
			approvedID = decision.RequestID
			conn.writeBestEffort(ipc.AutoAckMsg{Op: ipc.OpAutoAck, RequestID: approvedID})
		case ipc.AutoDecisionArmed:
			if approvedID != "" && decision.RequestID != approvedID {
				_ = w.write(AgyPassThroughOutput)
				return
			}
			// Consume the armed single-use grant immediately so the broker
			// marks the card Allowed once and no second call can reuse it.
			// consumeAgyGrant writes agyAutoApproveOutput to stdout BEFORE
			// sending OpGrantDelivered so a failed stdout write never confirms
			// delivery.
			if !consumeAgyGrant(w, socketPath, callCtx, toolUseID, inputHash, deadline, env) {
				_ = w.write(AgyPassThroughOutput)
			}
			return
		case ipc.AutoDecisionNone:
			switch decision.Outcome {
			case ipc.AutoOutcomeAutoApproved:
				_ = w.write(agyPolicyAllowOutput)
			case ipc.AutoOutcomeRedirectToC3:
				_ = w.write(agyAskRedirectOutput)
			case ipc.AutoOutcomeDenied:
				_ = w.write(agyDenyOutput)
			case ipc.AutoOutcomeTimedOut:
				_ = w.write(agyTimeoutDenyOutput)
			case ipc.AutoOutcomeCancelled:
				_ = w.write(agyCancelDenyOutput)
			default:
				_ = w.write(AgyPassThroughOutput)
			}
			return
		default:
			_ = w.write(AgyPassThroughOutput)
			return
		}
	}
}

func consumeAgyGrant(w *agyDecisionWriter, socketPath string, callCtx ipc.AutoCallContext, toolUseID, inputHash string, parentDeadline time.Time, env hookEnv) bool {
	consumeDeadline := env.now().Add(agyConsumeGrantBudget)
	maxDeadline := parentDeadline.Add(agyConsumeGrantMargin)
	if maxDeadline.Before(consumeDeadline) {
		consumeDeadline = maxDeadline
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
	if !env.now().Before(consumeDeadline) {
		return false
	}
	if err := w.write(agyAutoApproveOutput); err != nil {
		// stdout failed: never tell the broker the allow reached the host, and
		// do not attempt a second decision write on the broken stream.
		return true
	}
	if toolUseID != "" {
		conn.writeBestEffort(ipc.GrantDeliveredMsg{Op: ipc.OpGrantDelivered, ToolUseID: toolUseID})
	}
	return true
}
