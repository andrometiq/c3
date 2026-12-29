package broker

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/mcptools"
)

const (
	agyReasonBypassSandbox  = "[Antigravity] BypassSandbox command"
	agyReasonWriteOutsideWS = "[Antigravity] Write outside workspace"
	agyReasonEditOutsideWS  = "[Antigravity] Edit outside workspace"
	agyReasonReadOutsideWS  = "[Antigravity] Read outside workspace"
	agyReasonC3MCPTool      = "[Antigravity] C3 MCP tool"
	agyReasonAskQuestion    = "[Antigravity] CLI ask_question while attached"
)

func isAgyPolicyOnlyReason(reason string) bool {
	return reason == agyReasonC3MCPTool || reason == agyReasonAskQuestion
}

// evaluateAgyPolicy checks immediate Antigravity PreToolUse policy decisions
// (owner-configured allowlists, C3 MCP tool auto-approve, and redirecting local
// ask_question to C3's ask tool) for a live Antigravity session with
// auto_mode_approval.agy_relay enabled.
//
// hasTelegramRoute indicates whether the session currently holds a unique
// confirmed Telegram route: C3's own MCP tools auto-approve for any single live
// Agy session (including initial attach/topics before a route is claimed), while
// command/read allowlists and ask_question redirects require a confirmed
// Telegram route.
//
// Returns ("", "") when no policy decision applies so the caller falls through
// to the normal Telegram approval card flow (or plain none for policy-only
// reasons).
func evaluateAgyPolicy(settings mappings.AutoModeApprovalConfig, req ipc.AutoDeniedReq, hasTelegramRoute bool) (outcome, rule string) {
	if req.CLI != "agy" || !settings.EnabledForCLI("agy") {
		return "", ""
	}
	if req.Reason == agyReasonC3MCPTool && isAgyC3MCPTool(req.ToolName, req.ToolInput) {
		return ipc.AutoOutcomeAutoApproved, "c3_mcp"
	}
	if !hasTelegramRoute {
		return "", ""
	}
	switch req.Reason {
	case agyReasonAskQuestion:
		if req.ToolName == "ask_question" && req.AgentID == "" {
			return ipc.AutoOutcomeRedirectToC3, "ask_question->c3_ask"
		}
	case agyReasonBypassSandbox:
		if req.ToolName == "run_command" {
			if matched, ok := matchAgyAllowCommand(req.ToolInput, settings.AgyAllowCommands); ok {
				return ipc.AutoOutcomeAutoApproved, "cmd:" + matched
			}
		}
	case agyReasonReadOutsideWS:
		if req.ToolName == "read_file" {
			if matched, ok := matchAgyAllowReadRoot(req.ToolInput, req.CWD, settings.AgyAllowReadRoots); ok {
				return ipc.AutoOutcomeAutoApproved, "read_root:" + matched
			}
		}
	}
	return "", ""
}

// isAgyC3MCPTool matches only the closed set of C3's own MCP tools under server
// key "c3_c3".
func isAgyC3MCPTool(toolName string, toolInput json.RawMessage) bool {
	if suffix, ok := strings.CutPrefix(toolName, "mcp_c3_c3_"); ok {
		return mcptools.IsAgyTool(suffix)
	}
	if toolName != "call_mcp_tool" {
		return false
	}
	var raw map[string]json.RawMessage
	if ipc.DecodeStrict(toolInput, &raw) != nil {
		return false
	}
	for k := range raw {
		switch k {
		case "ServerName", "ToolName", "Arguments":
		default:
			return false
		}
	}
	var parsed struct {
		ServerName string `json:"ServerName"`
		ToolName   string `json:"ToolName"`
	}
	if ipc.DecodeStrict(toolInput, &parsed) != nil {
		return false
	}
	return parsed.ServerName == "c3_c3" && mcptools.IsAgyTool(parsed.ToolName)
}

// handleT3Policy updates whether a live T3 thread stub currently permits
// Antigravity T3 auto-policy (agy_allow_commands and agy_allow_read_roots).
// Only honored on T3 thread connections (stub.Thread != ""); malformed frames
// fail closed to false. When Seq > 0, sends OpT3PolicyAck once stored so the
// adapter can wait for fail-closed confirmation before dispatching non-owner
// turns to T3.
func (b *Broker) handleT3Policy(conn *ipc.Conn, stub *Stub, raw []byte) {
	if stub == nil || stub.Thread == "" {
		return
	}
	var msg ipc.T3PolicyMsg
	if ipc.DecodeStrict(raw, &msg) != nil || msg.Op != ipc.OpT3Policy {
		stub.t3AgyPolicy.Store(false)
		return
	}
	stub.t3AgyPolicy.Store(msg.AllowAgyPolicy)
	if msg.Seq > 0 && conn != nil {
		ctx, cancel := context.WithTimeout(b.ctx, 2*time.Second)
		defer cancel()
		_ = conn.WriteJSONContext(ctx, ipc.T3PolicyAckMsg{
			Op:             ipc.OpT3PolicyAck,
			Seq:            msg.Seq,
			AllowAgyPolicy: msg.AllowAgyPolicy,
		})
	}
}

// evaluateAgyT3Policy checks immediate PreToolUse policy decisions for
// Antigravity running inside T3 Code (req.CLI == "agy" && req.T3Thread != "").
//
// Unlike standalone Antigravity CLI, T3 Antigravity NEVER opens standalone
// Telegram approval cards (T3's own approval flow handles anything not
// policy-allowed), so it does not require auto_mode_approval.agy_relay:
//   - Non-media C3 T3 own tools (closed mcptools.AgyT3Tools set, excluding
//     attach/detach/output and any asked_to_send key) auto-approve for any live
//     attached T3 thread with a confirmed route.
//   - Media-carrying c3_t3.reply calls NEVER auto-approve here (per D058,
//     project-folder files on owner turns use trailing [📎 ...] links without a
//     tool call, while non-project files still prompt).
//   - Owner-configured agy_allow_commands and agy_allow_read_roots auto-approve
//     only when settings.Enabled && allowPolicy (active owner-started Auto turn,
//     no guest chats on the thread, no pending non-owner work, still fail-closed
//     on shell metacharacters and symlinks).
func evaluateAgyT3Policy(settings mappings.AutoModeApprovalConfig, req ipc.AutoDeniedReq, hasConfirmedRoute, allowPolicy bool) (outcome, rule string) {
	if req.CLI != "agy" || req.T3Thread == "" || !hasConfirmedRoute {
		return "", ""
	}
	switch req.Reason {
	case agyReasonC3MCPTool:
		tool, hasMedia, ok := parseAgyT3C3MCPTool(req.ToolName, req.ToolInput)
		if !ok || hasMedia {
			return "", ""
		}
		return ipc.AutoOutcomeAutoApproved, "t3_c3_mcp:" + tool
	case agyReasonBypassSandbox:
		if !settings.Enabled || !allowPolicy || req.ToolName != "run_command" {
			return "", ""
		}
		if matched, ok := matchAgyAllowCommand(req.ToolInput, settings.AgyAllowCommands); ok {
			return ipc.AutoOutcomeAutoApproved, "t3_cmd:" + matched
		}
	case agyReasonReadOutsideWS:
		if !settings.Enabled || !allowPolicy || req.ToolName != "read_file" {
			return "", ""
		}
		if matched, ok := matchAgyAllowReadRoot(req.ToolInput, req.CWD, settings.AgyAllowReadRoots); ok {
			return ipc.AutoOutcomeAutoApproved, "t3_read_root:" + matched
		}
	}
	return "", ""
}

// parseAgyT3C3MCPTool validates that (toolName, toolInput) is an exact member
// of the closed T3 C3 MCP tool set (mcptools.AgyT3Tools) under server "c3_t3",
// carries a JSON object argument map with no case-insensitive "asked_to_send"
// key (D058), and reports whether a reply call carries non-empty media.
func parseAgyT3C3MCPTool(toolName string, toolInput json.RawMessage) (tool string, hasMedia, ok bool) {
	var argsRaw json.RawMessage
	if suffix, isEager := strings.CutPrefix(toolName, "mcp_c3_t3_"); isEager {
		if !mcptools.IsAgyT3Tool(suffix) {
			return "", false, false
		}
		tool, argsRaw = suffix, toolInput
	} else {
		if toolName != "call_mcp_tool" {
			return "", false, false
		}
		var raw map[string]json.RawMessage
		if ipc.DecodeStrict(toolInput, &raw) != nil || raw == nil {
			return "", false, false
		}
		for k := range raw {
			switch k {
			case "ServerName", "ToolName", "Arguments":
			default:
				return "", false, false
			}
		}
		var parsed struct {
			ServerName string          `json:"ServerName"`
			ToolName   string          `json:"ToolName"`
			Arguments  json.RawMessage `json:"Arguments"`
		}
		if ipc.DecodeStrict(toolInput, &parsed) != nil || parsed.ServerName != "c3_t3" || !mcptools.IsAgyT3Tool(parsed.ToolName) {
			return "", false, false
		}
		tool = parsed.ToolName
		if _, hasArgs := raw["Arguments"]; hasArgs {
			argsRaw = parsed.Arguments
		} else {
			argsRaw = json.RawMessage(`{}`)
		}
	}
	var argsMap map[string]json.RawMessage
	if ipc.DecodeStrict(argsRaw, &argsMap) != nil || argsMap == nil {
		return "", false, false
	}
	for k, v := range argsMap {
		if strings.EqualFold(k, "asked_to_send") {
			return "", false, false
		}
		if tool == "reply" && strings.EqualFold(k, "media") {
			trimmed := bytes.TrimSpace(v)
			if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte("[]")) {
				hasMedia = true
			}
		}
	}
	return tool, hasMedia, true
}

func matchAgyAllowCommand(toolInput json.RawMessage, allowCommands []string) (string, bool) {
	if len(allowCommands) == 0 {
		return "", false
	}
	var raw map[string]json.RawMessage
	if ipc.DecodeStrict(toolInput, &raw) != nil {
		return "", false
	}
	// Fail closed on any unexpected parameter (e.g. a future Env or Cwd field)
	// that could change what the command runs; fall back to a Telegram card.
	for k := range raw {
		switch k {
		case "CommandLine", "BypassSandbox", "WaitMsBeforeAsync", "NotificationTimeoutSeconds", "IsDaemon", "toolSummary":
		default:
			return "", false
		}
	}
	var parsed struct {
		CommandLine   string `json:"CommandLine"`
		BypassSandbox bool   `json:"BypassSandbox"`
		IsDaemon      bool   `json:"IsDaemon"`
	}
	if ipc.DecodeStrict(toolInput, &parsed) != nil || !parsed.BypassSandbox || parsed.IsDaemon {
		return "", false
	}
	cmdTokens, ok := mappings.SplitSimpleShellCommand(parsed.CommandLine)
	if !ok || len(cmdTokens) == 0 || strings.ContainsRune(cmdTokens[0], '=') {
		return "", false
	}
	for _, rule := range allowCommands {
		patTokens, ok := mappings.SplitSimpleShellCommand(rule)
		if !ok || len(patTokens) == 0 || strings.ContainsRune(patTokens[0], '=') {
			continue
		}
		if len(cmdTokens) < len(patTokens) {
			continue
		}
		matched := true
		for i := range patTokens {
			if cmdTokens[i] != patTokens[i] {
				matched = false
				break
			}
		}
		if matched {
			return rule, true
		}
	}
	return "", false
}

func matchAgyAllowReadRoot(toolInput json.RawMessage, cwd string, allowRoots []string) (string, bool) {
	if len(allowRoots) == 0 {
		return "", false
	}
	var raw map[string]json.RawMessage
	if ipc.DecodeStrict(toolInput, &raw) != nil {
		return "", false
	}
	for k := range raw {
		switch k {
		case "Path", "StartLine", "EndLine", "ByteOffset":
		default:
			return "", false
		}
	}
	var parsed struct {
		Path string `json:"Path"`
	}
	if ipc.DecodeStrict(toolInput, &parsed) != nil {
		return "", false
	}
	// Compare the exact untrimmed Path the host will open: a padded spelling
	// (e.g. a trailing-space symlink) must never be trimmed before resolution.
	target := parsed.Path
	if target == "" || strings.TrimSpace(target) != target {
		return "", false
	}
	if !filepath.IsAbs(target) {
		if strings.TrimSpace(cwd) == "" {
			return "", false
		}
		target = joinRawPath(cwd, target)
	}
	resolvedTarget, ok := resolvePathForPolicy(target)
	if !ok {
		return "", false
	}
	home, _ := os.UserHomeDir()

	for _, rawRoot := range allowRoots {
		root := strings.TrimSpace(rawRoot)
		if root == "" {
			continue
		}
		if root == "~" || strings.HasPrefix(root, "~/") {
			if home == "" {
				continue
			}
			if root == "~" {
				root = home
			} else {
				root = joinRawPath(home, root[2:])
			}
		}
		if !filepath.IsAbs(root) {
			continue
		}
		resolvedRoot, ok := resolvePathForPolicy(root)
		if !ok {
			continue
		}
		// Refuse filesystem root "/" (or Windows drive root) so a typo cannot
		// auto-approve reads of the entire filesystem.
		if filepath.Dir(resolvedRoot) == resolvedRoot {
			continue
		}
		rel, err := filepath.Rel(resolvedRoot, resolvedTarget)
		if err != nil {
			continue
		}
		if rel == "." || (rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))) {
			return rawRoot, true
		}
	}
	return "", false
}

// joinRawPath joins base and rel without lexical filepath.Clean so a leading
// symlink followed by ".." is expanded left-to-right by EvalSymlinks rather
// than collapsed lexically before symlink resolution.
func joinRawPath(base, rel string) string {
	if base == "" {
		return rel
	}
	if strings.HasSuffix(base, string(filepath.Separator)) || (filepath.Separator != '/' && strings.HasSuffix(base, "/")) {
		return base + rel
	}
	return base + string(filepath.Separator) + rel
}

func hasDotDotSegment(p string) bool {
	for _, part := range strings.FieldsFunc(p, func(r rune) bool {
		return r == filepath.Separator || r == '/'
	}) {
		if part == ".." {
			return true
		}
	}
	return false
}

// resolvePathForPolicy resolves symlinks on the uncleaned path first (matching
// OS kernel left-to-right resolution so `<symlink>/..` cannot bypass root
// checks via lexical cleaning). For non-existent paths it fails closed on any
// ".." segment, dangling symlink, or non-ENOENT Lstat error (EACCES/ELOOP).
func resolvePathForPolicy(p string) (string, bool) {
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return filepath.Clean(resolved), true
	}
	if hasDotDotSegment(p) {
		return "", false
	}
	cleaned := filepath.Clean(p)
	var tail []string
	cur := cleaned
	for {
		if _, err := os.Lstat(cur); err == nil || !os.IsNotExist(err) {
			// Either cur exists (e.g. a dangling symlink whose EvalSymlinks
			// failed) or Lstat failed with EACCES/ELOOP/ENOTDIR — fail closed.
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
