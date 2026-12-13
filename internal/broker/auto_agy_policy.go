package broker

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

const (
	agyReasonBypassSandbox  = "[Antigravity] BypassSandbox command"
	agyReasonWriteOutsideWS = "[Antigravity] Write outside workspace"
	agyReasonEditOutsideWS  = "[Antigravity] Edit outside workspace"
	agyReasonReadOutsideWS  = "[Antigravity] Read outside workspace"
	agyReasonC3MCPTool      = "[Antigravity] C3 MCP tool"
	agyReasonAskQuestion    = "[Antigravity] CLI ask_question while attached"
)

// Closed set of C3's own MCP tool names exposed by c3-agy-adapter under server
// key "c3_c3". Only these exact tools may be auto-approved by evaluateAgyPolicy.
var agyC3MCPToolNames = []string{
	"attach",
	"reply",
	"ask",
	"fetch_queue",
	"topics",
	"react",
	"edit_message",
	"poll",
	"stop_poll",
	"download_attachment",
	"retranscribe",
	"detach",
	"output",
}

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

func isAgyC3MCPTool(toolName string, toolInput json.RawMessage) bool {
	if suffix, ok := strings.CutPrefix(toolName, "mcp_c3_c3_"); ok {
		return slices.Contains(agyC3MCPToolNames, suffix)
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
	return parsed.ServerName == "c3_c3" && slices.Contains(agyC3MCPToolNames, parsed.ToolName)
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
	cmdTokens, ok := splitSimpleShellCommand(parsed.CommandLine)
	if !ok || len(cmdTokens) == 0 || strings.ContainsRune(cmdTokens[0], '=') {
		return "", false
	}
	for _, rule := range allowCommands {
		patTokens, ok := splitSimpleShellCommand(rule)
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

// splitSimpleShellCommand tokenizes a single shell command without pipes,
// chaining, redirections, command/variable expansion, comments, or newlines.
// Any shell metacharacter or unclosed quote fails closed (ok=false) so the
// call falls back to an interactive Telegram approval card.
func splitSimpleShellCommand(cmd string) ([]string, bool) {
	if strings.TrimSpace(cmd) == "" {
		return nil, false
	}
	var tokens []string
	var cur strings.Builder
	inToken := false
	const (
		quoteNone   = 0
		quoteSingle = 1
		quoteDouble = 2
	)
	quote := quoteNone

	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		if c == 0 || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			return nil, false
		}
		switch quote {
		case quoteSingle:
			if c == '\'' {
				quote = quoteNone
			} else {
				cur.WriteByte(c)
			}
		case quoteDouble:
			switch c {
			case '"':
				quote = quoteNone
			case '$', '`', '\\', '!':
				return nil, false
			default:
				cur.WriteByte(c)
			}
		default:
			switch c {
			case ' ', '\t':
				if inToken {
					tokens = append(tokens, cur.String())
					cur.Reset()
					inToken = false
				}
			case '\'':
				quote = quoteSingle
				inToken = true
			case '"':
				quote = quoteDouble
				inToken = true
			case ';', '|', '&', '<', '>', '(', ')', '`', '$', '\\', '{', '}', '#', '!':
				return nil, false
			default:
				cur.WriteByte(c)
				inToken = true
			}
		}
	}
	if quote != quoteNone {
		return nil, false
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	if len(tokens) == 0 {
		return nil, false
	}
	return tokens, true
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
