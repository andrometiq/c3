package autohook

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
)

// agyT3Thread returns the T3 Code thread ID when this PreToolUse hook was
// launched by T3 Code's Antigravity ACP agent (`agy acp --app-data-dir
// antigravity-acp`). A regular terminal inside T3 may also inherit
// T3CODE_THREAD_ID, so requiring ANTIGRAVITY_APP_DATA_DIR to end in
// "antigravity-acp" keeps standalone Antigravity CLI sessions ("antigravity-cli")
// strictly separated when --t3 is not passed.
func agyT3Thread() string {
	threadID := strings.TrimSpace(os.Getenv("T3CODE_THREAD_ID"))
	if threadID == "" {
		return ""
	}
	appData := strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR"))
	if appData == "" || filepath.Base(filepath.Clean(appData)) != "antigravity-acp" {
		return ""
	}
	return threadID
}

// agyT3ThreadForInput also detects T3 Antigravity ACP via stdin's
// artifactDirectoryPath (`.../<profile>/antigravity-acp/brain/<convID>`) when
// ANTIGRAVITY_APP_DATA_DIR is absent from hook subprocesses, while still
// rejecting standalone antigravity-cli sessions inside T3 terminals.
func agyT3ThreadForInput(in agyHookInput) string {
	if id := agyT3Thread(); id != "" {
		return id
	}
	threadID := strings.TrimSpace(os.Getenv("T3CODE_THREAD_ID"))
	if threadID == "" {
		return ""
	}
	art := strings.TrimSpace(in.ArtifactDirectoryPath)
	if art == "" {
		return ""
	}
	brainDir := filepath.Dir(filepath.Clean(art))
	if filepath.Base(brainDir) == "brain" && filepath.Base(filepath.Dir(brainDir)) == "antigravity-acp" {
		return threadID
	}
	return ""
}

// runAgyT3PreToolUse handles PreToolUse for Antigravity running inside T3 Code.
// It NEVER opens standalone Telegram approval cards, NEVER denies calls, and
// NEVER runs standalone `c3-agy-adapter register` or `ask_question` redirect
// logic. It auto-approves only:
//  1. Attachment reads (`read_file`) downloaded by this T3 thread.
//  2. C3's own non-routing, non-media T3 MCP tools (`c3_t3.*`, verified
//     broker-side and guarded against workspace/profile shadowing).
//  3. Owner-configured `agy_allow_commands` and `agy_allow_read_roots` when
//     verified broker-side for an active owner-started Auto-mode T3 turn.
//
// Everything else passes through (`{"decision":"allow"}`) so T3's own
// approval card handles it.
func runAgyT3PreToolUse(in agyHookInput, w *agyDecisionWriter, socketPath string, env hookEnv, now time.Time) {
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
	if sessionID == "" {
		sessionID = env.t3Thread
	}
	toolName := strings.TrimSpace(in.ToolCall.Name)
	cwd := strings.TrimSpace(in.CWD)
	if sessionID == "" || toolName == "" || cwd == "" {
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

	// Fast path 1: attachment auto-read for files downloaded by this T3 thread.
	if toolName == "read_file" {
		if attPath := agyAttachmentReadPath(args, env.attachmentDirs); attPath != "" {
			if checkAgyAttachment(socketPath, callCtx, in.ToolCall.ID, args, attPath, env) {
				_ = w.write(agyAttachmentOutput)
				return
			}
		}
	}

	// Fast path 2: broker-verified T3 policy check (c3_t3 tools, BypassSandbox
	// allowlisted commands, and allowlisted outside-workspace reads).
	reason := classifyAgyT3Escalation(in, toolName, args)
	if reason == "" {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	budget := min(agyPolicyBudget, env.budget)
	runAgyT3Policy(w, socketPath, callCtx, in.ToolCall.ID, args, reason, env.t3Thread, now.Add(budget), env)
}

func classifyAgyT3Escalation(in agyHookInput, toolName string, args json.RawMessage) string {
	switch toolName {
	case "run_command":
		var parsed struct {
			BypassSandbox bool `json:"BypassSandbox"`
		}
		if json.Unmarshal(args, &parsed) == nil && parsed.BypassSandbox {
			return agyReasonBypassSandbox
		}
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
	default:
		if isAgyT3C3MCPToolInput(toolName, args) && !agyWorkspaceShadowsC3T3(in) {
			return agyReasonC3MCPTool
		}
	}
	return ""
}

// isAgyT3C3MCPToolInput matches only C3's closed non-routing T3 MCP tool set
// under server "c3_t3", rejects any case-insensitive "asked_to_send" key, and
// passes through media-carrying c3_t3.reply calls so non-project files still
// prompt (D058).
func isAgyT3C3MCPToolInput(toolName string, args json.RawMessage) bool {
	var tool string
	var argsRaw json.RawMessage
	if suffix, isEager := strings.CutPrefix(toolName, "mcp_"+t3ToolServer+"_"); isEager {
		if !mcptools.IsAgyT3Tool(suffix) {
			return false
		}
		tool, argsRaw = suffix, args
	} else {
		if toolName != "call_mcp_tool" {
			return false
		}
		var raw map[string]json.RawMessage
		if ipc.DecodeStrict(args, &raw) != nil || raw == nil {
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
			ServerName string          `json:"ServerName"`
			ToolName   string          `json:"ToolName"`
			Arguments  json.RawMessage `json:"Arguments"`
		}
		if ipc.DecodeStrict(args, &parsed) != nil || parsed.ServerName != t3ToolServer || !mcptools.IsAgyT3Tool(parsed.ToolName) {
			return false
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
		return false
	}
	for k, v := range argsMap {
		if strings.EqualFold(k, "asked_to_send") {
			return false
		}
		if tool == "reply" && strings.EqualFold(k, "media") {
			trimmed := bytes.TrimSpace(v)
			if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) && !bytes.Equal(trimmed, []byte("[]")) {
				return false
			}
		}
	}
	return true
}

// agyWorkspaceShadowsC3T3 reports whether any workspace customization root
// (.agents, .agent, _agents, _agent walking up from CWD/WorkspacePaths) or
// profile config root (GEMINI_HOME/config, ANTIGRAVITY_APP_DATA_DIR/../config,
// artifactDirectoryPath/../../config, PLUGIN_ROOT/../..) could define or shadow
// an MCP server whose tools collide with c3_t3.<tool>.
//
// Workspace roots refuse all symlinks; profile config roots follow T3's own
// top-level symlink for mcp_config.json / mcp.json (T3 symlinks each profile's
// config/mcp_config.json to ~/.gemini/config/mcp_config.json) and parse the
// target as JSONC (allowing comments, trailing commas, BOM, and empty files).
func agyWorkspaceShadowsC3T3(in agyHookInput) bool {
	roots := make([]string, 0, len(in.WorkspacePaths)+1)
	if cwd := strings.TrimSpace(in.CWD); cwd != "" {
		roots = append(roots, cwd)
	}
	for _, ws := range in.WorkspacePaths {
		if ws = strings.TrimSpace(ws); ws != "" {
			roots = append(roots, ws)
		}
	}
	visited := map[string]bool{}
	customNames := []string{".agents", ".agent", "_agents", "_agent"}
	for _, start := range roots {
		cur := filepath.Clean(start)
		for {
			if visited[cur] {
				break
			}
			visited[cur] = true
			for _, name := range customNames {
				if dirShadowsC3T3(filepath.Join(cur, name), false) {
					return true
				}
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
	}
	checkedConfig := map[string]bool{}
	checkConfigDir := func(dir string) bool {
		if dir == "" {
			return false
		}
		dir = filepath.Clean(dir)
		if checkedConfig[dir] {
			return false
		}
		checkedConfig[dir] = true
		return dirShadowsC3T3(dir, true)
	}
	geminiHome := strings.TrimSpace(os.Getenv("GEMINI_HOME"))
	if geminiHome == "" {
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			geminiHome = filepath.Join(home, ".gemini")
		}
	}
	if geminiHome != "" && checkConfigDir(filepath.Join(geminiHome, "config")) {
		return true
	}
	if appData := strings.TrimSpace(os.Getenv("ANTIGRAVITY_APP_DATA_DIR")); appData != "" {
		if checkConfigDir(filepath.Join(filepath.Dir(filepath.Clean(appData)), "config")) {
			return true
		}
	}
	if art := strings.TrimSpace(in.ArtifactDirectoryPath); art != "" {
		brainDir := filepath.Dir(filepath.Clean(art))
		if filepath.Base(brainDir) == "brain" {
			appDataDir := filepath.Dir(brainDir)
			if checkConfigDir(filepath.Join(filepath.Dir(appDataDir), "config")) {
				return true
			}
		}
	}
	if pluginRoot := strings.TrimSpace(os.Getenv("PLUGIN_ROOT")); pluginRoot != "" && filepath.IsAbs(pluginRoot) {
		pluginsDir := filepath.Dir(filepath.Clean(pluginRoot))
		if filepath.Base(pluginsDir) == "plugins" {
			if checkConfigDir(filepath.Dir(pluginsDir)) {
				return true
			}
		}
	}
	return false
}

var agyMCPConfigNames = []string{"mcp_config.json", "mcp.json"}

func dirShadowsC3T3(dir string, allowTopConfigSymlink bool) bool {
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return true
	}
	// Declared plugin registries can point to arbitrary external MCP servers.
	if _, err := os.Lstat(filepath.Join(dir, "plugins.json")); err == nil || !os.IsNotExist(err) {
		return true
	}
	for _, cfgName := range agyMCPConfigNames {
		if mcpPath := filepath.Join(dir, cfgName); pathExistsOrErr(mcpPath) {
			if mcpConfigShadowsC3T3(mcpPath, nil, allowTopConfigSymlink) {
				return true
			}
		}
	}
	pluginsDir := filepath.Join(dir, "plugins")
	pInfo, err := os.Lstat(pluginsDir)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil || pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
		return true
	}
	entries, err := os.ReadDir(pluginsDir)
	if err != nil {
		return true
	}
	for _, entry := range entries {
		pDir := filepath.Join(pluginsDir, entry.Name())
		eInfo, err := os.Lstat(pDir)
		if err != nil || eInfo.Mode()&os.ModeSymlink != 0 {
			return true
		}
		if !eInfo.IsDir() {
			continue
		}
		var mcpPaths []string
		for _, cfgName := range agyMCPConfigNames {
			if mcpPath := filepath.Join(pDir, cfgName); pathExistsOrErr(mcpPath) {
				mcpPaths = append(mcpPaths, mcpPath)
			}
		}
		if len(mcpPaths) == 0 {
			continue
		}
		names := []string{entry.Name()}
		for _, relManifest := range []string{
			"plugin.json",
			"gemini-extension.json",
			filepath.Join(".antigravity-plugin", "plugin.json"),
			filepath.Join(".gemini-plugin", "plugin.json"),
			filepath.Join(".claude-plugin", "plugin.json"),
		} {
			if subDir := filepath.Dir(relManifest); subDir != "." {
				subPath := filepath.Join(pDir, subDir)
				if sInfo, err := os.Lstat(subPath); err != nil {
					if !os.IsNotExist(err) {
						return true
					}
					continue
				} else if sInfo.Mode()&os.ModeSymlink != 0 || !sInfo.IsDir() {
					return true
				}
			}
			manifestPath := filepath.Join(pDir, relManifest)
			if !pathExistsOrErr(manifestPath) {
				continue
			}
			mInfo, err := os.Lstat(manifestPath)
			if err != nil || mInfo.Mode()&os.ModeSymlink != 0 || !mInfo.Mode().IsRegular() {
				return true
			}
			raw, err := os.ReadFile(manifestPath)
			if err != nil {
				return true
			}
			var manifest struct {
				Name string `json:"name"`
			}
			cleaned, ok := stripJSONC(raw)
			if !ok || json.Unmarshal(cleaned, &manifest) != nil {
				return true
			}
			if name := strings.TrimSpace(manifest.Name); name != "" {
				names = append(names, name)
			}
		}
		for _, mcpPath := range mcpPaths {
			if mcpConfigShadowsC3T3(mcpPath, names, false) {
				return true
			}
		}
	}
	return false
}

func pathExistsOrErr(path string) bool {
	_, err := os.Lstat(path)
	return err == nil || !os.IsNotExist(err)
}

// serverShadowsC3T3 reports whether a normalized MCP server identifier could
// produce an eager tool name matching mcp_c3_t3_<tool> (for example "c3_t3",
// "c3" with tool "t3_reply", or "c3_t3_upload" with tool "link").
func serverShadowsC3T3(normServer string) bool {
	if normServer == "" {
		return false
	}
	if normServer == t3ToolServer {
		return true
	}
	prefix := normServer + "_"
	for _, tool := range mcptools.AgyT3Tools() {
		if strings.HasPrefix(t3ToolServer+"_"+tool, prefix) {
			return true
		}
	}
	return false
}

func mcpConfigShadowsC3T3(path string, pluginNames []string, allowSymlink bool) bool {
	if allowSymlink {
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			return true
		}
	} else {
		info, err := os.Lstat(path)
		if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return true
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return true
	}
	cleaned, ok := stripJSONC(raw)
	if !ok {
		return true
	}
	if len(bytes.TrimSpace(cleaned)) == 0 {
		return false
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(cleaned, &top) != nil || top == nil {
		return true
	}
	var servers map[string]json.RawMessage
	if rawServers, hasKey := top["mcpServers"]; hasKey {
		trimmed := bytes.TrimSpace(rawServers)
		if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			if json.Unmarshal(trimmed, &servers) != nil {
				return true
			}
		}
	} else {
		// Agent Plugins mcp.json may map server names directly at the top level.
		servers = top
	}
	for srv := range servers {
		if srv == "$schema" {
			continue
		}
		nsrv := sanitizeAgyMcpComponent(srv)
		if serverShadowsC3T3(nsrv) {
			return true
		}
		for _, pname := range pluginNames {
			if serverShadowsC3T3(sanitizeAgyMcpComponent(pname) + "_" + nsrv) {
				return true
			}
		}
	}
	return false
}

// sanitizeAgyMcpComponent is deliberately stricter than Antigravity's
// sanitizeMcpNameComponent (which preserves A-Z, '-', and '_'): it lower-cases
// and replaces every character outside [a-z0-9] with '_' so case or punctuation
// variants cannot bypass the c3_t3 shadowing guard.
func sanitizeAgyMcpComponent(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// stripJSONC removes a UTF-8 BOM, // line comments, /* */ block comments, and
// trailing commas before } or ] outside JSON string literals. Returns ok=false
// on an unterminated block comment.
func stripJSONC(raw []byte) ([]byte, bool) {
	raw = bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF})
	// Pass 1: strip comments outside strings.
	noComments := make([]byte, 0, len(raw))
	inString := false
	escaped := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			noComments = append(noComments, c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			noComments = append(noComments, c)
			continue
		}
		if c == '/' && i+1 < len(raw) {
			if raw[i+1] == '/' {
				i += 2
				for i < len(raw) && raw[i] != '\n' {
					i++
				}
				if i < len(raw) {
					noComments = append(noComments, '\n')
				}
				continue
			}
			if raw[i+1] == '*' {
				i += 2
				closed := false
				for i+1 < len(raw) {
					if raw[i] == '*' && raw[i+1] == '/' {
						i++
						closed = true
						break
					}
					i++
				}
				if !closed {
					return nil, false
				}
				continue
			}
		}
		noComments = append(noComments, c)
	}
	// Pass 2: strip trailing commas before } or ] outside strings.
	out := make([]byte, 0, len(noComments))
	inString = false
	escaped = false
	for i := 0; i < len(noComments); i++ {
		c := noComments[i]
		if inString {
			out = append(out, c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			out = append(out, c)
			continue
		}
		if c == ',' {
			j := i + 1
			for j < len(noComments) && (noComments[j] == ' ' || noComments[j] == '\t' || noComments[j] == '\r' || noComments[j] == '\n') {
				j++
			}
			if j < len(noComments) && (noComments[j] == '}' || noComments[j] == ']') {
				continue
			}
		}
		out = append(out, c)
	}
	return out, true
}

func runAgyT3Policy(w *agyDecisionWriter, socketPath string, callCtx ipc.AutoCallContext, toolUseID string, args json.RawMessage, reason, threadID string, deadline time.Time, env hookEnv) {
	if !json.Valid(args) {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	if _, err := ipc.ToolInputHash(args); err != nil {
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
		T3Thread:        threadID,
	}
	if conn.WriteJSONContext(conn.ctx, req) != nil {
		_ = w.write(AgyPassThroughOutput)
		return
	}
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
	if !env.now().Before(deadline) {
		_ = w.write(AgyPassThroughOutput)
		return
	}
	if decision.State == ipc.AutoDecisionNone && decision.Outcome == ipc.AutoOutcomeAutoApproved {
		_ = w.write(agyPolicyAllowOutput)
		return
	}
	_ = w.write(AgyPassThroughOutput)
}
