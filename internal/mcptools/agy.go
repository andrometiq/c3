package mcptools

import "slices"

// agyTools is the closed set of C3 MCP tool names served by c3-agy-adapter
// under Antigravity's server key "c3_c3". Antigravity's PreToolUse hook and
// the broker's policy auto-approve only these exact names, so a tool added to
// adaptercore.Session.Tools later must not become allowed by itself.
var agyTools = []string{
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
	"upload_link",
	"watch",
	"detach",
	"output",
}

// AgyTools returns a copy of the closed set of C3 MCP tool names for
// Antigravity.
func AgyTools() []string {
	return slices.Clone(agyTools)
}

// IsAgyTool reports whether name is an exact member of the closed set of C3
// MCP tool names for Antigravity.
func IsAgyTool(name string) bool {
	return slices.Contains(agyTools, name)
}
