package t3

// SessionAgent is an agent whose terminal sessions can go on in T3.
type SessionAgent struct {
	Driver       string // T3's name for it
	Resume       string // the command with which a terminal goes on with a session
	HomeVariable string // names its home, if it has such a variable
	HomeFolder   string // its usual home, below the user's
	// GetsCopy: T3's agent has a home of its own, so it goes on with a copy, and the terminal's session stays as it is.
	// Without it both use one record, and only one of them may at a time.
	GetsCopy bool
}

// SessionAgents has them by the names that C3 knows them by.
var SessionAgents = map[string]SessionAgent{
	"claude": {Driver: "claudeAgent", Resume: "claude --resume", HomeVariable: "CLAUDE_CONFIG_DIR", HomeFolder: ".claude"},
	"codex":  {Driver: "codex", Resume: "codex resume", HomeVariable: "CODEX_HOME", HomeFolder: ".codex"},
	"agy":    {Driver: "antigravity", Resume: "agy --conversation", HomeFolder: ".gemini/antigravity-cli", GetsCopy: true},
}

// SharesRecord says whether T3's agent and a terminal can be in one session of this agent.
func SharesRecord(agent string) bool {
	kind, isKnown := SessionAgents[agent]
	return isKnown && !kind.GetsCopy
}
