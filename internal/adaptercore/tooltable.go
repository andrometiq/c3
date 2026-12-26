package adaptercore

import (
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/mcptools"
)

// A Tool is a tool as the agent sees it, and what answers its calls.
type Tool struct {
	mcp.Tool
	Handler mcp.ToolHandler
}

// Other words for a tool of the table, for the hosts that show them.
const (
	AttachRouteDescription      = "Attach this session to a route (Telegram topic, DM, web, or +board:<name>). Pass `expr` (empty=re-attach this session's own topic or show a picker, 'dm'=DM, '<int>'=topic id, 'create <name>' or '-y <name>'=create, '<other>'=name) or structured args (`target='dm'`, `name`, `topic_id`, `group`, `create=true`, `steal=true` after confirmed force_steal). Prefix with `+` (e.g. `+web`, `+c3`) or pass `add=true` to add a route and make it output instead of switching. Expr `+board:<name>` makes or re-holds a live board for this session only; the result gives its link and rules. A board doesn't become the output while you hold another route."
	StopPollPullOnlyDescription = "Force-close a poll you sent and read its final tally (counts per option and total voters). Pass the `message_id` returned when you sent the poll. This host is pull-only, so poll-close results are queued as text messages for `fetch_queue`. Use stop_poll to close an open poll early and read the tally now."
)

// Reword puts to in the place of from in the tool's description. It panics unless from is there once, so that a
// change of the table can't undo a host's own words.
func (t *Tool) Reword(from, to string) {
	if strings.Count(t.Description, from) != 1 {
		panic(fmt.Sprintf("the description of %s must have %q once", t.Name, from))
	}
	t.Description = strings.Replace(t.Description, from, to, 1)
}

// Tools is the table of C3's tools, by name. Every host attaches in its own way, so
// attach is the adapter's. It changes here what its host needs otherwise, and serves
// them with ServeTools. Hosts keep the list they were given: Claude Code and
// Antigravity reconnect when a byte of it changes (upgradeToolContract).
func (s *Session) Tools(attach mcp.ToolHandler) map[string]*Tool {
	tools := map[string]*Tool{}
	for _, tool := range []*Tool{
		{mcp.Tool{
			Name:        "attach",
			Description: "Attach this session to a Telegram topic. Empty = silently re-attach this session's own topic, or (first time) show a picker. Prefix a target with `+` (e.g. expr `+web`, `+c3`) to ADD it to your held routes and make it the output route, instead of switching (the default). Structured: `add=true`. `target='dm'` for DM. `name='X'` for a topic name. `topic_id=N` to claim a known thread. `create=true` to confirm creation. `steal=true` only after user-confirmed force_steal. Expr `+board:<name>` makes or re-holds a live board that only this session can hold; the result gives its link and the rules for answering on it. A board doesn't become the output while you hold another route.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"expr":            map[string]any{"type": "string"},
					"target":          map[string]any{"type": "string"},
					"name":            map[string]any{"type": "string"},
					"topic_id":        map[string]any{"type": "integer"},
					"group":           map[string]any{"type": "string"},
					"create":          map[string]any{"type": "boolean"},
					"steal":           map[string]any{"type": "boolean"},
					"add":             map[string]any{"type": "boolean"},
					"policy_rejected": map[string]any{"type": "boolean"},
				},
			},
		}, attach},
		{mcp.Tool{
			Name:        "detach",
			Description: "Bare releases all held routes. `target=<web|telegram|board:<name>|topic-name>` releases only that held route; if it was output, output falls back to the most recently added remaining route.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{
				"target": map[string]any{"type": "string"},
			}},
		}, s.DetachTool(nil)},
		{mcp.Tool{
			Name:        "output",
			Description: "Set which HELD route your `reply` tool sends to (your output route). Only a route you currently hold can become the output route.",
			InputSchema: mcptools.OutputToolSchema(),
		}, s.OutputTool()},
		{mcp.Tool{
			Name:        "topics",
			Description: "List known Telegram topics + claim state.",
			InputSchema: map[string]any{"type": "object", "properties": map[string]any{}},
		}, s.TopicsTool()},
		{mcp.Tool{
			Name:        "reply",
			Description: "Send a Telegram reply to the currently-attached topic. Reply text is MARKDOWN (**bold**): never write HTML tags such as <b>, users see them as raw text. Use what the channel's formatting list allows (CHANNEL CAPABILITIES, or the last attach result) whenever it makes the reply easier to read; keep one-line answers plain. Attach media via the `media` array: kind=\"file\" delivers the ORIGINAL bytes (PDFs, logs); kind=\"photo\" is a COMPRESSED in-chat preview; also video/audio/voice/animation. Each item is sent as its own message after the text.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"text":     mcptools.MarkdownTextProp(),
					"reply_to": map[string]any{"type": "integer"},
					"media":    mcptools.ReplyMediaSchema(s.Capabilities()),
					"buttons":  mcptools.ReplyButtonsSchema(),
					"channel":  mcptools.ChannelSelectorProp(),
				},
				"required": []string{"text"},
			},
		}, s.ForwardTool("reply")},
		{mcp.Tool{
			Name:        "react",
			Description: "Set a single-emoji reaction on a Telegram message. To react to a message you sent with a `channel` override, pass the SAME `channel` — message ids are per-route.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"message_id": map[string]any{"type": "integer"},
					"emoji":      map[string]any{"type": "string"},
					"channel":    mcptools.ChannelSelectorProp(),
				},
				"required": []string{"message_id", "emoji"},
			},
		}, s.ForwardTool("react")},
		{mcp.Tool{
			Name:        "edit_message",
			Description: "Edit a previously-sent Telegram message. The new text is MARKDOWN (**bold**): never write HTML tags such as <b>, users see them as raw text. To edit a message you sent with a `channel` override, pass the SAME `channel` — message ids are per-route.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"message_id": map[string]any{"type": "integer"},
					"text":       mcptools.MarkdownTextProp(),
					"channel":    mcptools.ChannelSelectorProp(),
				},
				"required": []string{"message_id", "text"},
			},
		}, s.ForwardTool("edit_message")},
		// `send_typing` is not a tool: the broker shows the typing sign by itself. An adapter
		// that knows when a turn runs, as c3-t3-adapter does, sends that call on its own.
		{mcp.Tool{
			Name:        "poll",
			Description: "Send a Telegram poll to the attached topic. Provide a `question` and 2+ `options`. `anonymous` (default true) and `multiple` (default false) tune the poll.",
			InputSchema: mcptools.PollToolSchema(),
		}, s.ForwardTool("poll")},
		{mcp.Tool{
			Name:        "stop_poll",
			Description: "Force-close a poll you sent and read its final aggregate tally (counts per option + total voters). Pass the `message_id` returned when you sent the poll. Aggregate results also arrive automatically as a message when a poll closes; stop_poll is the deterministic early read.",
			InputSchema: mcptools.StopPollToolSchema(),
		}, s.ForwardTool("stop_poll")},
		{mcp.Tool{
			Name:        "download_attachment",
			Description: "Download a Telegram, board, or upload file; returns path.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"file_id": map[string]any{"type": "string"},
				},
				"required": []string{"file_id"},
			},
		}, s.ForwardTool("download_attachment")},
		{mcp.Tool{
			Name:        "upload_link",
			Description: mcptools.UploadLinkDescription,
			InputSchema: mcptools.UploadLinkToolSchema(),
		}, s.ForwardTool("upload_link")},
		{mcp.Tool{
			Name:        "watch",
			Description: mcptools.WatchDescription,
			InputSchema: mcptools.WatchToolSchema(),
		}, s.ForwardTool("watch")},
		{mcp.Tool{
			Name:        "fetch_queue",
			Description: "Retrieve inbound Telegram messages held in the durable queue for the attached topic (messages that arrived while no session was attached, or that a live push didn't confirm). `limit` is how many oldest messages to pull (default 3; or pass the string \"all\" to drain everything). `ack` (default true) consumes them (advances the cursor); ack=false peeks without consuming. Drain all at once for bulk catch-up, or pull in small batches (default 3) to process carefully one group at a time. Returns full content (text/transcript, sender, attachments with file_id) plus how many remain.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"limit":   map[string]any{"description": "integer (default 3, max 50) or the string \"all\""},
					"ack":     map[string]any{"type": "boolean", "default": true},
					"channel": mcptools.ChannelSelectorProp(),
				},
			},
		}, s.FetchTool(s.FetchText)},
		{mcp.Tool{
			Name:        "retranscribe",
			Description: "Re-run speech-to-text on a voice message by file_id (downloading the audio if not cached) and return the fresh transcript. Use this after a '[voice transcription failed]' message once the STT provider is healthy again — the audio is saved, so the user never has to resend. Optional `message_id` refreshes the stored transcript when that message is still queued.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"file_id":    map[string]any{"type": "string"},
					"message_id": map[string]any{"type": "integer"},
				},
				"required": []string{"file_id"},
			},
		}, s.RetranscribeTool()},
	} {
		tools[tool.Name] = tool
	}
	return tools
}

// ServeTools adds tools to server.
func ServeTools(server *mcp.Server, tools map[string]*Tool) {
	for _, tool := range tools {
		server.AddTool(&tool.Tool, tool.Handler)
	}
}
