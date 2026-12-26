package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/mode"
)

// host is what the tools need from run.
type host interface {
	// T3Process returns the one of pids that is the T3 server run is connected to (t3.Server.ProcessAmong).
	T3Process(ctx context.Context, pids []int) (int, error)
	// Capabilities is what the chat's channel can show, nil while the broker hasn't said.
	Capabilities() *c3types.Capabilities
	// Thread returns the thread with this id, connected to a chat or not, and follows it from now on if run
	// didn't. It fails when T3 has no such thread or can't be asked.
	Thread(ctx context.Context, id string) (agentThread, error)
}

// agentThread is one T3 thread with its broker session.
type agentThread interface {
	Session() *adaptercore.Session
	Conn() *ipc.Conn // the session's connection, nil while it isn't usable
	BrokerProtocol() int
	Folder() string
	// Route names the chat that Turn and IsShared speak of (ipc.RouteID).
	Route() string
	// Turn says what the run going on now is: a chat turn, and an operator's, so started by what one wrote in the
	// chat or in T3, with no word of a guest's in it. Both are false when that isn't known.
	Turn() (isChat, isByOperator bool)
	// IsShared says whether what the agent says in this run may be meant for somebody else than its chat: a person
	// wrote to it in T3, or from another chat.
	IsShared() bool
	// IsRunning waits until a run is going on in the thread and T3 has shown something that its agent made in it,
	// or ctx ends. It is false while T3 can't be heard, and once C3 has sent a stop.
	IsRunning(ctx context.Context) bool
	// IsAgentGivenID says whether T3 starts this thread's agent with the thread's id in its environment, false
	// when that isn't known. It is a fact about T3, by the driver of the run's provider thread. T3 0.1.16 does for
	// claudeAgent, acpRegistry, antigravity, fx, kiro, pi and muse, and doesn't for codex, cursor and opencode. (A
	// thread's modelSelection has the instance's id, which the user chooses.)
	IsAgentGivenID() bool
	// HasToolCall waits until T3 shows a dynamic_tool item of the run going on now that is still running, whose
	// nativeItemRef is callID and whose tool is C3's of this name, or ctx ends.
	HasToolCall(ctx context.Context, callID, tool string) bool
	// Replying is called before a reply is sent. What it returns records that C3 accepted the reply, on disk
	// before it returns. A message that comes in between isn't answered by it.
	Replying() func() error
	// Attached does what connecting the thread takes (its mode, the first block's sheet) and returns what the
	// agent should tell the user about it. The session holds the topic already.
	Attached(ctx context.Context, attached ipc.AttachedMsg) string
	// Detached forgets what was meant for the topic.
	Detached()
}

const (
	askShownLimit = 30 * time.Second
	askTapLimit   = 10 * time.Minute
	attachLimit   = 2 * time.Minute
)

// chatRules opens the server's instructions and reply's description: agents may drop the first and cut the second.
const chatRules = `Answer a message that opens with a [C3 chat: …] mark with the reply tool: it came from the user's chat, where they can't see what you write here. Then end your turn with one short status line. Answer any other message here, without the tool: it was typed in T3. If the tool is refused or missing, write your whole answer here as your last message, and C3 passes it on.`

const (
	unprovenText    = "Nothing was done: C3 can't prove which T3 thread this call comes from (%v). Don't try again. Write your answer here as your last message: if this thread is connected to a chat, C3 passes it on."
	unreadText      = "Nothing was done: C3 can't see this thread in T3 right now (%v). Write your answer here as your last message."
	apartText       = "Nothing was done: this T3 thread isn't connected to a chat. Write your answer here. If the user wants it connected, they name the topic and you call attach."
	deskText        = "Nothing was sent: this message was typed in T3, so answer it here. Only if the user asked you to send this to the chat, call %s again with asked_to_send: true."
	cutOffText      = "C3 was interrupted during this call, so it may or may not have been done. Don't do it again; write here what you wanted to say."
	notOperatorText = "Nothing was done: only the user can connect this thread to a chat or disconnect it, by asking for it themselves in T3 or in the chat. A guest's message, a schedule or another agent can't."
	notWatchingText = "Nothing was done: only a turn that the user began, in T3 or in the chat, can make or stop a watch. A guest's message, a schedule, another watch or another agent can't. list and read work."
	moreTopicsText  = "\nThere are more topics than these. The user can name any of them."
	oneTopicText    = "Nothing was done: a T3 thread can be connected to one Telegram topic. The web chat, boards and a second topic (add, or a + in front) don't work in T3 yet."
)

// tools answers C3's tools for the agents in T3.
type tools struct {
	host host
	proc hostid.Proc

	mu   sync.Mutex
	used map[string]map[string]bool // the ids of the calls let through, by thread; each is good for one
}

func newTools(host host, proc hostid.Proc) *tools {
	return &tools{host: host, proc: proc, used: map[string]map[string]bool{}}
}

// chatTools put the agent's words into the chat. A turn that was typed in T3 needs the user's wish for that.
var chatTools = map[string]bool{"reply": true, "ask": true, "poll": true, "edit_message": true}

// readTools change nothing, so a call that was cut off can be made again.
var readTools = map[string]bool{"download_attachment": true, "upload_link": true, "retranscribe": true}

func schema(properties map[string]any, required ...string) map[string]any {
	return map[string]any{"type": "object", "properties": properties, "required": required}
}

func property(kind, description string) map[string]any {
	return map[string]any{"type": kind, "description": description}
}

// agentTools are the tools as the agent sees them. caps brings the channel's own format sheet; nil leaves it out,
// and the first message from the chat has it as well.
func agentTools(caps *c3types.Capabilities) []*mcp.Tool {
	messageID := property("integer", "The message's id, from the c3-chat context that came with it or from reply's answer.")
	reply := chatRules + "\n" + mode.FormatRule + " Keep it short: a few lines, one topic at a time."
	media := c3types.Capabilities{}
	if caps != nil {
		media = *caps
		reply += "\n\n" + guidance(*caps)
	}
	// Codex has another model review every call that may destroy something or reach the open world, which a tool
	// without hints may. adds marks those that only add to the thread's own chat, or fetch from it.
	no := false
	adds := &mcp.ToolAnnotations{DestructiveHint: &no, OpenWorldHint: &no}
	changes := &mcp.ToolAnnotations{OpenWorldHint: &no}
	// A chat may have guests, and a file sent there has left the house.
	replies := &mcp.ToolAnnotations{DestructiveHint: &no}
	tools := []*mcp.Tool{
		// alwaysLoad: Claude Code otherwise lists only the tool's name until the agent searches for it.
		{Name: "reply", Annotations: replies, Meta: mcp.Meta{"anthropic/alwaysLoad": true}, Description: reply, InputSchema: schema(map[string]any{
			"text":     mcptools.MarkdownTextProp(),
			"media":    mcptools.ReplyMediaSchema(media),
			"buttons":  mcptools.ReplyButtonsSchema(),
			"reply_to": messageID,
		}, "text")},
		{Name: "ask", Annotations: adds, InputSchema: mcptools.AskToolSchema(),
			Description: "Ask the user a question in the chat, with one button per option, and wait up to 10 minutes for the tap, which is the result. For a turn that began in the chat; in T3, ask here. An answer doesn't approve an action that your own checks block."},
		{Name: "react", Annotations: adds, Description: "React to a chat message with one emoji.",
			InputSchema: schema(map[string]any{"message_id": messageID, "emoji": property("string", "")}, "message_id", "emoji")},
		{Name: "edit_message", Annotations: changes, Description: "Replace the text of a chat message that you sent.",
			InputSchema: schema(map[string]any{"message_id": messageID, "text": mcptools.MarkdownTextProp()}, "message_id", "text")},
		{Name: "poll", Annotations: adds, Description: "Send a poll to the chat.", InputSchema: mcptools.PollToolSchema()},
		{Name: "stop_poll", Annotations: changes, Description: "Close a poll that you sent and read its result.", InputSchema: mcptools.StopPollToolSchema()},
		{Name: "download_attachment", Annotations: adds, Description: "Download a file that came with a chat message and get its local path.",
			InputSchema: schema(map[string]any{"file_id": property("string", "")}, "file_id")},
		{Name: "retranscribe", Annotations: adds, Description: "Have a voice note transcribed again and get its words, when its message says that the transcription failed.",
			InputSchema: schema(map[string]any{"file_id": property("string", "")}, "file_id")},
		{Name: "upload_link", Annotations: adds, Description: mcptools.UploadLinkDescription, InputSchema: schema(map[string]any{})},
		{Name: "watch", Annotations: changes, Description: mcptools.WatchDescription, InputSchema: mcptools.WatchToolSchema()},
		{Name: "attach", Annotations: changes, Description: "Connect this T3 thread to a Telegram topic, when the user asks for it: its messages then come here. Without arguments it takes the thread's own topic again, or lists topics to choose from.",
			InputSchema: schema(map[string]any{
				"expr":     property("string", "The topic as the user named it."),
				"name":     property("string", ""),
				"topic_id": property("integer", ""),
				"group":    property("string", ""),
				"target":   property("string", `"dm" for the user's private chat with the bot.`),
				"create":   property("boolean", "Make the topic, once the user agreed."),
				"steal":    property("boolean", "Take the topic from the session that holds it, once the user agreed."),
			})},
		{Name: "detach", Annotations: changes, Description: "Disconnect this T3 thread from its topic, when the user asks for it.", InputSchema: schema(map[string]any{})},
	}
	for _, tool := range tools {
		if chatTools[tool.Name] {
			tool.InputSchema.(map[string]any)["properties"].(map[string]any)["asked_to_send"] = property("boolean", "Only for a message typed in T3: true if the user asked you there to send this to the chat.")
		}
	}
	return tools
}

// call answers one call that came in on connection.
func (t *tools) call(ctx context.Context, connection net.Conn, accepted int64, request toolCall) *mcp.CallToolResult {
	args, err := adaptercore.DecodeArgs(request.Args)
	if err != nil {
		return adaptercore.ErrorResult("Nothing was done: the arguments aren't an object.")
	}
	identify := func() (caller, error) { return t.identify(ctx, connection, accepted) }
	caller, err := identify()
	if err != nil {
		log.Printf("tools: refused %s: %v", request.Tool, err)
		return adaptercore.ErrorResult(fmt.Sprintf(unprovenText, err))
	}
	thread, err := t.host.Thread(ctx, caller.thread)
	if err != nil {
		return adaptercore.ErrorResult(fmt.Sprintf(unreadText, err))
	}
	if err := t.prove(ctx, caller, thread, request.Tool, request.CallID, identify); err != nil {
		log.Printf("tools: refused %s: %v", request.Tool, err)
		return adaptercore.ErrorResult(fmt.Sprintf(unprovenText, err))
	}
	result := run(ctx, thread, request.Tool, args)
	if errors.Is(result.GetError(), adaptercore.ErrNoAnswer) && !readTools[request.Tool] {
		log.Printf("tools: the broker didn't answer %s", request.Tool)
		return adaptercore.ErrorResult(cutOffText)
	}
	return result
}

func run(ctx context.Context, thread agentThread, tool string, args map[string]any) *mcp.CallToolResult {
	session, route := thread.Session(), thread.Route() // before Turn: the thread can get another chat at any time
	isChatTurn, isByOperator := thread.Turn()
	if !isByOperator && (tool == "attach" || tool == "detach") {
		return adaptercore.ErrorResult(notOperatorText)
	}
	if do := args["do"]; !isByOperator && tool == "watch" && do != "list" && do != "read" {
		return adaptercore.ErrorResult(notWatchingText)
	}
	if tool == "attach" {
		return attach(ctx, thread, args)
	}
	if session.CurrentTopicName() == "" {
		return adaptercore.ErrorResult(apartText)
	}
	isAsked, _ := args["asked_to_send"].(bool)
	if chatTools[tool] && !isChatTurn && !isAsked {
		return adaptercore.ErrorResult(fmt.Sprintf(deskText, tool))
	}
	if args == nil {
		args = map[string]any{}
	}
	if chatTools[tool] && !isAsked && thread.IsShared() {
		args["not_for_guests"] = true // the broker knows whether the chat has guests by now
	}
	if !readTools[tool] {
		args["only_route"] = route // and whether it is still this one
	}
	delete(args, "asked_to_send")
	switch tool {
	case "reply":
		// An agent that stops waiting doesn't stop the message, and whether it went out decides if the final answer is passed on.
		accepted := thread.Replying()
		result := session.CallTool(context.WithoutCancel(ctx), thread.Conn(), tool, args)
		if !result.IsError {
			if err := accepted(); err != nil {
				log.Printf("tools: a reply went out but wasn't recorded: %v", err)
			}
		}
		return result
	case "ask":
		return session.Ask(ctx, thread.Conn(), args, askShownLimit, askTapLimit)
	case "react", "edit_message", "poll", "stop_poll", "download_attachment", "upload_link", "watch":
		return session.CallTool(ctx, thread.Conn(), tool, args)
	case "retranscribe":
		fileID, _ := args["file_id"].(string)
		return session.Retranscribe(ctx, thread.Conn(), fileID, 0)
	case "detach":
		// Only this chat: the owner may just have given the thread another. Once the broker has let go, Detached has to follow.
		result := session.Detach(context.WithoutCancel(ctx), thread.Conn(), thread.BrokerProtocol(), route, nil)
		if result.IsError {
			return result
		}
		thread.Detached()
		return adaptercore.TextResult("detached successfully")
	}
	return adaptercore.ErrorResult("C3 has no tool " + tool + " in T3.")
}

func attach(ctx context.Context, thread agentThread, args map[string]any) *mcp.CallToolResult {
	request := adaptercore.ParseAttachArgs(args, thread.Folder())
	for _, topic := range []string{request.Expr, request.Target, request.Name} {
		topic = strings.ToLower(strings.TrimSpace(topic))
		if request.Add || topic == "web" || strings.HasPrefix(topic, "+") || strings.HasPrefix(topic, channel.BoardSelectorPrefix) {
			return adaptercore.ErrorResult(oneTopicText)
		}
	}
	session := thread.Session()
	// The broker attaches the thread whether the agent waits or not, and Attached has to follow.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), attachLimit)
	defer cancel()
	attached, failed := session.Attach(ctx, thread.Conn(), request, nil)
	if failed != nil {
		return failed
	}
	note, more := "", ""
	if pick := attached.Proposal; pick != nil {
		if pick.HasMore {
			more = moreTopicsText
		}
		pick.HasMore, pick.WebAvailable = false, false
	}
	if attached.OK {
		note = thread.Attached(ctx, attached)
	}
	return adaptercore.TextResult(adaptercore.AttachText(attached, note, "", attached.Channel) + more) // reply's description has the sheet
}
