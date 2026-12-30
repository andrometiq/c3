package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/hostid"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/peercred"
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
	// Talk says what the run going on now has to do with the thread's chats.
	Talk() talk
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
	// Replying is called before a reply is sent to a chat, by its route. hasText is true when the reply carries
	// text, a non-empty media caption, or is a board page publish; false for a media-only reply whose text answer
	// still follows as the last message. What it returns records on disk before returning that C3 accepted the reply
	// (always noting SpokeRun so an empty closing message stays silent, and setting Replied when hasText is true). A
	// message that comes in between isn't answered by it.
	Replying(route string, hasText bool) func() error
	// DiscardHookReply consumes one pending hook-approved reply token when a
	// non-media reply fails so it cannot leak onto a later manually-approved reply.
	DiscardHookReply()
	// Attached does what connecting the thread takes (its mode, the first block's sheet) and returns what the
	// agent should tell the user about it. The session holds the chat already.
	Attached(ctx context.Context, attached ipc.AttachedMsg) string
	// SetOutput has the answers for all chats but boards go to the one at route, or each to its own again if that is empty.
	SetOutput(route string) error
	// NoteTools hears with each call which tools the agent has (toolCall.Tools), and which process is made of them.
	NoteTools(hash string, pid int)
}

// talk is what a run has to do with the thread's chats.
type talk struct {
	Chats        []talker
	Output       string // the route of the chat that answers for all but boards go to, if the owner chose one
	Only         string // the route of the one chat that this run may speak to, if it IsBound
	IsBound      bool   // a guest's or a page's words are behind the run
	IsByOperator bool   // an operator's own words began it, in a chat or in T3, and nobody else's went in; false if that isn't known
	IsTyped      bool   // somebody wrote to it in T3, or no chat asked for it
}

// talker is one of the thread's chats, as a run has to do with it.
type talker struct {
	*chatState
	IsAsking bool // the run is a turn of this chat, and what the agent says is for it
	IsOpen   bool // and no reply has gone there since it asked
	IsLast   bool // it was the last to ask
	IsShared bool // what the agent says may be meant for somebody else: a person wrote to it in T3, or from another chat
}

func (t talk) names() string {
	var names []string
	for _, chat := range t.Chats {
		names = append(names, "`"+chat.selector()+"`")
	}
	return strings.Join(names, ", ")
}

func (t talk) find(isWanted func(talker) bool) (found []talker) {
	for _, chat := range t.Chats {
		if isWanted(chat) {
			found = append(found, chat)
		}
	}
	return found
}

// answers returns the chat that gets the answers for another.
func (t talk) answers(chat talker) talker {
	if to := t.find(func(to talker) bool { return to.Route == t.Output }); len(to) == 1 && !t.IsBound && answersFor(chat.chatState, to[0].chatState) != chat.chatState {
		return to[0]
	}
	return chat
}

// place says to which chat a call of the agent's goes. isAsked: the agent says that the user, in T3, asked for it. If
// the call may go nowhere, or could go to several, refusal says why.
func (t talk) place(tool, name string, isAsked bool) (to talker, refusal string) {
	askers := t.find(func(chat talker) bool { return chat.IsAsking })
	isFree := !chatTools[tool] || len(askers) > 0 || isAsked
	fits := t.Chats
	switch {
	case t.IsBound:
		fits = t.find(func(chat talker) bool { return chat.Route == t.Only })
		if named := t.find(func(chat talker) bool { return chat.isNamed(name) }); len(fits) == 0 || tool != "ask" && name != "" && (len(named) != 1 || named[0].Route != t.Only) {
			return to, boundText
		}
		if isFree = len(askers) > 0 || !chatTools[tool]; tool == "ask" && !fits[0].isTelegram() { // the owner's own card
			fits = t.Chats[:1]
		}
	case tool == "ask": // only one chat has buttons
		if t.find(func(chat talker) bool { return chat.IsAsking && chat.IsLast && t.answers(chat).channel() == "web" }) != nil {
			return to, webAskText
		}
		fits = t.Chats[:1]
	case name != "":
		if fits = t.find(func(chat talker) bool { return chat.isNamed(name) }); len(fits) == 0 {
			return to, fmt.Sprintf(noChatText, name, t.names())
		}
		isFree = isFree || fits[0].isBoard()
	case tool != "reply" && tool != "poll" && tool != "watch" && tool != "upload_link": // it is about a message, whose id says nothing in another chat
		if len(askers) > 0 {
			fits = askers
		}
	default:
		fits = nil
		for _, chat := range askers {
			if to := t.answers(chat); chat.IsOpen && !slices.ContainsFunc(fits, func(other talker) bool { return other.Route == to.Route }) {
				fits = append(fits, to)
			}
		}
		if last := t.find(func(chat talker) bool { return chat.IsAsking && chat.IsLast }); len(fits) == 0 && len(last) > 0 {
			fits = []talker{t.answers(last[0])}
		} else if len(fits) == 0 { // typed in T3
			if fits = t.Chats; t.Output != "" || fits[0].isTelegram() {
				fits = []talker{t.answers(fits[0])}
			}
		}
	}
	switch {
	case !isFree:
		return to, fmt.Sprintf(deskText, tool)
	case len(fits) > 1:
		return to, fmt.Sprintf(severalText, tool, t.names())
	case tool == "ask" && !fits[0].isTelegram():
		return to, noButtonsText
	}
	return fits[0], ""
}

const (
	askShownLimit = 30 * time.Second
	askTapLimit   = 10 * time.Minute
	attachLimit   = 2 * time.Minute
)

// chatRules opens the server's instructions and reply's description: agents may drop the first and cut the second.
const chatRules = `Answer a message that opens with a [C3 chat: …] mark with the reply tool: it came from the user's chat, where they can't see what you write here. Then end your turn with one short status line. The answer goes to the chat that asked; name ` + "`channel`" + ` when more than one asked, or for another one. Answer any other message here, without the tool: it was typed in T3. If the tool is refused or missing, write your whole answer here as your last message (for project files, end with one ` + "`[📎 name](/abs/path)`" + ` line per file and put any captions in the message text), and C3 passes it on.`

// instructions are what the MCP server tells each agent, whether its thread has a chat or not. Below mode.MaxInstructionsRunes,
// so that no agent cuts them.
const instructions = chatRules + "\n\n" + mode.T3Protocol

const (
	unprovenText    = "Nothing was done: C3 can't prove which T3 thread this call comes from (%v). Don't try again. Write your answer here as your last message: if this thread is connected to a chat, C3 passes it on."
	unreadText      = "Nothing was done: C3 can't see this thread in T3 right now (%v). Write your answer here as your last message."
	severalText     = "Nothing was sent: this thread has more than one chat, and C3 can't tell which one you mean. Call %s again with channel set to one of these: %s."
	noChatText      = "Nothing was sent: this thread has no chat “%s”. It has %s."
	boundText       = "Nothing was sent: a guest's or a page's words are behind this turn, not the user's own. So it can only answer the chat that they came from: leave channel out."
	guestsText      = "Nothing was sent: guests write in the Telegram chat, and somebody outside it wrote to you in this turn. Write your answer here instead."
	noButtonsText   = "Nothing was asked: only a Telegram chat can show buttons, and this thread has none. Write your question here, as your last message."
	apartText       = "Nothing was done: this T3 thread isn't connected to a chat. Write your answer here. If the user wants it connected, they name the topic and you call attach."
	deskText        = "Nothing was sent: this turn was typed in T3 or began there by itself, not in a chat, so answer it here. Only if the user asked you to send this to the chat, call %s again with asked_to_send: true."
	cutOffText      = "C3 was interrupted during this call, so it may or may not have been done. Don't do it again; write here what you wanted to say."
	notOperatorText = "Nothing was done: only the user can connect this thread to a chat, disconnect it, or choose where answers go, by asking for it themselves in T3 or in the chat. A guest's message, a page's script, a schedule or another agent can't."
	notWatchingText = "Nothing was done: only a turn that the user began, in T3 or in the chat, can make or stop a watch. A guest's message, a page's script, a schedule, another watch or another agent can't. list and read work."
	notListedText   = "Nothing was listed: the topics name the user's other projects, so only a turn that the user began, in T3 or in the chat, gets them. A guest's message, a page's script, a schedule or another agent doesn't."
	moreTopicsText  = "\nThere are more topics than these. The user can name any of them, and the `topics` tool lists all."
	webAskText      = "Nothing was asked: the user wrote in the web chat, which shows no buttons. Use your own question tool, whose questions come there in words, or send the question and its choices with reply and end your turn: the next message is the answer."
	webAddedText    = "Each answer goes to the chat that asked, so this changes nothing for the others."
	noOutputText    = "Nothing was changed: %s can't get all answers. Only the web chat can, or a Telegram chat without guests."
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
var readTools = map[string]bool{"download_attachment": true, "upload_link": true, "retranscribe": true, "topics": true}

func schema(properties map[string]any, required ...string) map[string]any {
	schema := map[string]any{"type": "object", "properties": properties}
	if len(required) > 0 { // Antigravity drops a tool that has null here
		schema["required"] = required
	}
	return schema
}

func property(kind, description string) map[string]any {
	return map[string]any{"type": kind, "description": description}
}

// agentTools are the tools as the agent sees them. caps brings the channel's own format sheet; nil leaves it out,
// and the first message from the chat has it as well.
func agentTools(caps *c3types.Capabilities) []*mcp.Tool {
	messageID := property("integer", "The message's id, from the c3-chat context that came with it or from reply's answer.")
	reply := chatRules + "\n" + mode.FormatRule + "\n" + crispForChat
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
	reads := &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: &no, OpenWorldHint: &no}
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
		{Name: "topics", Annotations: reads, Description: "List known Telegram topics across all groups, with claim state.", InputSchema: schema(map[string]any{})},
		{Name: "attach", Annotations: changes, Description: "Connect this T3 thread to a Telegram topic, when the user asks for it: its messages then come here. It can have the web chat beside that, with expr `+web`: a page on which the user writes or speaks and hears the answers (on-the-go mode). And boards, with `+board:<name>`: live pages at a link, on which the user comments part by part (a Magic Link is one). Without arguments it takes the thread's own topic again, or lists topics to choose from.",
			InputSchema: schema(map[string]any{
				"expr":     property("string", "The topic as the user named it, or `+web` or `+board:<name>`."),
				"name":     property("string", ""),
				"topic_id": property("integer", ""),
				"group":    property("string", ""),
				"target":   property("string", `"dm" for the user's private chat with the bot.`),
				"create":   property("boolean", "Make the topic, once the user agreed."),
				"steal":    property("boolean", "Take the topic or the web chat from the session that holds it, once the user agreed."),
			})},
		{Name: "detach", Annotations: changes, Description: "Disconnect this T3 thread from its chats, or from the one that target names, when the user asks for it.",
			InputSchema: schema(map[string]any{"target": property("string", "`telegram`, `web` or `board:<name>`; without it all of them go.")})},
		{Name: "output", Annotations: changes, Description: "Have all answers go to one of this thread's chats, only when the user asks for that, as in \"send everything to the web chat\". Without it each goes to the chat that asked, and so it is again with `asker`. Boards keep theirs.",
			InputSchema: schema(map[string]any{"target": property("string", "`web`, `telegram` or `asker`.")}, "target")},
	}
	for _, tool := range tools {
		if slices.Contains([]string{"reply", "edit_message", "react", "poll", "stop_poll", "watch", "upload_link"}, tool.Name) {
			tool.InputSchema.(map[string]any)["properties"].(map[string]any)["channel"] = property("string", "Optional: the chat that this is for, `telegram`, `web` or `board:<name>`. Needed only when more than one asked, or for another one than asked.")
		}
		if chatTools[tool.Name] {
			tool.InputSchema.(map[string]any)["properties"].(map[string]any)["asked_to_send"] = property("boolean", "Only for a message typed in T3: true if the user asked you there to send this to the chat.")
		}
	}
	return tools
}

// toolsHash tells the tools of one version of C3 from another's. An agent keeps those that it began with. The channel's
// own sheet isn't in it: whether an agent has that depends on what was connected then.
var toolsHash = sync.OnceValue(func() string {
	var all []any
	for _, tool := range agentTools(nil) {
		all = append(all, tool.Name, tool.InputSchema)
	}
	return digest(asJSON(all))
})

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
	if pid, _, err := peercred.Peer(connection); err == nil {
		thread.NoteTools(request.Tools, pid)
	}
	result := run(ctx, thread, request.Tool, args)
	if errors.Is(result.GetError(), adaptercore.ErrNoAnswer) && !readTools[request.Tool] {
		log.Printf("tools: the broker didn't answer %s", request.Tool)
		return adaptercore.ErrorResult(cutOffText)
	}
	return result
}

func run(ctx context.Context, thread agentThread, tool string, args map[string]any) *mcp.CallToolResult {
	session, now := thread.Session(), thread.Talk()
	if !now.IsByOperator && (tool == "attach" || tool == "detach" || tool == "output") {
		return adaptercore.ErrorResult(notOperatorText)
	}
	if do := args["do"]; !now.IsByOperator && tool == "watch" && do != "list" && do != "read" {
		return adaptercore.ErrorResult(notWatchingText)
	}
	if tool == "attach" {
		return attach(ctx, thread, args)
	}
	if tool == "topics" { // a thread without a chat needs it most
		if !now.IsByOperator { // attach lists them only for such a run too
			return adaptercore.ErrorResult(notListedText)
		}
		return session.Topics(ctx, thread.Conn())
	}
	if len(now.Chats) == 0 {
		return adaptercore.ErrorResult(apartText)
	}
	if args == nil {
		args = map[string]any{}
	}
	if tool == "detach" {
		name, _ := args["target"].(string)
		return detach(ctx, thread, name)
	} else if tool == "output" {
		name, _ := args["target"].(string)
		return output(ctx, thread, name)
	}
	isAsked, _ := args["asked_to_send"].(bool)
	isAsked = isAsked && !now.IsBound && now.IsTyped
	var to talker
	if !readTools[tool] || tool == "upload_link" { // the files come as messages of a chat
		name, _ := args["channel"].(string)
		name = strings.TrimSpace(name)
		var refusal string
		if to, refusal = now.place(tool, name, isAsked); refusal != "" {
			return adaptercore.ErrorResult(refusal)
		}
		to.only(args) // if it is still there

		if tool == "upload_link" && name == "" && to.Route == now.Output && !to.IsAsking { // guests there have no part in it
			args["not_for_guests"] = true
		}
		if chatTools[tool] && !isAsked && to.IsShared {
			if to.HasGuests && (name == "" || tool == "ask") { // the broker knows only of chats that are for guests
				return adaptercore.ErrorResult(guestsText)
			}
			args["not_for_guests"] = true // the broker knows whether the chat has guests by now
		}
	}
	delete(args, "asked_to_send")
	switch tool {
	case "reply":
		text, _ := args["text"].(string)
		hasText := strings.TrimSpace(text) != "" || hasMediaCaption(args["media"]) || to.isBoard()
		hasMedia := hasReplyMedia(args["media"])
		// An agent that stops waiting doesn't stop the message, and whether it went out decides if the final answer is passed on.
		accepted := thread.Replying(to.Route, hasText)
		result := session.CallTool(context.WithoutCancel(ctx), thread.Conn(), tool, args)
		if !result.IsError {
			if err := accepted(); err != nil {
				log.Printf("tools: a reply went out but wasn't recorded: %v", err)
			}
		} else if !hasMedia {
			thread.DiscardHookReply()
		}
		return now.told(result, to)
	case "ask":
		return session.Ask(ctx, thread.Conn(), args, askShownLimit, askTapLimit)
	case "react", "edit_message", "poll", "stop_poll", "watch", "upload_link":
		return now.told(session.CallTool(ctx, thread.Conn(), tool, args), to)
	case "download_attachment":
		return session.CallTool(ctx, thread.Conn(), tool, args)
	case "retranscribe":
		fileID, _ := args["file_id"].(string)
		return session.Retranscribe(ctx, thread.Conn(), fileID, 0)
	}
	return adaptercore.ErrorResult("C3 has no tool " + tool + " in T3.")
}

// hasMediaCaption reports whether any entry in a reply's media array carries a non-empty caption.
func hasMediaCaption(raw any) bool {
	items, _ := raw.([]any)
	for _, item := range items {
		m, _ := item.(map[string]any)
		if caption, _ := m["caption"].(string); strings.TrimSpace(caption) != "" {
			return true
		}
	}
	return false
}

// told adds to a result where the call went, if the thread has more than one chat.
func (t talk) told(result *mcp.CallToolResult, to talker) *mcp.CallToolResult {
	if len(t.Chats) > 1 && !result.IsError {
		result.Content = append(result.Content, &mcp.TextContent{Text: "This was on " + to.selector() + "."})
	}
	return result
}

// hasReplyMedia reports whether a reply tool call carries any non-empty media list.
func hasReplyMedia(raw any) bool {
	items, ok := raw.([]any)
	return ok && len(items) > 0
}

// detach lets go of the chat with a name, or of all, one by one: the owner may just have given the thread another.
func detach(ctx context.Context, thread agentThread, name string) *mcp.CallToolResult {
	now := thread.Talk()
	chats := now.find(func(chat talker) bool { return name == "" || chat.isNamed(name) })
	if len(chats) == 0 {
		return adaptercore.ErrorResult(fmt.Sprintf(noChatText, name, now.names()))
	} else if name != "" && len(chats) > 1 {
		return adaptercore.ErrorResult(fmt.Sprintf(severalText, "detach", now.names()))
	}
	for _, chat := range chats {
		// The thread forgets the chat with the broker's answer, also when that is late.
		result := thread.Session().Detach(context.WithoutCancel(ctx), thread.Conn(), thread.BrokerProtocol(), chat.Route, nil)
		if result.IsError {
			return result
		}
	}
	return adaptercore.TextResult("detached successfully")
}

// output has the answers for all chats go to the one with a name, or each to its own again.
func output(ctx context.Context, thread agentThread, name string) *mcp.CallToolResult {
	if strings.EqualFold(strings.TrimSpace(name), "asker") {
		if err := thread.SetOutput(""); err != nil {
			return adaptercore.ErrorResult(err.Error())
		}
		return adaptercore.TextResult("Each answer goes to the chat that asked, this one too. Leave out `channel`: the `answer_with_channel` you were given before this no longer counts.")
	}
	now := thread.Talk()
	chats := now.find(func(chat talker) bool { return chat.isNamed(name) })
	switch {
	case len(chats) != 1:
		return adaptercore.ErrorResult(fmt.Sprintf(noChatText, name, now.names()))
	case chats[0].isBoard() || chats[0].mayHaveGuests():
		return adaptercore.ErrorResult(fmt.Sprintf(noOutputText, chats[0].selector()))
	}
	// The broker's own is what /status shows.
	if result := thread.Session().SetOutput(context.WithoutCancel(ctx), thread.Conn(), chats[0].Route); result.IsError {
		return result
	}
	if err := thread.SetOutput(chats[0].Route); err != nil {
		return adaptercore.ErrorResult(err.Error())
	}
	return adaptercore.TextResult("All answers go to " + chats[0].selector() + " from now on, this one too, but for those on boards. Leave out `channel` and `reply_to`: the `answer_with_channel` you were given before this no longer counts.")
}

func attach(ctx context.Context, thread agentThread, args map[string]any) *mcp.CallToolResult {
	request := adaptercore.ParseAttachArgs(args, thread.Folder())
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
	if attached.OK && attached.Channel == "web" {
		attached.Routes = nil // or it says that replies go to the web chat now
		note = strings.TrimSpace(webAddedText + "\n" + note)
	}
	told := attached.Channel // reply's description has the sheet
	if attached.Capabilities != nil {
		told = attached.Capabilities.Channel
	}
	return adaptercore.TextResult(adaptercore.AttachText(attached, note, "", told) + more)
}
