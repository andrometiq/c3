package adaptercore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/termtitle"
)

// The handlers here are the tools that every adapter with an MCP server of its own
// answers the same way. They are for a process with one session.

// handler decodes a call's arguments for tool and gives it the connection that
// tools may use at that moment, nil if there is none.
func (s *Session) handler(tool func(ctx context.Context, conn *ipc.Conn, args map[string]any) *mcp.CallToolResult) mcp.ToolHandler {
	return func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		args, err := DecodeArgs(req.Params.Arguments)
		if err != nil {
			return nil, fmt.Errorf("invalid params: %w", err)
		}
		return tool(ctx, s.CurrentConn(), args), nil
	}
}

// ForwardTool passes a call on to the broker's tool of that name.
func (s *Session) ForwardTool(name string) mcp.ToolHandler {
	return s.handler(func(ctx context.Context, conn *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		return s.CallTool(ctx, conn, name, args)
	})
}

// TopicsTool is the `topics` tool. It has no arguments and reads none.
func (s *Session) TopicsTool() mcp.ToolHandler {
	return func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return s.Topics(ctx, s.CurrentConn()), nil
	}
}

// OutputTool is the `output` tool.
func (s *Session) OutputTool() mcp.ToolHandler {
	return s.handler(func(ctx context.Context, conn *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		target, _ := args["target"].(string)
		return s.SetOutput(ctx, conn, target)
	})
}

// DetachTool is the `detach` tool. alsoLocked is that of ReleaseAll.
func (s *Session) DetachTool(alsoLocked func()) mcp.ToolHandler {
	return s.handler(func(ctx context.Context, conn *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		target, _ := args["target"].(string)
		result := s.Detach(ctx, conn, int(s.BrokerVersion.Load()), target, alsoLocked)
		if target == "" && !result.IsError {
			termtitle.Clear()
		}
		return result
	})
}

// RetranscribeTool is the `retranscribe` tool.
func (s *Session) RetranscribeTool() mcp.ToolHandler {
	return s.handler(func(ctx context.Context, conn *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		fileID, _ := args["file_id"].(string)
		messageID, _ := args["message_id"].(float64)
		return s.Retranscribe(ctx, conn, fileID, int64(messageID))
	})
}

// AttachTool is the `attach` tool of a session in the folder cwd. settle waits
// until the broker knows which conversation this is, and returns the connection
// that it was told on; an attach that names no target (bare) depends on it. note,
// if set, gives the host's own word on an attach that worked.
func (s *Session) AttachTool(cwd string, settle func(bare bool) (*ipc.Conn, error), note func() string) mcp.ToolHandler {
	return s.handler(func(ctx context.Context, _ *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		req := ParseAttachArgs(args, cwd)
		conn, err := settle(IsBareAttachReq(req))
		if err != nil {
			return s.Unsettled(err)
		}
		attached, failed := s.AttachTitled(ctx, conn, req, nil)
		if failed != nil {
			return failed
		}
		word := ""
		if note != nil {
			word = note()
		}
		backlog := RenderBacklogSummary(attached.QueuedCount, attached.QueuedSummary, attached.Name)
		return TextResult(AttachText(attached, word, backlog, s.InstructionsChannel))
	})
}

// Unsettled answers an attach whose wait for the session's identity ended in err.
func (s *Session) Unsettled(err error) *mcp.CallToolResult {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return s.ToolError("canceled")
	}
	return s.ToolError(err.Error())
}

// AttachTitled is Attach, and makes the topic the terminal's title. A board is
// never shown there.
func (s *Session) AttachTitled(ctx context.Context, conn *ipc.Conn, req ipc.AttachReq, remember func(ipc.AttachedMsg)) (ipc.AttachedMsg, *mcp.CallToolResult) {
	attached, failed := s.Attach(ctx, conn, req, remember)
	if attached.OK && attached.Channel != channel.BoardChannelName {
		termtitle.EmitAttach(&attached)
	}
	return attached, failed
}

// A FetchFunc gets queued messages as the text that the agent reads.
type FetchFunc func(ctx context.Context, fq ipc.FetchQueueReq) (string, error)

// FetchTool is the `fetch_queue` tool. fetch is FetchText, or the adapter's own
// around it.
func (s *Session) FetchTool(fetch FetchFunc) mcp.ToolHandler {
	return s.handler(func(ctx context.Context, _ *ipc.Conn, args map[string]any) *mcp.CallToolResult {
		text, err := fetch(ctx, ParseFetchArgs(args))
		if err != nil {
			return s.ToolError(err.Error())
		}
		return TextResult(text)
	})
}

// FetchText is Fetch on the connection of that moment.
func (s *Session) FetchText(ctx context.Context, fq ipc.FetchQueueReq) (string, error) {
	resp, err := s.Fetch(ctx, s.CurrentConn(), fq)
	if err != nil {
		return "", err
	}
	return s.FetchedText(resp), nil
}

// FetchedText is what the agent reads of fetched messages.
func (s *Session) FetchedText(resp ipc.FetchQueueResp) string {
	topic := s.CurrentTopicName()
	if s.SaysNotAttached && len(resp.Messages) == 0 && topic == "" {
		return "⟦c3 not-attached⟧ This session isn't attached to any topic, so there's nowhere to look — an empty result here means \"not attached\", not \"no new mail\". Call `attach` (no args) to pick a topic this session used before."
	}
	return RenderFetchedMessages(resp.Messages, resp.Remaining, topic, s.OriginTag)
}

// FetchPrompt is the `fetch-queue` prompt, which a host shows as a slash command:
// all that is queued, or as many of the oldest as its limit says, mostLimit at the
// most. agent is what the host's user calls the agent, and advice follows messages
// that were taken. The name isn't the tool's, `fetch_queue`, so the two don't collide.
func FetchPrompt(agent string, fetch FetchFunc, mostLimit int, advice string) (*mcp.Prompt, mcp.PromptHandler) {
	prompt := &mcp.Prompt{
		Name:        "fetch-queue",
		Title:       "Fetch C3 queue",
		Description: "Pull inbound Telegram messages held in C3's durable queue for the attached topic and drop them straight into the chat — a one-keystroke alternative to asking " + agent + " to call fetch_queue. Drains everything by default; pass limit=N for the N oldest, or ack=false to peek without consuming.",
		Arguments: []*mcp.PromptArgument{
			{Name: "limit", Description: "How many oldest messages to pull: a number, or \"all\" (default)."},
			{Name: "ack", Description: "\"false\" to peek without consuming (leaves them queued). Default \"true\" — drain."},
		},
	}
	return prompt, func(ctx context.Context, req *mcp.GetPromptRequest) (*mcp.GetPromptResult, error) {
		fq, end := ipc.FetchQueueReq{Ack: true, All: true}, advice
		if n, err := strconv.Atoi(strings.TrimSpace(req.Params.Arguments["limit"])); err == nil && n > 0 {
			fq.All, fq.Limit = false, min(n, mostLimit)
		}
		switch strings.ToLower(strings.TrimSpace(req.Params.Arguments["ack"])) {
		case "false", "0", "no":
			fq.Ack, end = false, "(peeked — still queued; run without ack=false to consume.)"
		}
		text, err := fetch(ctx, fq)
		if err != nil {
			text = err.Error()
		}
		return &mcp.GetPromptResult{
			Description: "C3 queued Telegram messages",
			Messages: []*mcp.PromptMessage{
				{Role: "user", Content: &mcp.TextContent{Text: "📨 C3 queue (via /fetch-queue):\n\n" + text + "\n\n" + end}},
			},
		}, nil
	}
}
