package adaptercore

import (
	"context"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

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
