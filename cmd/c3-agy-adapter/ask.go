package main

import (
	"context"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
)

// askAnswerTimeout bounds how long the `ask` tool blocks waiting for the human
// to tap a button after the question was successfully delivered. A var (not
// const) so tests can shorten it.
var askAnswerTimeout = 600 * time.Second

// askRegisterTimeout bounds the wait for the broker's synchronous OpAskRegistered
// ack. A var so tests can shorten it.
var askRegisterTimeout = 30 * time.Second

func (a *adapter) toolAsk(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
	args, err := adaptercore.DecodeArgs(req.Params.Arguments)
	if err != nil {
		return nil, fmt.Errorf("invalid params: %w", err)
	}
	return a.Ask(ctx, a.CurrentConn(), args, askRegisterTimeout, askAnswerTimeout), nil
}

func (a *adapter) pendingAskCount() int {
	a.AskMu.Lock()
	n := len(a.AskAnswers) + len(a.AskRegistrations)
	a.AskMu.Unlock()
	return n
}
