package main

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/ipc"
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
	question, _ := args["question"].(string)
	if strings.TrimSpace(question) == "" {
		return toolErrorResult("ask: question is required"), nil
	}
	if argBoolField(args, "free_text") || argBoolField(args, "allow_other") {
		return toolErrorResult("ask: free_text / allow_other are not yet supported (single/multi-select only)"), nil
	}
	options := argStringList(args["options"])
	if len(options) == 0 {
		return toolErrorResult("ask: at least one option is required (single/multi-select; free-text questions are not yet available)"), nil
	}

	regCh := make(chan ipc.AskRegisteredMsg, 1)
	resCh := make(chan ipc.AskResultMsg, 1)
	a.askmu.Lock()
	if a.askRegPending == nil {
		a.askRegPending = map[string]chan ipc.AskRegisteredMsg{}
	}
	if a.askPending == nil {
		a.askPending = map[string]chan ipc.AskResultMsg{}
	}
	askID := newAskID()
	for i := 0; i < 8; i++ {
		_, regBusy := a.askRegPending[askID]
		_, resBusy := a.askPending[askID]
		if !regBusy && !resBusy {
			break
		}
		askID = newAskID()
	}
	a.askRegPending[askID] = regCh
	a.askPending[askID] = resCh
	a.askmu.Unlock()
	defer func() {
		a.askmu.Lock()
		delete(a.askRegPending, askID)
		delete(a.askPending, askID)
		a.askmu.Unlock()
	}()

	askReq := ipc.AskRegisterReq{
		Op:        ipc.OpAskRegister,
		AskID:     askID,
		Question:  question,
		Options:   options,
		Multi:     argBoolField(args, "multi"),
		AllowSkip: argBoolField(args, "allow_skip"),
	}

	conn := a.currentConn()
	if conn == nil {
		return toolErrorResult("broker reconnecting — retry ask in a moment"), nil
	}
	if err := conn.WriteJSON(askReq); err != nil {
		return toolErrorResult("broker write: " + err.Error()), nil
	}

	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case <-time.After(askRegisterTimeout):
		return toolErrorResult("ask: timed out waiting for the broker to register the question"), nil
	case reg := <-regCh:
		if !reg.OK {
			return toolErrorResult("ask: " + reg.Err), nil
		}
	}

	select {
	case <-ctx.Done():
		return toolErrorResult("canceled"), nil
	case <-time.After(askAnswerTimeout):
		return adaptercore.TextResult(renderAskAnswer(ipc.AskAnswer{TimedOut: true})), nil
	case res := <-resCh:
		if res.Err != "" {
			return toolErrorResult("ask: " + res.Err), nil
		}
		return adaptercore.TextResult(renderAskAnswer(res.Answer)), nil
	}
}

func (a *adapter) dispatchAskRegistered(raw []byte) {
	var msg ipc.AskRegisteredMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	a.askmu.Lock()
	ch, ok := a.askRegPending[msg.AskID]
	a.askmu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

func (a *adapter) dispatchAskResult(raw []byte) {
	var msg ipc.AskResultMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	a.askmu.Lock()
	ch, ok := a.askPending[msg.AskID]
	a.askmu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

func (a *adapter) pendingAskCount() int {
	a.askmu.Lock()
	n := len(a.askPending) + len(a.askRegPending)
	a.askmu.Unlock()
	return n
}

func (a *adapter) wakePendingAskWithErr(msg string) {
	a.askmu.Lock()
	regPending := a.askRegPending
	resPending := a.askPending
	a.askRegPending = map[string]chan ipc.AskRegisteredMsg{}
	a.askPending = map[string]chan ipc.AskResultMsg{}
	a.askmu.Unlock()
	for id, ch := range regPending {
		select {
		case ch <- ipc.AskRegisteredMsg{Op: ipc.OpAskRegistered, AskID: id, OK: false, Err: msg}:
		default:
		}
	}
	for id, ch := range resPending {
		select {
		case ch <- ipc.AskResultMsg{Op: ipc.OpAskResult, AskID: id, Err: msg}:
		default:
		}
	}
}

func renderAskAnswer(ans ipc.AskAnswer) string {
	switch {
	case ans.TimedOut:
		return "No answer — the question timed out (no one tapped a button within the time limit). You can ask again or proceed without it."
	case ans.Skipped:
		return "(skipped)"
	case len(ans.Selected) == 1:
		return ans.Selected[0]
	case len(ans.Selected) > 1:
		return "Selected:\n• " + strings.Join(ans.Selected, "\n• ")
	case ans.Text != "":
		return ans.Text
	default:
		return "Selected: (none)"
	}
}

func newAskID() string {
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 32)
	}
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:]))
}

func argStringList(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, it := range list {
		if s, ok := it.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}

func argBoolField(args map[string]any, key string) bool {
	v, ok := args[key]
	if !ok {
		return false
	}
	b, _ := v.(bool)
	return b
}
