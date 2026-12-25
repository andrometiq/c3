package adaptercore

import (
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

// Ask puts a question with buttons to the owner and waits for the tap:
// registerWithin for the broker to say that it is shown, then answerWithin.
func (s *Session) Ask(ctx context.Context, conn *ipc.Conn, args map[string]any, registerWithin, answerWithin time.Duration) *mcp.CallToolResult {
	question, _ := args["question"].(string)
	if strings.TrimSpace(question) == "" {
		return s.ToolError("ask: question is required")
	}
	// free_text (no-options questions) and allow_other (an option that opens a
	// free-text answer) intercept the durable-queue text path and need a product
	// decision. Refused before the broker sees them, so the agent learns to use
	// single/multi-select instead.
	if argBool(args, "free_text") || argBool(args, "allow_other") {
		return s.ToolError("ask: free_text / allow_other are not yet supported (single/multi-select only)")
	}
	options := argStringList(args["options"])
	if len(options) == 0 {
		return s.ToolError("ask: at least one option is required (single/multi-select; free-text questions are not yet available)")
	}
	if conn == nil {
		return s.ToolError("broker reconnecting — retry ask in a moment")
	}

	askID, registered, answered := s.expectAsk()
	defer func() {
		s.AskMu.Lock()
		delete(s.AskRegistrations, askID)
		delete(s.AskAnswers, askID)
		s.AskMu.Unlock()
	}()
	if err := conn.WriteJSON(ipc.AskRegisterReq{
		Op:        ipc.OpAskRegister,
		AskID:     askID,
		Question:  question,
		Options:   options,
		Multi:     argBool(args, "multi"),
		AllowSkip: argBool(args, "allow_skip"),

		NotForGuests: argBool(args, "not_for_guests"),
		OnlyRoute:    argString(args, "only_route"),
	}); err != nil {
		return s.ToolError("broker write: " + err.Error())
	}

	// A fast failure (ask before attach, oversized keyboard, send error) ends the
	// tool here instead of after the whole wait for an answer.
	select {
	case <-ctx.Done():
		return s.noAnswer("canceled")
	case <-time.After(registerWithin):
		return s.noAnswer("ask: timed out waiting for the broker to register the question")
	case msg := <-registered:
		if msg.AskID == "" { // not the broker's: WakeAsks
			return s.noAnswer("ask: " + msg.Err)
		}
		if !msg.OK {
			return s.ToolError("ask: " + msg.Err)
		}
	}
	select {
	case <-ctx.Done():
		return s.noAnswer("canceled")
	case <-time.After(answerWithin):
		return TextResult(renderAskAnswer(ipc.AskAnswer{TimedOut: true}))
	case msg := <-answered:
		if msg.Err != "" && msg.AskID == "" {
			return s.noAnswer("ask: " + msg.Err)
		}
		if msg.Err != "" {
			return s.ToolError("ask: " + msg.Err)
		}
		return TextResult(renderAskAnswer(msg.Answer))
	}
}

// expectAsk registers a question under a new id.
func (s *Session) expectAsk() (string, chan ipc.AskRegisteredMsg, chan ipc.AskResultMsg) {
	registered := make(chan ipc.AskRegisteredMsg, 1)
	answered := make(chan ipc.AskResultMsg, 1)
	s.AskMu.Lock()
	defer s.AskMu.Unlock()
	askID := newAskID()
	for s.AskAnswers[askID] != nil {
		askID = newAskID()
	}
	s.AskRegistrations[askID] = registered
	s.AskAnswers[askID] = answered
	return askID, registered, answered
}

// IsAsking says whether a question to the owner is open.
func (s *Session) IsAsking() bool {
	s.AskMu.Lock()
	defer s.AskMu.Unlock()
	return len(s.AskAnswers) > 0
}

// DispatchAskRegistered tells the asking caller whether its question is shown.
func (s *Session) DispatchAskRegistered(raw []byte) {
	var msg ipc.AskRegisteredMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	s.AskMu.Lock()
	ch, ok := s.AskRegistrations[msg.AskID]
	s.AskMu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

// DispatchAskResult hands the owner's answer to the asking caller; one that comes
// after that caller left is dropped.
func (s *Session) DispatchAskResult(raw []byte) {
	var msg ipc.AskResultMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	s.AskMu.Lock()
	ch, ok := s.AskAnswers[msg.AskID]
	s.AskMu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
		}
	}
}

// WakeAsks fails every open question. WakePendingWithErr leaves them alone: a
// broker that stayed up still sends the answer to a session that reconnects and
// takes its route again.
func (s *Session) WakeAsks(msg string) {
	s.AskMu.Lock()
	defer s.AskMu.Unlock()
	for _, ch := range s.AskRegistrations {
		select {
		case ch <- ipc.AskRegisteredMsg{Err: msg}:
		default:
		}
	}
	for _, ch := range s.AskAnswers {
		select {
		case ch <- ipc.AskResultMsg{Err: msg}:
		default:
		}
	}
}

// renderAskAnswer renders the answer so the agent gets a clean string.
func renderAskAnswer(ans ipc.AskAnswer) string {
	switch {
	case ans.TimedOut:
		return "No answer — the question timed out (no one tapped a button within the time limit). You can ask again or proceed without it."
	case ans.Skipped:
		return "(skipped)"
	case len(ans.Selected) == 1:
		return ans.Selected[0]
	case len(ans.Selected) > 1:
		// One per line: unambiguous even if an option contains a comma.
		return "Selected:\n• " + strings.Join(ans.Selected, "\n• ")
	case ans.Text != "":
		return ans.Text
	default:
		return "Selected: (none)"
	}
}

// newAskID returns 8 lowercase base32 characters: 40 random bits, and no colon,
// which separates the fields of the button's callback data.
func newAskID() string {
	var b [5]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 32)
	}
	return strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:]))
}
