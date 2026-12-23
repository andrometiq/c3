package adaptercore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

// ask starts a question and returns the request that reached the broker.
func ask(t *testing.T, s *Session, args map[string]any, answerWithin time.Duration) (ipc.AskRegisterReq, <-chan *mcp.CallToolResult) {
	t.Helper()
	return askWith(t, context.Background(), s, args, answerWithin)
}

func askWith(t *testing.T, ctx context.Context, s *Session, args map[string]any, answerWithin time.Duration) (ipc.AskRegisterReq, <-chan *mcp.CallToolResult) {
	t.Helper()
	conn, broker := brokerPipe(t)
	done := start(func() *mcp.CallToolResult {
		return s.Ask(ctx, conn, args, 5*time.Second, answerWithin)
	})
	var req ipc.AskRegisterReq
	if read(t, broker, &req); req.Op != ipc.OpAskRegister || req.AskID == "" {
		t.Fatalf("request=%+v", req)
	}
	return req, done
}

func TestAskReturnsTheOwnersAnswer(t *testing.T) {
	for _, test := range []struct {
		name   string
		args   map[string]any
		answer ipc.AskAnswer
		want   string
	}{
		{"one option", nil, ipc.AskAnswer{Selected: []string{"Red, large"}}, "Red, large"},
		{"several options", map[string]any{"multi": true}, ipc.AskAnswer{Selected: []string{"Red, large", "Blue"}}, "Selected:\n• Red, large\n• Blue"},
		{"no option", map[string]any{"multi": true}, ipc.AskAnswer{}, "Selected: (none)"},
		{"a skip", map[string]any{"allow_skip": true}, ipc.AskAnswer{Skipped: true}, "(skipped)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := NewSession("test")
			args := map[string]any{"question": "Which?", "options": []any{"Red, large", "Blue", " "}}
			for key, value := range test.args {
				args[key] = value
			}
			req, done := ask(t, &s, args, 5*time.Second)
			if req.Question != "Which?" || strings.Join(req.Options, "|") != "Red, large|Blue" ||
				req.Multi != argBool(args, "multi") || req.AllowSkip != argBool(args, "allow_skip") {
				t.Fatalf("request=%+v from %v", req, args)
			}
			s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: req.AskID, OK: true}))
			s.DispatchAskResult(frame(t, ipc.AskResultMsg{AskID: "another", Answer: ipc.AskAnswer{Selected: []string{"Blue"}}}))
			s.DispatchAskResult(frame(t, ipc.AskResultMsg{AskID: req.AskID, Answer: test.answer}))
			requireResult(t, done, false, test.want)
			if len(s.AskRegistrations) != 0 || len(s.AskAnswers) != 0 {
				t.Fatal("the answered question still waits")
			}
		})
	}
}

func TestUnansweredAskIsNoToolError(t *testing.T) {
	s := NewSession("test")
	req, done := ask(t, &s, map[string]any{"question": "Which?", "options": []any{"A"}}, 10*time.Millisecond)
	s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: req.AskID, OK: true}))
	requireResult(t, done, false, renderAskAnswer(ipc.AskAnswer{TimedOut: true}))
}

func TestAskEndsWhenTheQuestionIsNotShown(t *testing.T) {
	s := NewSession("test")
	req, done := ask(t, &s, map[string]any{"question": "Which?", "options": []any{"A"}}, time.Minute)
	s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: req.AskID, Err: "ask before attach"}))
	requireResult(t, done, true, "ask: ask before attach")
}

func TestCanceledAskEndsAtOnce(t *testing.T) {
	for name, isShown := range map[string]bool{"before the question is shown": false, "before the answer": true} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			ctx, cancel := context.WithCancel(context.Background())
			req, done := askWith(t, ctx, &s, map[string]any{"question": "Which?", "options": []any{"A"}}, time.Minute)
			if isShown {
				s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: req.AskID, OK: true}))
				for len(s.AskRegistrations[req.AskID]) != 0 {
					time.Sleep(time.Millisecond)
				}
			}
			cancel()
			requireResult(t, done, true, "canceled")
		})
	}
}

// The reader hands over every answer, so one it could not hand over would stop all others.
func TestRepeatedAskAnswersDoNotStopTheReader(t *testing.T) {
	s := NewSession("test")
	askID, _, answered := s.expectAsk()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 2 {
			s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: askID, OK: true}))
			s.DispatchAskResult(frame(t, ipc.AskResultMsg{AskID: askID, Answer: ipc.AskAnswer{Selected: []string{"A"}}}))
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a second answer stopped the reader")
	}
	if len(answered) != 1 {
		t.Fatalf("the caller has %d answers, want the first", len(answered))
	}
}

func TestOnlyANewBrokerEndsAnOpenAsk(t *testing.T) {
	for name, test := range map[string]struct {
		connID uint64 // after connection 7
		pid    int    // after process 100
		isNew  bool
	}{
		"the same broker":                           {8, 100, false},
		"a restarted one, which counts anew":        {7, 100, true},
		"a restarted one that others found earlier": {30, 101, true},
	} {
		t.Run(name, func(t *testing.T) {
			s := NewSession("test")
			reconnect := func(connID uint64, pid int) {
				conn, broker := brokerPipe(t)
				s.PublishConn(conn)
				s.peerPID = pid
				if err := greet(t, &s, broker, ipc.HelloAckMsg{Op: ipc.OpHelloAck, ConnID: connID}, nil); err != nil {
					t.Fatal(err)
				}
			}
			reconnect(7, 100)
			req, done := ask(t, &s, map[string]any{"question": "Which?", "options": []any{"A"}}, 5*time.Second)
			s.DispatchAskRegistered(frame(t, ipc.AskRegisteredMsg{AskID: req.AskID, OK: true}))
			s.DropConn()
			s.WakePendingWithErr("the reconnect")
			reconnect(test.connID, test.pid)
			s.DispatchAskResult(frame(t, ipc.AskResultMsg{AskID: req.AskID, Answer: ipc.AskAnswer{Selected: []string{"A"}}}))
			if test.isNew {
				requireResult(t, done, true, "ask: the C3 broker was restarted and lost this question — ask again")
			} else {
				requireResult(t, done, false, "A")
			}
		})
	}
}
func TestAskRefusesWhatTheBrokerCannotShow(t *testing.T) {
	s := NewSession("test")
	for _, test := range []struct {
		args map[string]any
		want string
	}{
		{map[string]any{"options": []any{"A"}}, "question is required"},
		{map[string]any{"question": "Why?", "free_text": true}, "not yet supported"},
		{map[string]any{"question": "Which?", "options": []any{"A"}, "allow_other": true}, "not yet supported"},
		{map[string]any{"question": "Which?"}, "at least one option"},
		{map[string]any{"question": "Which?", "options": []any{" ", ""}}, "at least one option"},
	} {
		// No broker: a question that is let through fails on that instead.
		result := s.Ask(context.Background(), nil, test.args, time.Second, time.Second)
		if text := strings.Join(resultTexts(t, result), "\n"); !result.IsError || !strings.Contains(text, test.want) {
			t.Fatalf("ask %v=%q, want %q", test.args, text, test.want)
		}
	}
}
