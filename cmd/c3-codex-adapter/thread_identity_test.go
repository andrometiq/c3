package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	ownThread   = "01a2a0b1-e231-7502-abfa-cf28f68ad88e"
	otherThread = "01a2a0ab-cf06-7330-899d-bdfedcea9fa3"

	otherAdapterVersion = adapterVersion + "+ANOTHERADAPTER00"
)

// scriptedAppServer is a Codex app-server whose n-th thread/loaded/list answers
// lists[n] (the last one repeats) and whose threads each run the adapter
// process that announced the version in adapters.
type scriptedAppServer struct {
	codexVersion string // "" is one that can say which adapter a thread runs
	lists        [][]any
	adapters     map[string]string
	gate         <-chan struct{} // when set, holds back every thread/loaded/list answer
	slowOnce     string          // a thread whose adapter is still starting: the first question about it hangs
	statusAsked  atomic.Int32
}

func (s *scriptedAppServer) start(t *testing.T) string {
	t.Helper()
	if s.codexVersion == "" {
		s.codexVersion = "0.174.0"
	}
	var listed atomic.Int32
	upgrader := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			var msg struct {
				ID     any
				Method string
				Params map[string]any
			}
			if err := c.ReadJSON(&msg); err != nil {
				return
			}
			if msg.ID == nil {
				continue
			}
			result := map[string]any{}
			switch msg.Method {
			case "initialize":
				result["userAgent"] = "c3-codex-bridge/" + s.codexVersion + " (Linux; x86_64) unknown (c3-codex-bridge; 0.1.0)"
			case "thread/loaded/list":
				if s.gate != nil {
					<-s.gate
				}
				result["data"] = s.lists[min(int(listed.Add(1)), len(s.lists))-1]
			case "mcpServerStatus/list":
				thread, _ := msg.Params["threadId"].(string)
				if asked := s.statusAsked.Add(1); asked == 1 && thread == s.slowOnce {
					continue
				}
				result["data"] = []any{map[string]any{
					"name": msg.Params["serverName"], "serverInfo": map[string]any{"version": s.adapters[thread]},
				}}
			}
			if err := c.WriteJSON(map[string]any{"id": msg.ID, "result": result}); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + srv.URL[len("http"):]
}

func TestAdapterRecognisesItsOwnThread(t *testing.T) {
	for name, tc := range map[string]struct {
		lists    [][]any
		adapters map[string]string
		want     string
	}{
		"fresh or resumed at launch: listed only after the adapter asks": {
			[][]any{{}, {}, {ownThread}}, map[string]string{ownThread: markedVersion}, ownThread},
		"listed before Codex has read this adapter's name": {
			[][]any{{ownThread}}, map[string]string{ownThread: ""}, ""},
		"resumed inside Codex: the old thread stays loaded": {
			[][]any{{otherThread, ownThread}}, map[string]string{ownThread: markedVersion, otherThread: otherAdapterVersion}, ownThread},
		"one loaded, but somebody else's": {
			[][]any{{otherThread}}, map[string]string{otherThread: otherAdapterVersion}, ""},
		"one loaded, run by an adapter without a mark": {
			[][]any{{otherThread}}, map[string]string{otherThread: adapterVersion}, ""},
		"two loaded, neither ours": {
			[][]any{{otherThread, ownThread}}, map[string]string{otherThread: otherAdapterVersion}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ws := (&scriptedAppServer{lists: tc.lists, adapters: tc.adapters}).start(t)
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			defer cancel()
			got, err := resolveCodexThreadID(ctx, codexForwardConfig{WSURL: ws, Timeout: time.Second})
			if got != tc.want {
				t.Fatalf("named thread %q (%v), want %q", got, err, tc.want)
			}
			if tc.want == "" && !errors.Is(err, errCodexThreadNotFound) {
				t.Fatalf("refused with %v, want errCodexThreadNotFound", err)
			}
		})
	}
}

// Asking about a thread whose adapter hasn't started waits for that start; the
// neighbour's slow start must not end this adapter's own search.
func TestAnotherThreadsSlowAdapterDoesNotEndTheSearch(t *testing.T) {
	server := &scriptedAppServer{
		lists:    [][]any{{otherThread, ownThread}},
		adapters: map[string]string{ownThread: markedVersion, otherThread: otherAdapterVersion},
		slowOnce: otherThread,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := resolveCodexThreadID(ctx, codexForwardConfig{WSURL: server.start(t), Timeout: 100 * time.Millisecond})
	if got != ownThread || err != nil {
		t.Fatalf("named thread %q, %v", got, err)
	}
}

func TestSearchEndsWhenTheAppServerIsGone(t *testing.T) {
	gone := httptest.NewServer(http.NotFoundHandler())
	gone.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := resolveCodexThreadID(ctx, codexForwardConfig{WSURL: "ws" + gone.URL[len("http"):]}); got != "" || err == nil || ctx.Err() != nil {
		t.Fatalf("named thread %q, %v, context %v", got, err, ctx.Err())
	}
}

// A busy machine can be too slow to answer the dial: that is not a Codex that is
// gone, so the search goes on until its own time is up.
func TestDialTimeoutDoesNotEndTheSearch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	server := &scriptedAppServer{lists: [][]any{{ownThread}}, adapters: map[string]string{ownThread: markedVersion}}
	got, err := resolveCodexThreadID(ctx, codexForwardConfig{WSURL: server.start(t), Timeout: time.Nanosecond}) // no dial is that fast
	if got != "" || !errors.Is(err, errCodexThreadNotFound) || ctx.Err() == nil {
		t.Fatalf("named thread %q, %v, context %v", got, err, ctx.Err())
	}
}

// Before 0.159 Codex ignores serverName, so the question could start every
// configured MCP server again: such a Codex must never be asked.
func TestCodexTooOldToNameAnAdapterIsNotAsked(t *testing.T) {
	for version, asked := range map[string]bool{
		"0.158.9": false, "0.159.0": true, "0.174.0": true, "1.0.0": true, "0.0.0": false, "nightly": false,
	} {
		t.Run(version, func(t *testing.T) {
			server := &scriptedAppServer{codexVersion: version, lists: [][]any{{ownThread}}, adapters: map[string]string{ownThread: markedVersion}}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			got, err := resolveCodexThreadID(ctx, codexForwardConfig{WSURL: server.start(t), Timeout: time.Second})
			if asked && (got != ownThread || err != nil) {
				t.Fatalf("named %q, %v", got, err)
			}
			if !asked && (got != "" || !errors.Is(err, errCodexTooOld) || server.statusAsked.Load() != 0) {
				t.Fatalf("named %q, %v, after %d questions about adapters", got, err, server.statusAsked.Load())
			}
		})
	}
}

// Whatever became of the startup question, the first tool call names the
// thread, and that call's own work waits until the topic is back.
func TestToolCallSettlesTheThreadAndRecoversItsTopic(t *testing.T) {
	notOurs := &scriptedAppServer{lists: [][]any{{otherThread}}, adapters: map[string]string{otherThread: otherAdapterVersion}}
	for name, tc := range map[string]struct {
		server  *scriptedAppServer // nil: started without C3's launcher
		budget  time.Duration
		settled bool // the startup question has ended before the call
	}{
		"the startup question ran out": {notOurs, 50 * time.Millisecond, true},
		"still asking":                 {notOurs, time.Minute, false},
		"Codex too old to be asked":    {&scriptedAppServer{codexVersion: "0.158.0", lists: [][]any{{ownThread}}}, time.Minute, true},
		"no app-server":                {nil, time.Minute, true},
	} {
		t.Run(name, func(t *testing.T) {
			old := recoverResolveBudget
			recoverResolveBudget = tc.budget
			t.Cleanup(func() { recoverResolveBudget = old })
			ws := ""
			if tc.server != nil {
				ws = tc.server.start(t)
			}
			a, broker, ctx := recoverTestAdapter(t, ws)
			epoch := a.prepareSessionRecoverForConn(ctx, a.CurrentConn())
			go a.brokerReader(ctx)
			if raw, ok := broker.next(t, 300*time.Millisecond); ok {
				t.Fatalf("an identity was claimed before anything named the thread: %s", raw)
			}
			if tc.settled {
				select {
				case <-epoch.gate:
				case <-time.After(5 * time.Second):
					t.Fatal("the startup question never ended")
				}
			}

			clientSide, serverSide := mcp.NewInMemoryTransports()
			go func() { _ = a.buildMCPServer().Run(ctx, serverSide) }()
			session, err := mcp.NewClient(&mcp.Implementation{Name: "codex", Version: "0"}, nil).Connect(ctx, clientSide, nil)
			if err != nil {
				t.Fatal(err)
			}
			called := make(chan error, 1)
			go func() {
				_, err := session.CallTool(ctx, &mcp.CallToolParams{Meta: mcp.Meta{"threadId": ownThread}, Name: "topics"})
				called <- err
			}()

			raw, ok := broker.next(t, 5*time.Second)
			var recoverReq ipc.RecoverSessionReq
			if !ok || json.Unmarshal(raw, &recoverReq) != nil || recoverReq.Op != ipc.OpRecoverSession || recoverReq.StableSessionID != ownThread {
				t.Fatalf("first frame after the call = %s, want recovery of thread %s", raw, ownThread)
			}
			if raw, ok := broker.next(t, 200*time.Millisecond); ok {
				t.Fatalf("the call's own work overtook the recovery it started: %s", raw)
			}
			topic := int64(7)
			if err := broker.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult, Recovered: true, Channel: "telegram", ChatID: -1001, TopicID: &topic, Name: "alpha"}); err != nil {
				t.Fatal(err)
			}
			raw, ok = broker.next(t, 5*time.Second)
			if !ok || frameOp(t, raw) != ipc.OpListTopics {
				t.Fatalf("second frame = %s, want the call itself, once", raw)
			}
			if a.CurrentTopicName() == "" {
				t.Fatal("the call ran before the recovered topic was known")
			}
			if err := broker.WriteJSON(ipc.TopicsListMsg{Op: ipc.OpTopicsList}); err != nil {
				t.Fatal(err)
			}
			if err := <-called; err != nil {
				t.Fatal(err)
			}
		})
	}
}

// While the topic is on its way back, a call the owner stops never goes out, and
// a second call doesn't overtake the recovery.
func TestToolCallsWaitForTheRecoveryOrAreStopped(t *testing.T) {
	a, broker, ctx := recoverTestAdapter(t, "")
	epoch := a.prepareSessionRecoverForConn(ctx, a.CurrentConn())
	go a.brokerReader(ctx)
	select {
	case <-epoch.gate:
	case <-time.After(5 * time.Second):
		t.Fatal("the startup question never ended")
	}
	clientSide, serverSide := mcp.NewInMemoryTransports()
	go func() { _ = a.buildMCPServer().Run(ctx, serverSide) }()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "codex", Version: "0"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	call := func(ctx context.Context, params *mcp.CallToolParams) <-chan error {
		params.Meta = mcp.Meta{"threadId": ownThread}
		done := make(chan error, 1)
		go func() { _, err := session.CallTool(ctx, params); done <- err }()
		return done
	}

	stoppable, stop := context.WithCancel(ctx)
	defer stop()
	stopped := call(stoppable, &mcp.CallToolParams{Name: "reply", Arguments: map[string]any{"text": "hello"}})
	if raw, ok := broker.next(t, 5*time.Second); !ok || frameOp(t, raw) != ipc.OpRecoverSession {
		t.Fatalf("first frame = %s, want the recovery", raw)
	}
	second := call(ctx, &mcp.CallToolParams{Name: "topics"})
	stop()
	if err := <-stopped; err == nil {
		t.Fatal("the stopped call succeeded")
	}
	if raw, ok := broker.next(t, 300*time.Millisecond); ok {
		t.Fatalf("sent before the topic was back: %s", raw)
	}

	if err := broker.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult}); err != nil {
		t.Fatal(err)
	}
	if raw, ok := broker.next(t, 5*time.Second); !ok || frameOp(t, raw) != ipc.OpListTopics {
		t.Fatalf("after the recovery = %s, want only the second call", raw)
	}
	if err := broker.WriteJSON(ipc.TopicsListMsg{Op: ipc.OpTopicsList}); err != nil {
		t.Fatal(err)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

// A broker that takes the connection but never answers the hello must not hold
// a call: it is answered at once, as without a broker.
func TestToolCallIsNotHeldByASilentBroker(t *testing.T) {
	a, broker, ctx := recoverTestAdapter(t, "")
	a.adoptThreadID(ownThread)
	conn := a.RawConn()
	a.prepareSessionRecoverForConn(ctx, conn) // as reconnectBroker leaves it until the hello is answered
	a.ConnMu.Lock()
	a.HelloPending = a.Conn
	a.ConnMu.Unlock()

	clientSide, serverSide := mcp.NewInMemoryTransports()
	go func() { _ = a.buildMCPServer().Run(ctx, serverSide) }()
	session, err := mcp.NewClient(&mcp.Implementation{Name: "codex", Version: "0"}, nil).Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := session.CallTool(bounded, &mcp.CallToolParams{
		Meta: mcp.Meta{"threadId": ownThread}, Name: "reply", Arguments: map[string]any{"text": "hello"}})
	if err != nil || !result.IsError {
		t.Fatalf("reply = %+v, %v, want an error result at once", result, err)
	}
	if raw, ok := broker.next(t, 100*time.Millisecond); ok {
		t.Fatalf("sent to a broker that hasn't answered: %s", raw)
	}
}

func TestToolCallNeverReplacesAKnownThread(t *testing.T) {
	t.Setenv("C3_CODEX_THREAD_ID", "")
	a := newAdapter()
	call := func(thread any) {
		a.learnThreadID(&mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Meta: mcp.Meta{"threadId": thread}}})
	}
	for _, unreadable := range []any{nil, "", "not a thread", 7} {
		call(unreadable)
		if got := a.codexForwardConfig().ThreadID; got != "" {
			t.Fatalf("threadId %v was taken as thread %q", unreadable, got)
		}
	}
	call(ownThread)
	call(otherThread)
	if got := a.codexForwardConfig().ThreadID; got != ownThread {
		t.Fatalf("thread = %q, want the first one named, %q", got, ownThread)
	}

	t.Setenv("C3_CODEX_THREAD_ID", "pinned")
	pinned := newAdapter()
	pinned.learnThreadID(&mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Meta: mcp.Meta{"threadId": otherThread}}})
	if got := pinned.codexForwardConfig().ThreadID; got != "pinned" {
		t.Fatalf("thread = %q, want the operator's pin", got)
	}
}
