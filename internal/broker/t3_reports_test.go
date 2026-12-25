package broker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/ipc"
)

// t3Hooks plays the two hooks of a Claude Code in T3 against a broker that has the thread "one".
type t3Hooks struct {
	t      *testing.T
	b      *Broker
	thread *ipc.Conn
}

func newT3Hooks(t *testing.T) t3Hooks {
	t.Helper()
	f := newAutoFixture(t)
	thread := connectThread(t, f.b, "one")
	recoverThread(t, thread, "one")
	return t3Hooks{t, f.b, thread}
}

func writeCall() ipc.AutoCallContext {
	return ipc.AutoCallContext{CLI: "claude", SessionID: "s", CWD: "/work", ToolName: "Write"}
}

// before is the hook that runs before a call, with the call's id.
func (h t3Hooks) before(thread string, call ipc.AutoCallContext, id, input string) {
	h.t.Helper()
	hash, err := ipc.ToolInputHash(json.RawMessage(input))
	if err != nil {
		h.t.Fatal(err)
	}
	raw, _ := json.Marshal(ipc.GrantCheckReq{Op: ipc.OpGrantCheck, AutoCallContext: call, ToolUseID: id, InputHash: hash, T3Thread: thread})
	hook, brokerSide := newConnPair(h.t)
	go h.b.handleGrantCheck(brokerSide, "claude", raw)
	if frame, err := hook.ReadFrame(); err != nil || strings.Contains(string(frame), `"allow":true`) {
		h.t.Fatalf("the check of %s: %s, %v", id, frame, err)
	}
}

func report(thread string, call ipc.AutoCallContext, input string) []byte {
	raw, _ := json.Marshal(ipc.AskReportReq{Op: ipc.OpAskReport, AutoCallContext: call, T3Thread: thread, ToolInput: json.RawMessage(input)})
	return raw
}

// firstOf gives the broker reports one after the other, and returns the first that the thread's adapter gets for a call.
func (h t3Hooks) firstOf(reports ...[]byte) (got ipc.AskReportedMsg) {
	h.t.Helper()
	go func() {
		for _, raw := range reports {
			h.b.handleAskReport("claude", raw)
		}
	}()
	for len(got.ToolUseIDs) == 0 { // one that only says what was changed
		if got = h.next(); len(got.ToolInput) > 0 && string(got.ToolInput) != "null" && len(got.ToolUseIDs) == 0 {
			h.t.Fatal("an input for nobody")
		}
	}
	return got
}

func (h t3Hooks) next() (got ipc.AskReportedMsg) {
	h.t.Helper()
	if err := ipc.DecodeStrict(readOp(h.t, h.thread, ipc.OpAskReported), &got); err != nil {
		h.t.Fatal(err)
	}
	return got
}

// The real hooks, over the broker's socket: what the second one saw reaches the thread with the id from the first.
func TestT3ReportsReachTheThreadWithTheCallsID(t *testing.T) {
	f := newAutoFixture(t)
	socketPath := listenAuto(t, f)
	thread := connectThread(t, f.b, "one")
	recoverThread(t, thread, "one")
	t.Setenv("CLAUDE_CODE_ENTRYPOINT", "t3-code")
	t.Setenv("T3CODE_THREAD_ID", "one")
	call := `{"session_id":"s","agent_id":"a","cwd":"/work","tool_name":"mcp__x__send","permission_mode":"default",` +
		`"mcp_server":{"name":"x","source":"project"},"tool_input":{"to":"a <b>","n":1.50}`
	autohook.RunPreToolUse(strings.NewReader(call+`,"tool_use_id":"toolu_1"}`), io.Discard, socketPath)
	autohook.RunPermissionRequest(strings.NewReader(call+`}`), io.Discard, socketPath)

	var got ipc.AskReportedMsg
	if err := ipc.DecodeStrict(readOp(t, thread, ipc.OpAskReported), &got); err != nil {
		t.Fatal(err)
	}
	input, _ := ipc.CanonicalToolInput(got.ToolInput)
	if want, _ := ipc.CanonicalToolInput(json.RawMessage(`{"to":"a <b>","n":1.50}`)); !bytes.Equal(input, want) ||
		!slices.Equal(got.ToolUseIDs, []string{"toolu_1"}) || got.ToolName != "mcp__x__send" || got.CWD != "/work" ||
		got.MCPServer == nil || *got.MCPServer != (ipc.MCPServer{Name: "x", Source: "project"}) {
		t.Errorf("the thread got %+v with %s", got, input)
	}
}

func TestT3ReportsNeedTheSameCall(t *testing.T) {
	const input = `{"file_path":"/work/x","content":"SECRET-1"}`
	h := newT3Hooks(t)
	two := connectThread(t, h.b, "two")
	recoverThread(t, two, "two")
	h.before("one", writeCall(), "toolu_1", input)
	h.before("one", writeCall(), "toolu_good", `{}`)
	h.before("nobody", writeCall(), "toolu_2", input)
	h.before("", writeCall(), "toolu_3", input)
	h.before("one", writeCall(), "", input)
	long := writeCall()
	long.CWD = strings.Repeat("x", mostT3Bytes)
	h.before("one", long, "toolu_4", input)
	noSession, noTool := writeCall(), writeCall()
	noSession.SessionID, noTool.ToolName = "", ""
	h.before("one", noSession, "toolu_5", input)
	h.before("one", noTool, "toolu_6", input)

	var logged bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logged)
	defer log.SetOutput(previous)
	other := func(change func(*ipc.AutoCallContext)) ipc.AutoCallContext {
		call := writeCall()
		change(&call)
		return call
	}
	bad := map[string][]byte{
		"changed input":    report("one", writeCall(), `{"file_path":"/work/y","content":"SECRET-1"}`),
		"another agent":    report("one", other(func(c *ipc.AutoCallContext) { c.AgentID = "a" }), input),
		"another session":  report("one", other(func(c *ipc.AutoCallContext) { c.SessionID = "z" }), input),
		"another folder":   report("one", other(func(c *ipc.AutoCallContext) { c.CWD = "/" }), input),
		"another tool":     report("one", other(func(c *ipc.AutoCallContext) { c.ToolName = "Edit" }), input),
		"another CLI":      report("one", other(func(c *ipc.AutoCallContext) { c.CLI = "agy" }), input),
		"another thread":   report("two", writeCall(), input),
		"a lost thread":    report("nobody", writeCall(), input),
		"a long folder":    report("one", long, input),
		"no session":       report("one", noSession, input),
		"no tool":          report("one", noTool, input),
		"no thread":        report("", writeCall(), input),
		"two of one key":   []byte(strings.Replace(string(report("one", writeCall(), input)), `{"op"`, `{"cwd":"/work","op"`, 1)),
		"longer than sent": append(report("one", writeCall(), input), bytes.Repeat([]byte(" "), ipc.MaxAskReport)...),
	}
	for name, raw := range bad {
		if got := h.firstOf(raw, report("one", writeCall(), `{}`)); !slices.Equal(got.ToolUseIDs, []string{"toolu_good"}) {
			t.Errorf("%s: passed on for %v", name, got.ToolUseIDs)
		}
	}
	go func() {
		h.b.handleAskReport("agy", report("one", writeCall(), input)) // says hello as another CLI
		h.b.handleAskReport("claude", report("one", writeCall(), `{}`))
	}()
	if got := h.next(); slices.Contains(got.ToolUseIDs, "toolu_1") {
		t.Errorf("another hello's report was passed on: %+v", got)
	}
	if got := len(h.b.t3.calls.byThread); got != 1 {
		t.Errorf("the calls of %d threads are kept, want those of the connected one", got)
	}
	log.SetOutput(previous) // nothing writes to logged from here on
	if got := strings.Count(logged.String(), "t3 report: dropped"); got != len(bad)+1 || strings.Contains(logged.String(), "SECRET") {
		t.Errorf("%d lines for %d dropped reports:\n%s", got, len(bad), logged.String())
	}
	if got := h.firstOf(report("one", writeCall(), input)); !slices.Equal(got.ToolUseIDs, []string{"toolu_1"}) {
		t.Errorf("the call itself went for %v", got.ToolUseIDs)
	}
}

func TestT3ReportsOfEqualCallsNameAll(t *testing.T) {
	h := newT3Hooks(t)
	for _, id := range []string{"toolu_1", "toolu_2", "toolu_2"} {
		h.before("one", writeCall(), id, `{"a":1,"b":2}`)
	}
	for range 2 { // each call is reported once
		if got := h.firstOf(report("one", writeCall(), `{"b":2,"a":1}`)); !slices.Equal(got.ToolUseIDs, []string{"toolu_1", "toolu_2"}) {
			t.Errorf("passed on for %v", got.ToolUseIDs)
		}
	}
}

// Another hook makes Y of X and Z of Y, so what is said of the first call names the second one.
func TestAReportThatFitsNoCallPutsTheOthersInDoubt(t *testing.T) {
	h := newT3Hooks(t)
	other := writeCall()
	other.AgentID = "a"
	h.before("one", writeCall(), "was Y", `{"a":"Y"}`)
	h.before("one", writeCall(), "was X", `{"a":"X"}`)
	h.before("one", other, "another agent's", `{"a":"X"}`)
	go func() {
		for _, input := range []string{`{"a":"SECRET-Z"}`, `{"a":"Y"}`} {
			h.b.handleAskReport("claude", report("one", writeCall(), input))
		}
	}()
	inDoubt := []string{"was Y", "was X"}
	if got := h.next(); len(got.ToolUseIDs) != 0 || !slices.Equal(got.Changed, inDoubt) || strings.Contains(string(got.ToolInput), "SECRET") {
		t.Errorf("the adapter gets %+v", got)
	}
	if got := h.next(); !slices.Equal(got.ToolUseIDs, []string{"was Y"}) || !slices.Equal(got.Changed, inDoubt) {
		t.Errorf("then %+v", got)
	}
	h.before("one", writeCall(), "later", `{"a":"X"}`)
	if got := h.firstOf(report("one", writeCall(), `{"a":"X"}`)); !slices.Equal(got.ToolUseIDs, []string{"was X", "later"}) || !slices.Equal(got.Changed, inDoubt) {
		t.Errorf("for one that began later %+v", got)
	}
}

func TestT3CallsAreForgotten(t *testing.T) {
	var calls t3Calls
	now := time.Now()
	key := func(i int) autoKey { return autoKey{inputHash: fmt.Sprint(i)} }
	named := func(thread string, key autoKey, now time.Time) []string {
		ids, _ := calls.ids(thread, key, now)
		return ids
	}
	if got := named("one", key(0), now); got != nil {
		t.Errorf("without a call: %v", got)
	}
	calls.add("two", t3Call{key: key(0), id: "of two", at: now})
	for i := range mostT3Calls + 1 {
		calls.add("one", t3Call{key: key(i), id: fmt.Sprint(i), at: now.Add(time.Minute)})
	}
	if first, second := named("one", key(0), now), named("one", key(1), now); first != nil || len(second) != 1 {
		t.Errorf("of one more than the most, it knows the first: %v, and the second: %v", first, second)
	}
	if got := named("two", key(0), now.Add(t3CallsLast-1)); len(got) != 1 {
		t.Errorf("a thread lost its call to another one's: %v", got)
	}
	if got := named("two", key(0), now.Add(t3CallsLast)); got != nil {
		t.Errorf("an old call is still known: %v", got)
	}
	calls.add("three", t3Call{key: key(0), id: "of three", at: now.Add(time.Hour)})
	if len(calls.byThread) != 1 {
		t.Errorf("%d threads are kept, want 1", len(calls.byThread))
	}
	if calls.sweep(now.Add(2 * time.Hour)); len(calls.byThread) != 0 {
		t.Errorf("without a further call %d threads are kept", len(calls.byThread))
	}
}

// An adapter that reads nothing any more holds nobody up for longer than reportWithin.
func TestAReportToAHangingAdapterEnds(t *testing.T) {
	h := newT3Hooks(t)
	input := `{"content":"` + strings.Repeat("x", 900<<10) + `"}` // more than a socket holds
	h.before("one", writeCall(), "toolu_1", input)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.b.handleAskReport("claude", report("one", writeCall(), input))
	}()
	time.Sleep(50 * time.Millisecond)
	h.b.cancel()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the report still waits, and the broker has stopped")
	}
}
