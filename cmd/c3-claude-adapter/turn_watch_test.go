package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// The entries of a record; %s is where the time goes.
const (
	prompt       = `{"type":"user","timestamp":"%s","origin":{"kind":"human"},"message":{"role":"user","content":"do it"}}`
	notification = `{"type":"user","timestamp":"%s","origin":{"kind":"task-notification"},"message":{"role":"user","content":"a task ended"}}`
	channelTurn  = `{"type":"user","isMeta":true,"timestamp":"%s","origin":{"kind":"channel"},"message":{"role":"user","content":"<channel>hello</channel>"}}`
	toolCall     = `{"type":"assistant","timestamp":"%s","message":{"stop_reason":"tool_use","content":[{"type":"tool_use","id":"tool-1"}]}}`
	otherCall    = `{"type":"assistant","timestamp":"%s","message":{"stop_reason":"tool_use","content":[{"type":"tool_use","id":"tool-2"}]}}`
	toolDone     = `{"type":"user","timestamp":"%s","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tool-1"}]}}`
	queued       = `{"type":"attachment","timestamp":"%s","attachment":{"type":"queued_command"}}`
	lastWord     = `{"type":"assistant","timestamp":"%s","message":{"stop_reason":"end_turn","content":[{"type":"text","text":"done"}]}}`
	hookSummary  = `{"type":"system","subtype":"stop_hook_summary","timestamp":"%s"}`
	hookFeedback = `{"type":"user","isMeta":true,"timestamp":"%s","message":{"role":"user","content":"Stop hook feedback"}}`
	turnOver     = `{"type":"system","subtype":"turn_duration","timestamp":"%s"}`
	awaySummary  = `{"type":"system","subtype":"away_summary","timestamp":"%s"}`
	interrupted  = `{"type":"user","timestamp":"%s","interruptedMessageId":"m","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user]"}]}}`
	oldInterrupt = `{"type":"user","timestamp":"%s","message":{"role":"user","content":[{"type":"text","text":"[Request interrupted by user for tool use]"}]}}`
	apiFailure   = `{"type":"assistant","isApiErrorMessage":true,"timestamp":"%s","message":{"model":"<synthetic>","stop_reason":"stop_sequence","content":[{"type":"text","text":"API Error"}]}}`
	apiRetry     = `{"type":"system","subtype":"api_error","timestamp":"%s"}`
	compacted    = `{"type":"system","subtype":"compact_boundary","timestamp":"%s"}`
	typedCompact = `{"type":"system","subtype":"compact_boundary","timestamp":"%s","compactMetadata":{"trigger":"manual"}}`
	compactWord  = `{"type":"user","timestamp":"%s","message":{"role":"user","content":"/compact"}}`
	summary      = `{"type":"user","isCompactSummary":true,"isVisibleInTranscriptOnly":true,"timestamp":"%s","message":{"role":"user","content":"what was said"}}`
	caveat       = `{"type":"user","isMeta":true,"timestamp":"%s","message":{"role":"user","content":"<local-command-caveat>"}}`
	localCommand = `{"type":"user","timestamp":"%s","message":{"role":"user","content":"<command-name>/compact</command-name>"}}`
	localOutput  = `{"type":"user","timestamp":"%s","message":{"role":"user","content":"<local-command-stdout>"}}`
	skillCommand = `{"type":"user","timestamp":"%s","message":{"role":"user","content":"<command-message>c3:board</command-message>"}}`
	subagent     = `{"type":"assistant","isSidechain":true,"timestamp":"%s","message":{"stop_reason":"tool_use","content":[{"type":"tool_use","id":"tool-9"}]}}`
	timeless     = `{"type":"user","message":{"role":"user","content":"do it"}}`
	unknownForm  = `{"kind":"turn","state":"running","at":"%s"}`
	badTime      = `{"type":"user","timestamp":"yesterday","message":{"role":"user","content":"do it"}}`
)

func entryAt(entry string, at time.Time) string {
	return strings.Replace(entry, "%s", at.UTC().Format(time.RFC3339Nano), 1) + "\n"
}

func TestTurnState(t *testing.T) {
	isolateAdapterTest(t)
	const ago = time.Minute // since the last entry
	for _, tc := range []struct {
		name    string
		entries []string
		since   time.Duration
		want    bool
	}{
		{"nothing", nil, ago, false},
		{"prompt", []string{prompt}, ago, true},
		{"channel message", []string{turnOver, channelTurn}, ago, true},
		{"background notification", []string{turnOver, notification}, ago, true},
		{"skill", []string{turnOver, skillCommand}, ago, true},
		{"thinking", []string{prompt, toolCall, toolDone}, ago, true},
		{"long tool", []string{prompt, toolCall}, 3 * time.Hour, true},
		{"one of two tools is still running", []string{prompt, otherCall, toolCall, toolDone}, 3 * time.Hour, true},
		{"message into the turn", []string{prompt, toolCall, queued}, ago, true},
		{"API retry", []string{prompt, apiRetry}, ago, true},
		{"compacted in a turn", []string{prompt, toolCall, toolDone, compacted, summary}, ago, true},
		{"stop hooks", []string{prompt, lastWord, hookSummary}, time.Second, true},
		{"a stop hook goes on", []string{prompt, lastWord, hookFeedback}, ago, true},
		{"over", []string{prompt, lastWord, hookSummary, turnOver}, time.Second, false},
		{"over a moment ago", []string{prompt, lastWord, hookSummary, turnOver}, 100 * time.Millisecond, true},
		{"over, and after it", []string{prompt, lastWord, turnOver, awaySummary, queued}, ago, false},
		{"no mark at the end", []string{prompt, lastWord}, ago, false},
		{"Esc", []string{prompt, toolCall, toolDone, interrupted}, ago, false},
		{"Esc, older form", []string{prompt, toolCall, oldInterrupt}, ago, false},
		{"Esc, the result late", []string{prompt, toolCall, interrupted, toolDone}, ago, false},
		{"Esc before a word", []string{prompt}, 20 * time.Minute, false},
		{"API error", []string{prompt, apiFailure}, time.Second, false},
		{"/compact between turns", []string{prompt, lastWord, turnOver, compacted, summary, caveat, localCommand, localOutput, queued}, ago, false},
		{"/compact, recorded as a prompt", []string{turnOver, compactWord, typedCompact, summary, caveat, localCommand, localOutput}, ago, false},
		{"sub-agent", []string{turnOver, subagent}, ago, false},
		{"unknown form", []string{unknownForm, timeless, badTime, `not json`}, ago, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			var state turnState
			for i, entry := range tc.entries {
				at := now.Add(-tc.since - time.Duration(len(tc.entries)-1-i)*time.Millisecond)
				state.add([]byte(entryAt(entry, at)), now.Add(-24*time.Hour))
			}
			if got := state.isOn(now); got != tc.want {
				t.Fatalf("in a turn = %v", got)
			}
		})
	}
}

func appendRecord(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

func TestTurnWatchReadsTheRecord(t *testing.T) {
	isolateAdapterTest(t)
	now := time.Now()
	at := now.Add(-time.Minute)
	path := filepath.Join(t.TempDir(), "session.jsonl")
	watch := turnWatch{started: now.Add(-time.Hour)}
	want := func(want bool, when string) {
		t.Helper()
		if watch.isOn(path, now) != want {
			t.Fatalf("%s: in a turn = %v", when, !want)
		}
	}
	want(false, "no record")
	// Only the end of a long record is read, and it can begin within an entry.
	appendRecord(t, path, entryAt(prompt, at)+`{"type":"other","text":"`+strings.Repeat("x", turnTailBytes)+"\"}\n")
	want(false, "nothing near the end")
	call := entryAt(toolCall, at)
	appendRecord(t, path, call[:20])
	want(false, "half an entry")
	appendRecord(t, path, call[20:])
	want(true, "the whole entry")
	if info, _ := os.Stat(path); watch.offset != info.Size() {
		t.Fatalf("read up to %d of %d", watch.offset, info.Size())
	}
	appendRecord(t, path, entryAt(turnOver, at))
	want(false, "turn over")
	appendRecord(t, path, entryAt(prompt, at))
	want(true, "next turn")

	// /clear: another record, which comes a moment after its first prompt.
	path = filepath.Join(t.TempDir(), "next.jsonl")
	want(false, "cleared")
	now = now.Add(time.Second)
	appendRecord(t, path, entryAt(prompt, now.Add(-500*time.Millisecond)))
	want(true, "first turn in it")
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	want(false, "record written anew")

	// A turn that a crash ended stays open in the record of the resumed session.
	watch = turnWatch{started: now.Add(-time.Second)}
	appendRecord(t, path, entryAt(toolCall, at))
	want(false, "resumed")
	appendRecord(t, path, entryAt(toolCall, now))
	want(true, "first entry since then")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	want(false, "record gone")

	watch.noteWrite(now.Add(-time.Second))
	want(false, "record gone, just written")
	appendRecord(t, path, "")
	want(true, "a message was just handed over")
	watch.noteWrite(now.Add(-time.Minute))
	want(false, "it began nothing")
}

func TestAnotherRecordsOldTurnIsOver(t *testing.T) {
	isolateAdapterTest(t)
	now := time.Now()
	first, crashed := filepath.Join(t.TempDir(), "a.jsonl"), filepath.Join(t.TempDir(), "b.jsonl")
	appendRecord(t, first, entryAt(toolCall, now.Add(-2*time.Minute)))
	appendRecord(t, crashed, entryAt(toolCall, now.Add(-time.Minute)))
	watch := turnWatch{started: now.Add(-time.Hour)}
	if !watch.isOn(first, now) {
		t.Fatal("the first record's turn is unknown") // also after a self-update
	}
	if watch.isOn(crashed, now) {
		t.Fatal("a turn from before the switch counts")
	}
	appendRecord(t, crashed, entryAt(prompt, now.Add(time.Second)))
	if !watch.isOn(crashed, now.Add(2*time.Second)) {
		t.Fatal("a turn since the switch doesn't count")
	}
}

func TestTurnStateAndTheClock(t *testing.T) {
	isolateAdapterTest(t)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	add := func(state *turnState, entry string, at time.Time) { state.add([]byte(entryAt(entry, at)), time.Time{}) }
	for _, last := range []string{prompt, lastWord} {
		var state turnState
		add(&state, last, now)
		if state.isOn(now.Add(-2 * time.Hour)) {
			t.Fatal("with the clock set back, the turn lasts until the old time comes again")
		}
	}
	var state turnState
	add(&state, toolCall, now.Add(-time.Hour))
	add(&state, turnOver, now.Add(-time.Second))
	add(&state, prompt, now.Add(-20*time.Minute)) // it waited for the turn's end
	if !state.isOn(now) {
		t.Fatal("the turn of a message that waited long is over at once")
	}
}

func TestPendingUpgradeKeepsTheTurn(t *testing.T) {
	isolateAdapterTest(t)
	a, _, frames, _ := negotiatedAdapter(t)
	a.turnFactsConn.Store(a.CurrentConn())
	a.turn.started = time.Time{}
	appendRecord(t, a.livePath(), entryAt(prompt, time.Now()))
	a.acceptUpgrade(&ipc.UpgradeHint{Path: "adapter", Build: "next"})
	a.liveActive = 1 // it has to wait
	a.pollUpgrade(time.Now())
	if raw := nextLiveFrame(t, frames); !strings.Contains(string(raw), `"in_turn":true`) {
		t.Fatalf("report=%s", raw)
	}
}

func TestUpgradeKeepsTheSessionsStart(t *testing.T) {
	isolateAdapterTest(t)
	a, _ := upgradeReadyAdapter(t)
	a.turn.started = time.Now().Add(-time.Hour).Round(0)
	var environment []string
	a.upgrade.exec = func(_ string, _, env []string) error { environment = env; return nil }
	if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "adapter", Build: "next"}); reason != "" {
		t.Fatal(reason)
	}
	for _, value := range environment {
		if name, state, _ := strings.Cut(value, "="); name == upgradeResumeEnv {
			t.Setenv(name, state)
		}
	}
	next := newAdapter()
	if _, err := next.restoreUpgrade([]string{"--mcp-resume"}); err != nil {
		t.Fatal(err)
	}
	if !next.turn.started.Equal(a.turn.started) {
		t.Fatalf("started=%v, want %v", next.turn.started, a.turn.started)
	}
}

func TestTapRefusedDuringATurn(t *testing.T) {
	isolateAdapterTest(t)
	a, output, frames, ctx := negotiatedAdapter(t)
	a.turnFactsConn.Store(a.CurrentConn())
	a.turn.started = time.Time{}
	appendRecord(t, a.livePath(), entryAt(prompt, time.Now()))
	deliver := func(token string, afterTurn bool) {
		raw, _ := json.Marshal(ipc.DeliverMsg{Op: ipc.OpDeliver, Token: token, Transport: "channel", DeadlineMS: 1000, AfterTurn: afterTurn, Inbound: c3types.Inbound{Text: "text of " + token}})
		a.handleDeliver(ctx, raw)
	}
	deliver("tap", true)
	// The broker must know of the turn before it gets the tap back.
	isTold := false
	for {
		raw := nextLiveFrame(t, frames)
		var report ipc.DeliveryReportMsg
		if op, _ := ipc.PeekOp(raw); op == ipc.OpDeliveryReport && json.Unmarshal(raw, &report) == nil {
			isTold = report.InTurn
			continue
		}
		var result ipc.AttemptResultMsg
		if json.Unmarshal(raw, &result) != nil || result.Outcome != "failed" || result.Reason != ipc.ReasonInTurn || !isTold {
			t.Fatalf("told=%v, frame=%s", isTold, raw)
		}
		break
	}
	deliver("typed", false)
	waitDeliveryWritten(t, a, "typed")
	if out := string(output.Bytes()); strings.Contains(out, "text of tap") || !strings.Contains(out, "text of typed") {
		t.Fatalf("written: %s", out)
	}
	// Claude Code writes the turn down a moment after it got the message.
	appendRecord(t, a.livePath(), entryAt(turnOver, time.Now().Add(-time.Minute)))
	if !a.inTurn() {
		t.Fatal("the message that was just written counts for nothing")
	}
}

// An older broker would refuse a report with a field that it doesn't know.
func TestTurnIsToldOnlyToABrokerThatAsks(t *testing.T) {
	isolateAdapterTest(t)
	a, _, frames, _ := negotiatedAdapter(t)
	a.turn.started = time.Time{}
	appendRecord(t, a.livePath(), entryAt(prompt, time.Now()))
	a.deliveryLastFactsConn = nil // a new connection hears everything
	a.reportFacts()
	if raw := nextLiveFrame(t, frames); strings.Contains(string(raw), "in_turn") {
		t.Fatalf("report=%s", raw)
	}
	a.turnFactsConn.Store(a.CurrentConn())
	a.reportFacts()
	if raw := nextLiveFrame(t, frames); !strings.Contains(string(raw), `"in_turn":true`) {
		t.Fatalf("report=%s", raw)
	}
}

// The whole way, with a real broker: two taps in a turn, and a message.
func TestTapsWaitInTheBrokerForTheRecord(t *testing.T) {
	isolateAdapterTest(t)
	b := newTestBroker(t, reconnectSwitchMappings())
	t.Cleanup(b.Shutdown)
	if err := b.RegisterChannel(&reconnectSwitchChannel{}); err != nil {
		t.Fatal(err)
	}
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close() })
	go b.HandleConn(server)
	a := newAdapter()
	path := seedLiveTranscript(t, a)
	appendRecord(t, path, entryAt(prompt, time.Now()))
	appendRecord(t, path, entryAt(toolCall, time.Now()))
	a.turn.started = time.Time{}
	var output safeBuffer
	a.notifyTx = newNotifyTransport(&mcp.IOTransport{Reader: nopCloseReader{strings.NewReader("")}, Writer: nopCloseWriter{&output}})
	if _, err := a.notifyTx.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.deliveryHostInitialized.Store(true)
	a.initialRenderRoute = ipc.RenderRoute{State: ipc.RenderCapable}
	a.Conn = ipc.NewConn(client)
	if err := a.hello(); err != nil {
		t.Fatal(err)
	}
	go a.ReadBroker(a.runCtx, func(_ *ipc.Conn, op ipc.Op, raw []byte) bool { return a.handleBrokerFrame(a.runCtx, op, raw) }, func(context.Context) bool { return false })

	stub := b.Stubs.Snapshot()[0]
	topic := int64(281)
	key := broker.MakeRouteKey("telegram", -100, &topic)
	b.Routes.Claim(key, stub)
	stub.AddRoute(key)
	stub.MarkRouteConfirmed(key)
	stub.SetOutputRoute(key)
	eventually(t, "the broker has the adapter's first report", func() bool { return stub.RenderRouteFor(key).State == "waiting" })
	submit := func(in c3types.Inbound) {
		t.Helper()
		in.Channel, in.ChatID, in.TopicID, in.Timestamp = "telegram", -100, &topic, time.Now()
		if !b.Workers.Submit(key, broker.Job{Kind: broker.JobInbound, Inbound: &in}) {
			t.Fatal("worker refused")
		}
	}
	tap := func(data string) {
		submit(c3types.Inbound{Kind: c3types.InboundCallback, MessageID: 3, Event: &c3types.InboundEvent{Callback: &c3types.CallbackEvent{MessageID: 3, Data: data}}})
	}
	wrote := func(text string) int { return strings.Count(string(output.Bytes()), text) }
	// Claude Code takes what was written last, and that begins a turn unless one is on.
	confirm := func(entry string) {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(string(output.Bytes())), "\n")
		var frame struct {
			Params struct {
				Content string
				Meta    map[string]string
			}
		}
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &frame); err != nil {
			t.Fatal(err)
		}
		block, _ := json.Marshal(fmt.Sprintf(`<channel source="c3" c3_attempt="%s" c3_delivery_id="%s">hello</channel>`, frame.Params.Meta["c3_attempt"], frame.Params.Meta["c3_delivery_id"]))
		appendRecord(t, path, entryAt(strings.Replace(entry, `"BLOCK"`, string(block), 1), time.Now()))
	}
	const (
		enqueued = `{"type":"queue-operation","operation":"enqueue","timestamp":"%s","content":"BLOCK"}`
		opened   = `{"type":"user","isMeta":true,"timestamp":"%s","origin":{"kind":"channel"},"message":{"role":"user","content":"BLOCK"}}`
	)
	pending := func() int {
		n, _ := b.Queue.Pending(queue.RouteKey{Channel: "telegram", ChatID: -100, TopicID: &topic})
		return n
	}

	tap("tap-one")
	tap("tap-two")
	submit(c3types.Inbound{MessageID: 9, Text: "typed words"})
	eventually(t, "the typed message comes at once", func() bool { return wrote("typed words") == 1 })
	confirm(enqueued)
	eventually(t, "only the taps are left", func() bool { return pending() == 2 })
	if wrote("tap-one")+wrote("tap-two") != 0 {
		t.Fatal("a tap went into the turn")
	}

	over := func() {
		a.turn.noteWrite(time.Time{}) // the grace after a write is over too
		appendRecord(t, path, entryAt(lastWord, time.Now())+entryAt(turnOver, time.Now().Add(-time.Second)))
	}
	over()
	eventually(t, "the first tap comes", func() bool { return wrote("tap-one") == 1 })
	confirm(opened)
	eventually(t, "one tap is left", func() bool { return pending() == 1 })
	time.Sleep(250 * time.Millisecond)
	if wrote("tap-two") != 0 {
		t.Fatal("the second tap went into the first one's turn")
	}
	over()
	eventually(t, "the second tap comes", func() bool { return wrote("tap-two") == 1 })
	confirm(opened)
	eventually(t, "nothing is left", func() bool { return pending() == 0 })
	if wrote("tap-one") != 1 || wrote("tap-two") != 1 {
		t.Fatal("a tap came twice")
	}
}

func eventually(t *testing.T, what string, is func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !is(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("never: %s", what)
		}
	}
}
