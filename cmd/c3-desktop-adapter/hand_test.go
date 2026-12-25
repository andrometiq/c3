package main

import (
	"context"
	"encoding/json"
	"net"
	"os/exec"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// The panel hands Claude what it showed while the queue lives on: exactly those
// messages may leave it, over all routes, and none that is no longer as shown.
func TestHandedMessagesAreExactlyTheShownOnes(t *testing.T) {
	topic := ipc.RouteRef{Channel: "telegram", ChatID: -100, Name: "c3"}
	web := ipc.RouteRef{Channel: "web", ChatID: 42, Name: "web"}
	for _, test := range []struct {
		name         string
		shown, meets []string // the queue then, and when the take comes; "id text", web's with a w
		left         []string
		says         string // to the panel
		dropped      string // the row whose route drops the take
		failed       bool
		older        bool
	}{
		{name: "nothing else came", shown: []string{"1 one", "w2 two"}, meets: []string{"1 one", "w2 two"}},
		{name: "more came on the first route", shown: []string{"1 one", "w2 two"}, meets: []string{"1 one", "3 three", "w2 two"}, left: []string{"3 three"}},
		{name: "one got its words", shown: []string{"1 voice", "2 two"}, meets: []string{"1 voice, with its words", "2 two"}, left: []string{"1 voice, with its words"}, says: "1 of the handed messages changed"},
		{name: "Claude fetched some itself", shown: []string{"1 one", "2 two"}, meets: []string{"2 two", "3 three"}, left: []string{"3 three"}},
		{name: "one route dropped the take", shown: []string{"1 one", "w2 two"}, meets: []string{"1 one", "w2 two"}, left: []string{"w2 two"}, dropped: "w2 two", says: "1 of the 2 handed messages", failed: true},
		{name: "older broker", shown: []string{"1 one", "w2 two"}, meets: []string{"1 one", "3 three", "w2 two"}, left: []string{"1 one", "3 three", "w2 two"}, says: "nothing was taken", failed: true, older: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := newAdapter()
			client, peer := net.Pipe()
			t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
			a.Conn = ipc.NewConn(client)
			a.SetRouteState([]ipc.RouteRef{topic, web}, &topic)
			queue := test.shown
			member := func(row string) ipc.FetchReceiptMember {
				id, _, _ := strings.Cut(row, " ")
				return ipc.FetchReceiptMember{RecordID: id, Revision: row}
			}
			go func() {
				conn := ipc.NewConn(peer)
				for {
					raw, err := conn.ReadFrame()
					if err != nil {
						return
					}
					if op, _ := ipc.PeekOp(raw); op == ipc.OpFetchTake {
						var take ipc.FetchTakeMsg
						_ = json.Unmarshal(raw, &take)
						queue = slices.DeleteFunc(slices.Clone(queue), func(row string) bool { return row != test.dropped && slices.Contains(take.Members, member(row)) })
						continue
					}
					var req ipc.FetchQueueReq
					_ = json.Unmarshal(raw, &req)
					n := len(queue)
					if !req.All {
						n = min(n, req.Limit)
					}
					resp := ipc.FetchQueueResp{Op: ipc.OpFetchQueueResult, ID: req.ID, Remaining: len(queue) - n}
					for _, row := range queue[:n] {
						route := topic
						if row[0] == 'w' {
							route = web
						}
						resp.Messages = append(resp.Messages, c3types.Inbound{Channel: route.Channel, ChatID: route.ChatID, Text: row})
						if req.Identities && !test.older {
							resp.Members = append(resp.Members, member(row))
						}
					}
					if req.Ack {
						queue = queue[n:]
					}
					answer, _ := json.Marshal(resp)
					a.DispatchFetchQueueResult(answer)
				}
			}()
			call := func(tool func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error), args map[string]any) (string, bool) {
				t.Helper()
				raw, _ := json.Marshal(args)
				result, err := tool(context.Background(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: raw}})
				if err != nil {
					t.Fatal(err)
				}
				return adaptertest.ResultText(t, result), result.IsError
			}

			shown, _ := call(a.toolFetchQueue, map[string]any{"ack": false})
			queue = test.meets
			if text, failed := call(a.toolTakeHanded, map[string]any{"text": "an older look"}); !failed || len(queue) != len(test.meets) {
				t.Fatalf("take of another text = %q, left %q, want a refusal", text, queue)
			}
			text, failed := call(a.toolTakeHanded, map[string]any{"text": shown})
			if failed != test.failed || !strings.Contains(text, test.says) || (text == "") != (test.says == "") {
				t.Fatalf("take says %q (error %v), want %q (error %v)", text, failed, test.says, test.failed)
			}
			if !slices.Equal(queue, test.left) {
				t.Fatalf("left in the queue: %q, want %q", queue, test.left)
			}
		})
	}
}

func TestPanelTakesTheTextItHanded(t *testing.T) {
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	start, end := strings.Index(inboxHTML, "  function handToClaude("), strings.Index(inboxHTML, "  // handFailed records")
	if start < 0 || end < start {
		t.Fatal("handToClaude not found in the panel")
	}
	script := `
let handing, owned, autoFailStreak, elHand, elStatus, elAuto, elAttachHint, calls, answers;
const HAND_PREFIX = "New: ";
const extractText = (r) => r.text, shouldHand = (text) => text !== "";
const updateControls = () => {}, loadQueue = () => {}, reportSize = () => {}, handFailed = () => calls.push("failed");
const request = (method, params) => { calls.push(JSON.stringify(params.arguments || params.content[0].text)); return answers.shift(); };
` + inboxHTML[start:end] + `
const run = async (...given) => {
  handing = false; owned = true; calls = []; answers = given;
  elHand = {}; elStatus = {}; elAuto = { checked: true }; elAttachHint = { hidden: true };
  handToClaude(true);
  while (handing) await new Promise((done) => setTimeout(done, 1));
  return JSON.stringify([calls, elAuto.checked, elAttachHint.hidden]);
};
const look = '{"ack":false}', message = '"New: two messages"', take = '{"text":"two messages"}';
const shown = { text: "two messages" };
const expect = (name, got, want) => { if (got !== JSON.stringify(want)) { console.error(name + ": " + got); process.exitCode = 1; } };
(async () => {
  expect("taken", await run(Promise.resolve(shown), Promise.resolve({}), Promise.resolve({ text: "" })), [[look, message, take], true, true]);
  expect("one changed", await run(Promise.resolve(shown), Promise.resolve({}), Promise.resolve({ text: "1 changed" })), [[look, message, take], true, false]);
  expect("take refused", await run(Promise.resolve(shown), Promise.resolve({}), Promise.resolve({ isError: true, text: "no" })), [[look, message, take], false, false]);
  expect("take failed", await run(Promise.resolve(shown), Promise.resolve({}), Promise.reject(new Error("gone"))), [[look, message, take], false, false]);
  expect("Claude refused", await run(Promise.resolve(shown), Promise.reject(new Error("busy"))), [[look, message, "failed"], true, true]);
})();
`
	if output, err := exec.Command(node, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, output)
	}
}
