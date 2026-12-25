package broker

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

func lookOverIPC(t *testing.T, b *Broker, stub *Stub) ipc.FetchQueueResp {
	t.Helper()
	resp, ok := fetchOverIPC(t, b, stub, ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: "look", All: true, Identities: true})
	if !ok || resp.Err != "" || len(resp.Members) != len(resp.Messages) || resp.LeaseToken != "" {
		t.Fatalf("look = %+v (answered %v), want an identity for each message", resp, ok)
	}
	return resp
}

// take sends the identities and returns the texts that wait after it.
func take(t *testing.T, b *Broker, stub *Stub, members []ipc.FetchReceiptMember, routes ...queue.RouteKey) []string {
	t.Helper()
	raw, _ := json.Marshal(ipc.FetchTakeMsg{Op: ipc.OpFetchTake, Members: members})
	b.handleFetchTake(stub, raw)
	var left []string
	for _, route := range routes {
		key := MakeRouteKey(route.Channel, route.ChatID, route.TopicID)
		if _, err := b.fetchHeldRoute(stub, key, ipc.FetchQueueReq{ID: "barrier"}, 0, 0); err != nil {
			t.Fatal(err)
		}
		waiting, err := b.Queue.Peek(route, -1)
		if err != nil {
			t.Fatal(err)
		}
		for _, in := range waiting {
			left = append(left, in.Text)
		}
	}
	return left
}

func TestFetchTakeRemovesExactlyWhatWasShown(t *testing.T) {
	b, stub, topic, dir, _ := budgetFixture(t, -100, 281)
	second, foreign := queue.RouteKey{Channel: "telegram", ChatID: -200}, queue.RouteKey{Channel: "telegram", ChatID: -300}
	claimConfirmed(t, b, stub, MakeRouteKey(second.Channel, second.ChatID, nil))
	other := &Stub{CLI: "codex", PID: stub.PID, ConnID: 8, Conn: "live"}
	claimConfirmed(t, b, other, MakeRouteKey(foreign.Channel, foreign.ChatID, nil))
	add := func(route queue.RouteKey, id int64, text string, voice ...string) string {
		t.Helper()
		recordID, err := b.Queue.AppendTracked(route, &c3types.Inbound{Channel: route.Channel, ChatID: route.ChatID, TopicID: route.TopicID, MessageID: id, Text: text, Timestamp: time.Now()}, voice...)
		if err != nil {
			t.Fatal(err)
		}
		return recordID
	}
	seedRawRecord(t, dir, topic, c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: topic.TopicID, MessageID: 1, Text: "from before identities"})
	voice := add(topic, 2, "voice", "file")
	add(topic, 3, "after the voice")
	add(second, 1, "on the second route")
	add(foreign, 1, "of another session")

	shown := lookOverIPC(t, b, stub)
	if len(shown.Messages) != 4 || shown.Remaining != 0 {
		t.Fatalf("look = %+v, want the four messages of both routes", shown)
	}
	if again := lookOverIPC(t, b, stub); !slices.Equal(again.Members, shown.Members) {
		t.Fatalf("a look changed the queue: %+v, then %+v", shown.Members, again.Members)
	}

	add(topic, 4, "came meanwhile")
	if _, _, err := b.Queue.ResolveVoiceText(topic, voice, "file", "voice, with its words"); err != nil {
		t.Fatal(err)
	}
	members := append(shown.Members, lookOverIPC(t, b, other).Members...) // which another session holds
	want := []string{"voice, with its words", "came meanwhile", "of another session"}
	for range 2 { // what is gone is no error
		if left := take(t, b, stub, members, topic, second, foreign); !slices.Equal(left, want) {
			t.Fatalf("left %q, want %q", left, want)
		}
	}
	if !trashHolds(t, dir, "after the voice") {
		t.Error("a taken message is not in .trash")
	}

	members = lookOverIPC(t, b, stub).Members
	b.Routes.Release(MakeRouteKey("telegram", -100, topic.TopicID), stub.ConnID)
	stub.RemoveRoute(MakeRouteKey("telegram", -100, topic.TopicID))
	if left := take(t, b, stub, members, second); len(left) != 0 {
		t.Fatalf("left on the second route: %q", left)
	}
	if left, _ := b.Queue.Pending(topic); left != 2 {
		t.Fatalf("%d messages wait on the route given up, want both", left)
	}
}

func TestFetchTakeMovesAnOversizeMessageAsideOnlyOnceShown(t *testing.T) {
	b, stub, route, dir, fc := budgetFixture(t, -100, 281)
	const mark = "OVERSIZE-BODY"
	seedQueue(t, b, route, 1, 1, 8)
	seedRawRecord(t, dir, route, c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: route.TopicID, MessageID: 2, Text: mark + strings.Repeat("y", 5<<20)})
	seedQueue(t, b, route, 3, 1, 8)

	shown := lookOverIPC(t, b, stub)
	if len(shown.Messages) != 3 || shown.Messages[1].MessageID != 2 || strings.Contains(shown.Messages[1].Text, mark) {
		t.Fatalf("look has %d messages, want a notice in the place of the second of three", len(shown.Messages))
	}
	if notice := shown.Messages[1].Text; strings.Contains(notice, "has been moved") || !strings.Contains(notice, "a peek leaves both") {
		t.Fatalf("a look moves nothing, but its notice says: %s", notice)
	}
	if left, _ := b.Queue.Pending(route); left != 3 || trashHolds(t, dir, mark) || len(fc.sendRepliesSnapshot()) != 0 {
		t.Fatalf("%d messages wait after a look, want all three where they were and no word to the chat", left)
	}
	if left := take(t, b, stub, shown.Members, route); len(left) != 0 {
		t.Fatalf("%d messages left", len(left))
	}
	if !trashHolds(t, dir, mark) {
		t.Error("the original is not in .trash")
	}
	waitForFetchReplyWhere(t, fc, "word to the chat", func(r c3types.ReplyArgs) bool { return strings.Contains(r.Text, "too large") })
}

func TestFetchWithIdentitiesFitsItsFrame(t *testing.T) {
	b, stub, route, dir, _ := budgetFixture(t, -100, 281)
	const count = 4_000 // together the identities weigh a tenth of the frame
	for i := range count {
		seedRawRecord(t, dir, route, c3types.Inbound{Channel: "telegram", ChatID: -100, TopicID: route.TopicID, MessageID: int64(i + 1), Text: strings.Repeat("x", 1000)})
	}
	shown := lookOverIPC(t, b, stub)
	if len(shown.Messages) == 0 || len(shown.Messages)+shown.Remaining != count {
		t.Fatalf("%d messages and %d remaining, want %d together", len(shown.Messages), shown.Remaining, count)
	}
	if size := frameSize(t, shown); size > ipc.MaxFrameSize || size < ipc.MaxFrameSize*8/10 {
		t.Fatalf("frame of %d bytes, want a nearly full one of at most %d", size, ipc.MaxFrameSize)
	}
}
