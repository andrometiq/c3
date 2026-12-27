package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

func TestT3NewsOfOtherThreads(t *testing.T) {
	const another = guestTestOwner + 1 // an operator, but not the owner
	b, ch := t3Broker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddAllowedUser(another)
		telegram := mf.Channels["telegram"]
		telegram.DMChatID = guestTestOwner
		mf.Channels["telegram"] = telegram
	})
	requests, taken := make(chan ipc.T3Request, 10), make(chan string, 10)
	conn := standInRun(t, b, func(req ipc.T3Request) ipc.T3Answer {
		if req.Op == ipc.OpT3NewsTaken {
			taken <- req.ID
		} else {
			requests <- req
		}
		return twoT3Threads(req)
	})
	tell := func(id string) (said []c3types.ReplyArgs) {
		t.Helper()
		before := len(ch.sendRepliesSnapshot())
		thread := ipc.T3Thread{ID: "thread:7", Title: "Fix the login", Folder: "/work/shop", State: "waiting for your approval", NeedsUser: true}
		if err := conn.WriteJSON(ipc.T3News{Op: ipc.OpT3News, ID: id, Thread: thread}); err != nil {
			t.Fatal(err)
		}
		if got := <-taken; got != id {
			t.Errorf("%q was taken, not %q", got, id)
		}
		return ch.sendRepliesSnapshot()[before:]
	}
	if said := tell("one"); len(said) != 0 {
		t.Errorf("it is off, and the owner got %+v", said)
	}

	card := sendT3(t, b, ch)
	tapT3(b, card, "tell", another, 900)
	if b.Mappings().T3.TellOfOthers {
		t.Error("another operator switched it")
	}
	tapT3(b, card, "tell", guestTestOwner, 900)
	if edits := ch.editCallsSnapshot(); !strings.HasSuffix(edits[len(edits)-1].Text, "\n\nC3 writes to your private chat when another thread waits for you, fails or hits a limit.") ||
		!strings.HasSuffix(t3Labels(edits[len(edits)-1].Buttons), "|🔕 Stop telling me about other threads =hush|🔓 Every thread in this group keeps full access =keep") {
		t.Errorf("switched on: %+v", edits[len(edits)-1])
	}
	path, _ := mappings.DefaultPath()
	var saved mappings.MappingsFile
	if data, err := os.ReadFile(path); err != nil || json.Unmarshal(data, &saved) != nil || !saved.T3.TellOfOthers {
		t.Errorf("not saved: %v", err)
	}

	said := tell("two")
	if len(said) != 1 || said[0].ChatID != guestTestOwner || said[0].TopicID != nil || said[0].Text != "🔔 Fix the login · shop · waiting for your approval" || t3Labels(said[0].Buttons) != "Connect it here =0" {
		t.Fatalf("the owner got %+v", said)
	}
	tell("three") // its card doesn't replace the first
	card = sendT3(t, b, ch)
	for range len(requests) {
		<-requests
	}
	topic := t3TestTopic // it got one since the news
	topic.TopicID++
	b.Routes.Claim(topic, &Stub{CLI: "t3", PID: os.Getpid(), ConnID: 71, Thread: "thread:7"})
	tapT3(b, said[0], "0", guestTestOwner, 900)
	edits := ch.editCallsSnapshot()
	if shown := edits[len(edits)-1]; shown.Text != fmt.Sprintf("%s\n\nThe thread is now in “topic-%d”, and leaves that chat if you connect it here.", said[0].Text, topic.TopicID) || t3Labels(shown.Buttons) != "Connect it here =0" {
		t.Errorf("the thread has a chat, and the card says %+v", shown)
	}
	if len(requests) != 0 {
		t.Errorf("connected without a warning: %+v", <-requests)
	}
	tapT3(b, said[0], "0", guestTestOwner, 900)
	if req := <-requests; req.Action != ipc.T3Connect || req.ThreadID != "thread:7" || req.Attach.Target != "dm" {
		t.Errorf("the tap asks for %+v", req)
	}
	waitUntil(t, "the result", func() bool { return strings.Contains(lastEdit(ch), "✅ Connected to “Fix the login · shop”.") })

	b.Routes.Claim(MakeRouteKey("telegram", guestTestOwner, nil), &Stub{CLI: "codex", PID: os.Getpid(), ConnID: 73})
	if said := tell("four"); len(said) != 1 || !strings.HasSuffix(said[0].Text, "\n\nCodex has this chat now, and loses it if you connect the thread.") {
		t.Errorf("the chat has a session: %+v", said)
	}
	tapT3(b, card, "hush", guestTestOwner, 900)
	if b.Mappings().T3.TellOfOthers {
		t.Error("it is still on")
	}
}
