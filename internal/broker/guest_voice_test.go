package broker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

func TestAQuotedVoiceNoteOrPhotoOfAGuestIsMarked(t *testing.T) {
	b, _ := guestBroker(t)
	in := messageFrom(guestTestGroup, guestTestOwner, 5, "yes, do this")
	in.ReplyTo = &c3types.ReplyContext{MessageID: 3, User: c3types.Sender{UserID: guestTestAsha}}
	got := b.markGuest(*in)
	if out := c3types.RenderQueuedInbound(&got); !strings.Contains(out, "[guest Asha] (no text)") {
		t.Fatalf("the quote does not say whose it is: %s", out)
	}
}

func TestTheTranscriptPostNamesTheGuest(t *testing.T) {
	b, ch := guestBroker(t)
	rc := &readbackRecorderChannel{fakeChannel: ch}
	registerReadbackChannel(b, rc)
	w := &RouteWorker{key: MakeRouteKey("telegram", guestTestGroup, nil), broker: b}
	w.echoReadback(messageFrom(guestTestGroup, guestTestAsha, 1, ""), "delete it all", "")
	w.echoReadback(messageFrom(guestTestGroup, guestTestOwner, 2, ""), "hello", "")
	posts := rc.waitReadbacks(t, 2)
	if posts[0].Transcript != "[guest Asha] delete it all" || posts[1].Transcript != "hello" {
		t.Fatalf("transcripts = %q, %q", posts[0].Transcript, posts[1].Transcript)
	}
}

func TestRetranscribeSaysWhoseVoiceNoteItWas(t *testing.T) {
	b, _ := guestBroker(t)
	const guestGroup = guestTestGroup - 1
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(guestGroup) })
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) { return "delete\nit all", nil })
	for i, sender := range []int64{guestTestAsha, guestTestOwner} {
		in := messageFrom(guestTestGroup, sender, int64(i+1), "")
		in.Attachments = []c3types.Attachment{{Kind: "voice", FileID: map[int64]string{guestTestAsha: "guests", guestTestOwner: "owners"}[sender]}}
		if got := b.Gate(in); got != GateAllow {
			t.Fatal(got)
		}
	}
	const unknown = "[C3 no longer knows who sent this voice note, and guests write here]\n> delete\n> it all"
	for _, c := range []struct {
		chat         int64
		fileID, want string
	}{
		{guestTestGroup, "guests", ashaMark + "> delete\n> it all"},
		{guestTestGroup, "owners", "delete\nit all"},
		{guestGroup, "from before a restart", unknown},
		{guestTestGroup, "from before a restart", "delete\nit all"},
	} {
		stub := &Stub{CLI: "claude"}
		key := MakeRouteKey("telegram", c.chat, nil)
		bindOutputRouteForTest(stub, &key)
		agentSide, brokerSide := newConnPair(t)
		raw, _ := json.Marshal(ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: "1", FileID: c.fileID})
		go b.handleRetranscribe(brokerSide, stub, raw)
		if resp := readRetranscribeResp(t, agentSide); resp.Text != c.want || resp.Err != "" {
			t.Errorf("%s in %d: %+v, want %q", c.fileID, c.chat, resp, c.want)
		}
	}
}

func TestAGuestsMessageIsMarkedInAnIntakePeek(t *testing.T) {
	clearFetchTestEnvironment(t)
	b, _ := guestBroker(t)
	key := MakeRouteKey("telegram", guestTestGroup, nil)
	s, _ := negotiatedHolder(t, b, key, 1)
	receiptHolder(s)
	s.setIntakeActiveForTest()
	if _, err := b.Queue.AppendTracked(queueRouteKey(key), messageFrom(guestTestGroup, guestTestAsha, 1, "hi")); err != nil {
		t.Fatal(err)
	}
	var resp ipc.FetchQueueResp
	if err := json.Unmarshal(intakeFetchWire(t, b, s, ipc.FetchQueueReq{ID: "q", All: true, Lease: json.RawMessage("true")}), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Messages) != 1 || resp.Messages[0].Text != ashaMark+"> hi" {
		t.Fatalf("messages = %+v", resp.Messages)
	}
}

// The mark counts towards the frame: a message that only fits without it goes
// out as the notice for one that is too large.
func TestAGuestsMessageIsMeasuredWithItsMark(t *testing.T) {
	clearFetchTestEnvironment(t)
	b, w, _, frames, ctx := negotiatedFixture(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) { *mf = *guestMappings() })
	in := messageFrom(w.key.ChatID, guestTestAsha, 1, "")
	bare, _ := json.Marshal(ipc.DeliverMsg{Op: ipc.OpDeliver, Token: strings.Repeat("T", 32), Transport: "channel", DeadlineMS: 15000, Inbound: *in})
	in.Text = strings.Repeat("x", ipc.MaxFrameSize-len(bare)-40)
	record, _ := json.Marshal(in)
	record = append(record[:len(record)-1], []byte(`,"_c3_queue_id":"big"}`+"\n")...)
	if err := os.WriteFile(filepath.Join(filepath.Dir(b.Queue.RetentionDir()), queueRouteKey(w.key).File()+".jsonl"), record, 0o600); err != nil {
		t.Fatal(err)
	}
	w.scheduleAttempt(ctx, false)
	if f := nextDeliver(t, frames); !strings.Contains(f.Inbound.Text, "could not be delivered") {
		t.Fatalf("delivered %d characters", len(f.Inbound.Text))
	}
}
