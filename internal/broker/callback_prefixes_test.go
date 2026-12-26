package broker

import (
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// TestBrokerCardButtonsRecognisedByTelegram checks that every kind of card the
// broker builds produces button data Telegram recognises as broker-owned (with
// deferred ack where expected), keeps its exact wire prefix, and is refused if
// an agent tries to author the same button itself.
func TestBrokerCardButtonsRecognisedByTelegram(t *testing.T) {
	f := newAutoFixture(t)
	r := f.open(t, f.req)
	f.b.sendAutoCard(r, f.req.ToolInput, f.req.Reason)
	autoCards := f.ch.cards()
	if len(autoCards) != 1 {
		t.Fatalf("sendAutoCard posted %d cards, want 1", len(autoCards))
	}

	// Enable owner chat on the same broker to build an owner card (used for
	// guest/operator pairing and board handovers).
	mf := f.b.Mappings().Clone()
	tg := mf.Channels["telegram"]
	tg.MasterUserID = testOperatorUID
	mf.Channels["telegram"] = tg
	f.b.SetMappings(mf)
	f.ch.replyReturnID = 900
	if err := f.b.postOwnerCard("guest test", "Allow?", "", func() string { return "ok" }); err != nil {
		t.Fatalf("postOwnerCard: %v", err)
	}
	f.ch.mu.Lock()
	var ownerButtons [][]c3types.Button
	if len(f.ch.replyCalls) == 1 {
		ownerButtons = f.ch.replyCalls[0].Buttons
	}
	f.ch.mu.Unlock()

	_, t3StartButtons := (&t3Card{folders: []string{"/work"}, canSwitch: true, canTrust: true}).view("card1", t3ViewStart, time.Now())
	_, t3NewsButtons := (&t3Card{isNews: true, news: "done", threads: []ipc.T3Thread{{ID: "t1"}}}).view("card2", "", time.Now())

	f.b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddAllowedGroup(-100) })
	_, moveButtons := f.b.moveList()

	cards := []struct {
		name         string
		wantPrefix   string
		wantDeferred bool
		buttons      [][]c3types.Button
	}{
		{"perm", "perm:", true, permKeyboard("abcde")},
		{"auto", "c3:auto:", true, autoCards[0].args.Buttons},
		{"owner", "c3:guest:", true, ownerButtons},
		{"t3-start", "c3:t3:", true, t3StartButtons},
		{"t3-news", "c3:t3:", true, t3NewsButtons},
		{"watch", "c3:watch:", true, [][]c3types.Button{(&watch{ID: 1}).button("Stop", watchStop, true), (&watch{ID: 1}).button("Go on", watchGo, false)}},
		{"move", "c3:move:", true, moveButtons},
		{"owner-ask", "c3:ask:", true, askKeyboardFor(&pendingAsk{askID: "AAAAAAAA", options: []string{"Yes"}, multi: true, allowSkip: true, forOwner: true})},
		{"ask", "ask:", false, askKeyboardFor(&pendingAsk{askID: "AAAAAAAA", options: []string{"Yes"}, multi: true, allowSkip: true})},
	}

	for _, card := range cards {
		if len(card.buttons) == 0 {
			t.Fatalf("%s: produced no buttons", card.name)
		}
		for _, row := range card.buttons {
			for _, btn := range row {
				if !strings.HasPrefix(btn.Data, card.wantPrefix) {
					t.Errorf("%s button %q: data %q does not start with %q", card.name, btn.Text, btn.Data, card.wantPrefix)
				}
				if got := telegram.IsDeferredCallback(btn.Data); got != card.wantDeferred {
					t.Errorf("%s button %q (%q): IsDeferredCallback = %v, want %v", card.name, btn.Text, btn.Data, got, card.wantDeferred)
				}
				if !telegram.IsBrokerCallback(btn.Data) {
					t.Errorf("%s button %q (%q): IsBrokerCallback = false, want true", card.name, btn.Text, btn.Data)
				}
				if _, err := buttonsFromArgs(hardeningButtonArgs(btn.Data)); err == nil {
					t.Errorf("%s button %q (%q): agent-authored button with C3 prefix was accepted", card.name, btn.Text, btn.Data)
				}
			}
		}
	}

	// Control: an ordinary agent button is not claimed by Telegram and passes outbound validation.
	if telegram.IsDeferredCallback("choice:a") || telegram.IsBrokerCallback("choice:a") {
		t.Fatal("ordinary agent callback data was recognised as broker-owned")
	}
	if _, err := buttonsFromArgs(hardeningButtonArgs("choice:a")); err != nil {
		t.Fatalf("ordinary agent callback data refused: %v", err)
	}
}
