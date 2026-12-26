package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

// Nobody but the adapter can post an approval again, so it has to hear that the card isn't out. A question's does.
func TestAnApprovalThatCannotBeSentIsTold(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	fc.sendReplyErr = errors.New("telegram: SendMessage: connection setup to 1.2.3.4 failed: refused")
	b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"permission_request","request_id":"req","tool_name":"Bash","preview":"make","waits":true}`))
	if b.Perms.has("req") {
		t.Fatal("the approval is registered")
	}
	select {
	case raw := <-frames:
		if !strings.Contains(string(raw), ipc.PermissionUnsent) {
			t.Errorf("it hears %s", raw)
		}
	case <-time.After(300 * time.Millisecond):
		t.Error("the card was dropped and the adapter hears nothing")
	}
}

// A paired group becomes a guest group while a session has it (`pair group <id> --guests`, and the owner's tap).
func TestAQuestionNotForGuestsStaysOutOfAGroupThatBecameAGuestGroup(t *testing.T) {
	b, ch := guestBroker(t)
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	heard := make(chan []byte, 8)
	go func() {
		conn := ipc.NewConn(client)
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			heard <- append([]byte{}, raw...)
		}
	}()
	key := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281))
	stub := &Stub{CLI: "t3", PID: 1, CWD: "/work", ConnID: 1, Conn: ipc.NewConn(server)}
	b.Routes.Claim(key, stub)
	stub.AddRoute(key)
	askBrokerAboutGuests(t, b, ipc.GuestReq{Action: "group", ChatID: guestTestGroup})
	tapCard(t, b, ch, 0, guestTestOwner)
	if !b.Mappings().IsGuestGroup(guestTestGroup) {
		t.Fatal("no guest group")
	}
	before := len(ch.sendRepliesSnapshot())
	route := ipc.RouteID(key.Channel, key.ChatID, topicPointer(key))
	b.handleAskRegister(ipc.NewConn(server), stub, []byte(fmt.Sprintf(`{"ask_id":"a","question":"Raise the price to?","options":["95,000"],"waits":true,"not_for_guests":true,"only_route":%q}`, route)))
	if sent := ch.sendRepliesSnapshot()[before:]; len(sent) > 0 {
		t.Errorf("the guests read %q", sent[0].Text)
	}
	var answer struct {
		OK          bool   `json:"ok"`
		IsGuestChat bool   `json:"is_guest_chat"`
		OnlyRoute   string `json:"only_route"`
	}
	if err := json.Unmarshal(<-heard, &answer); err != nil || answer.OK || !answer.IsGuestChat || answer.OnlyRoute != route {
		t.Errorf("the adapter hears %+v (%v)", answer, err)
	}
}

// The adapter asks before it has heard that its session was moved.
func TestAQuestionForAnotherChatIsNotAsked(t *testing.T) {
	b, fc, stub, frames := waitingSession(t)
	for route, isAsked := range map[string]bool{ipc.RouteID("telegram", 43, nil): false, ipc.RouteID("telegram", 42, nil): true} {
		before := len(fc.sendRepliesSnapshot())
		b.handleAskRegister(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"ask_id":"a","question":"Which?","options":["A"],"only_route":"`+route+`"}`))
		raw := string(restartFrame(t, frames))
		if sent := len(fc.sendRepliesSnapshot()) - before; sent == 1 != isAsked || strings.Contains(raw, `"ok":true`) != isAsked || strings.Contains(raw, `"only_route":"`+route) == isAsked {
			t.Errorf("only in %s: %d sent, the adapter hears %s", route, sent, raw)
		}
	}
}

func TestAPromptWritesOutWhatTheChatWouldNotShow(t *testing.T) {
	for command, want := range map[string]string{
		"./check\u0333.sh\n\tls":              "./check⟦U+0333⟧.sh\n\tls",
		"a\u200bb\u202ec\x1b":                 "a⟦U+200B⟧b⟦U+202E⟧c⟦U+001B⟧",
		"echo வணக்கம் ⚠️":                     "echo வணக்கம் ⚠️",
		"a\ufe0f b\u00a0c\u2028d":             "a⟦U+FE0F⟧ b⟦U+00A0⟧c⟦U+2028⟧d",
		"+\ufe0f$\ufe0f~\ufe0f|\ufe0f=\ufe0f": "+⟦U+FE0F⟧$⟦U+FE0F⟧~⟦U+FE0F⟧|⟦U+FE0F⟧=⟦U+FE0F⟧",
		"⚠\ufe0f\ufe0f":                       "⚠\ufe0f⟦U+FE0F⟧",
	} {
		if got := permPromptText("Bash", command); got != "🔐 Permission: Bash\n\n"+want {
			t.Errorf("%+q is shown as %+q", command, got)
		}
	}
}
