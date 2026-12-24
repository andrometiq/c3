package broker

import (
	"encoding/json"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

type textKeyChannel struct {
	mediaReplyChannel
	edited []string
}

func (c *textKeyChannel) Capabilities() c3types.Capabilities {
	caps := c.mediaReplyChannel.Capabilities()
	caps.Polls, caps.InlineKeyboards = true, true
	return caps
}

func (c *textKeyChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	c.edited = append(c.edited, args.Text)
	return &c3types.EditResult{}, nil
}

// Only a call that names no key goes out.
func TestC3sKeysDontGoOutAsText(t *testing.T) {
	const botToken, sttKey, t3Key = "1234567890:AAmadeUpTokenForThisTestOnly0123456", "sk-or-made-up-for-this-test", "made.up-key-to-t3-for-this-test"
	h := newSecretHome(t)
	config := h.write("config/c3/mappings.json")
	if err := os.WriteFile(config, []byte(`{"schema_version":1,"channels":{"telegram":{"bot_token":"`+botToken+`"}},"mappings":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(h.write("speech/in.env"), []byte("OPENROUTER_API_KEY="+sttKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(h.write("state/c3/t3/token.json"), []byte(`{"Token":"`+t3Key+`","SessionID":"s"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	picture := map[string]any{"kind": "photo", "url": "https://example.com/x.png"}
	for name, call := range map[string]struct {
		tool string
		args map[string]any
	}{
		"the file itself":             {"reply", map[string]any{"text": "here", "media": []any{map[string]any{"kind": "file", "path": config}}}},
		"reply, bot token":            {"reply", map[string]any{"text": "It says bot_token: " + botToken}},
		"reply, speech key":           {"reply", map[string]any{"text": "OPENROUTER_API_KEY=" + sttKey}},
		"reply, without the bot's id": {"reply", map[string]any{"text": "It starts with " + botToken[11:]}},
		"reply, key to T3":            {"reply", map[string]any{"text": t3Key}},
		"a poll's option":             {"poll", map[string]any{"question": "Which?", "options": []any{"a", botToken}}},
		"a caption":                   {"reply", map[string]any{"text": "", "media": []any{map[string]any{"kind": "photo", "url": "https://example.com/x.png", "caption": botToken}}}},
		"a link's address":            {"reply", map[string]any{"text": "x", "media": []any{map[string]any{"kind": "photo", "url": "https://example.com/?" + botToken}}}},
		"a button":                    {"reply", map[string]any{"text": "x", "media": []any{picture}, "buttons": []any{[]any{map[string]any{"text": botToken, "data": "x"}}}}},
		"edit_message":                {"edit_message", map[string]any{"message_id": 5, "text": botToken}},
		"a poll's question":           {"poll", map[string]any{"question": botToken, "options": []any{"a", "b"}}},
	} {
		t.Run(name, func(t *testing.T) {
			ch := &textKeyChannel{}
			_, err := dispatchTool(ch, RouteKey{Channel: "telegram", ChatID: -100}, call.tool, call.args)
			if sent := len(ch.sentSnapshot()) + len(ch.edited); err == nil && sent > 0 {
				t.Errorf("C3 sent its own key to the chat")
			} else if err != nil && !strings.Contains(err.Error(), "own keys") {
				t.Errorf("refused, but for another reason: %v", err)
			}
		})
	}
	ch := &textKeyChannel{}
	if _, err := dispatchTool(ch, RouteKey{Channel: "telegram", ChatID: -100}, "reply", map[string]any{"text": "OPENROUTER_API_KEY is set, and bot 1234567890 works"}); err != nil || len(ch.sentSnapshot()) != 1 {
		t.Errorf("a harmless text: %v", err)
	}
}

func TestAnAskDoesNotShowC3sKeys(t *testing.T) {
	const botToken = "1234567890:AAmadeUpTokenForThisTestOnly0123456"
	for name, req := range map[string]ipc.AskRegisterReq{
		"question": {Question: "Is it " + botToken + "?", Options: []string{"Yes", "No"}},
		"option":   {Question: "Which?", Options: []string{"a", botToken}},
	} {
		t.Run(name, func(t *testing.T) {
			b, ch := guestBroker(t)
			if err := os.WriteFile(newSecretHome(t).write("config/c3/mappings.json"), []byte(`{"channels":{"telegram":{"bot_token":"`+botToken+`"}}}`), 0o600); err != nil {
				t.Fatal(err)
			}
			agent, broker := net.Pipe()
			t.Cleanup(func() { _ = agent.Close(); _ = broker.Close() })
			stub := b.Stubs.Register("claude", 4242, "/work", ipc.NewConn(broker))
			key := MakeRouteKey("telegram", guestTestOwner, nil)
			if _, isClaimed := b.Routes.Claim(key, stub); !isClaimed {
				t.Fatal("no route")
			}
			bindOutputRouteForTest(stub, &key)
			req.Op, req.AskID = ipc.OpAskRegister, "ask00001"
			raw, _ := json.Marshal(req)
			go b.handleAskRegister(ipc.NewConn(broker), stub, raw)
			_ = agent.SetReadDeadline(time.Now().Add(5 * time.Second))
			frame, err := ipc.NewConn(agent).ReadFrame()
			if err != nil || !strings.Contains(string(frame), "own keys") || len(ch.sendRepliesSnapshot()) != 0 || b.Asks.has(req.AskID) {
				t.Errorf("%s, %v; %d sent", frame, err, len(ch.sendRepliesSnapshot()))
			}
		})
	}
}
