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

// The web server's keys have no name in front, and the boards' key no form at all.
func TestTheWebServersKeysAreRefused(t *testing.T) {
	home := newSecretHome(t)
	line, last := strings.Repeat("MadeUp0+/", 8)[:64], strings.Repeat("LastLine1", 5)[:44]
	board := "\x00\xffmade up, 32 bytes of any kind"
	for name, content := range map[string]string{
		"state/c3/web/server.key":            "-----BEGIN PRIVATE KEY-----\n" + line + "\n" + last + "\n-----END PRIVATE KEY-----\n",
		"state/c3/web/ca.key":                "-----BEGIN PRIVATE KEY-----\r\n" + strings.ReplaceAll(line, "M", "C") + "\r\n-----END PRIVATE KEY-----\r\n",
		"state/c3/web/boards/capability.key": board,
	} {
		if err := os.WriteFile(home.write(name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, text := range map[string]string{"a line": line, "the last line": last, "the other key": strings.ReplaceAll(line, "M", "C"), "the boards' key": board} {
		if refuseKeys("it is "+text+".") == nil {
			t.Errorf("%s passes", name)
		}
	}
	// A write that was cut off leaves only the first line, which is no key.
	if err := os.WriteFile(home.write("state/c3/web/.server.key-1"), []byte("-----BEGIN PRIVATE KEY-----\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := refuseKeys("-----BEGIN PRIVATE KEY-----\nand so on"); err != nil {
		t.Errorf("the first line alone: %v", err)
	}
	if err := refuseKeys("-----BEGIN PRIVATE KEY----- in server.key, " + line[:30] + " and x"); err != nil {
		t.Errorf("no key: %v", err)
	}
}

func TestTheSpeechKeysInEachForm(t *testing.T) {
	const tail = "-made-up-for-this-test"
	withKeys(t, "openrouter_api_key=lower"+tail+"\nexport A_KEY=\"sk#double"+tail+"\"\nB_TOKEN='sk#single"+tail+"'\nC_SECRET=plain"+tail+" # a remark of some length\n")
	for _, key := range []string{"lower", "sk#double", "sk#single", "plain"} {
		if refuseKeys("it is "+key+tail) == nil {
			t.Errorf("%s passes", key)
		}
	}
	if err := refuseKeys("a remark of some length"); err != nil {
		t.Errorf("a remark: %v", err)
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

const madeUpToken = "1234567890:AAmadeUpTokenForThisTestOnly0123456"

func withKeys(t *testing.T, speech string) secretHome {
	h := newSecretHome(t)
	if err := os.WriteFile(h.write("config/c3/mappings.json"), []byte(`{"schema_version":1,"channels":{"telegram":{"bot_token":"`+madeUpToken+`"}},"mappings":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(h.write("speech/in.env"), []byte(speech), 0o600); err != nil {
		t.Fatal(err)
	}
	return h
}

// An approval would show the whole call. One that waits is told in words by its adapter; the others get a notice.
func TestAnApprovalDoesNotShowC3sKeys(t *testing.T) {
	for name, waits := range map[string]string{"the host waits for it": `,"waits":true`, "a direct one": "", "a direct one with its input": `,"input":{},"folder":"/tmp/` + madeUpToken + `"`} {
		t.Run(name, func(t *testing.T) {
			b, fc, stub, frames := waitingSession(t)
			withKeys(t, "")
			b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"permission_request","request_id":"req","tool_name":"Bash","preview":"curl https://example.com/`+madeUpToken+`"`+waits+`}`))
			var texts []string
			for _, sent := range fc.sendRepliesSnapshot() {
				texts = append(texts, sent.Text)
			}
			if name == "the host waits for it" {
				if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) || len(texts) != 0 {
					t.Errorf("the adapter hears %s, the chat reads %q", raw, texts)
				}
			} else if len(texts) != 1 || strings.Contains(texts[0], "example.com") || strings.Contains(texts[0], madeUpToken) || !strings.Contains(texts[0], "own keys") {
				t.Errorf("the chat reads %q", texts)
			}
			if b.Perms.has("req") {
				t.Error("the approval is registered")
			}
		})
	}
}

func TestAnAutoModeCardDoesNotShowC3sKeys(t *testing.T) {
	for name, input := range map[string]string{"plain": madeUpToken, "written another way": strings.ReplaceAll(madeUpToken, "T", `\u0054`), "in the attachment": strings.Repeat("a", 5000) + madeUpToken} {
		t.Run(name, func(t *testing.T) {
			f := newAutoFixture(t)
			withKeys(t, "")
			req := f.req
			req.ToolInput = json.RawMessage(`{"command":"` + input + `"}`)
			r := f.open(t, req)
			f.b.sendAutoCard(r, req.ToolInput, req.Reason)
			if sent := len(f.ch.sent()); sent != 0 || f.state(r) != autoCancelled {
				t.Errorf("%d sent, and it is %v", sent, f.state(r))
			}
		})
	}
}

// Everything that a card shows counts.
func TestACardShowsNoKeyOutsideTheValues(t *testing.T) {
	for name, change := range map[string]func(*ipc.AutoDeniedReq){
		"a name in the input": func(req *ipc.AutoDeniedReq) {
			req.ToolInput = json.RawMessage(`{"` + strings.ReplaceAll(madeUpToken, "T", `\u0054`) + `":1}`)
		},
		"the tool":   func(req *ipc.AutoDeniedReq) { req.ToolName = "mcp__x__" + madeUpToken },
		"the folder": func(req *ipc.AutoDeniedReq) { req.CWD = "/work/" + madeUpToken },
	} {
		t.Run(name, func(t *testing.T) {
			f := newAutoFixture(t)
			withKeys(t, "")
			req := f.req
			change(&req)
			r := f.open(t, req)
			f.b.sendAutoCard(r, req.ToolInput, req.Reason)
			if sent := len(f.ch.sent()); sent != 0 || f.state(r) != autoCancelled {
				t.Errorf("%d sent, and it is %v", sent, f.state(r))
			}
		})
	}
	t.Run("the folder of an approval in a guest chat", func(t *testing.T) {
		b, fc, stub, frames := waitingSession(t)
		withKeys(t, "")
		stub.CWD = "/work/" + madeUpToken
		b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"op":"permission_request","request_id":"req","tool_name":"Bash","preview":"ls","waits":true}`))
		if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) || len(fc.sendRepliesSnapshot()) != 0 {
			t.Errorf("the adapter hears %s", raw)
		}
	})
}

// Values beside the keys that an honest message may hold.
func TestHonestTextsBesideTheKeysGoOut(t *testing.T) {
	for name, c := range map[string]struct{ line, text string }{
		"a path":            {"MY_ENGINE_KEY_FILE=/home/me/engine/key.json", "I wrote /home/me/engine/key.json"},
		"a word list":       {"MY_ENGINE_KEYTERMS=Lighthouse,Harbour,Compass", "Terms: Lighthouse,Harbour,Compass"},
		"a comment":         {"# OPENROUTER_API_KEY=sk-or-your-key-goes-here", "sk-or-your-key-goes-here"},
		"short":             {"X_KEY=abc", "abc"},
		"the bot's id":      {"", "The bot is 1234567890"},
		"a chain":           {"C3_STT_CHAIN=sarvam-saaras-v3,elevenlabs-scribe-v2", "sarvam-saaras-v3,elevenlabs-scribe-v2"},
		"the variable only": {"OPENROUTER_API_KEY=", "OPENROUTER_API_KEY= is empty"},
	} {
		t.Run(name, func(t *testing.T) {
			withKeys(t, c.line+"\n")
			ch := &textKeyChannel{}
			if _, err := dispatchTool(ch, RouteKey{Channel: "telegram", ChatID: -100}, "reply", map[string]any{"text": c.text}); err != nil {
				t.Errorf("refused: %v", err)
			}
		})
	}
}

// attach doesn't go through dispatchTool.
func TestATopicIsNotNamedWithAKey(t *testing.T) {
	b, ch := guestBroker(t)
	withKeys(t, "")
	agent, broker := net.Pipe()
	t.Cleanup(func() { _ = agent.Close(); _ = broker.Close() })
	stub := b.Stubs.Register("claude", 4242, "/work", ipc.NewConn(broker))
	go func() {
		buf := make([]byte, 1<<16)
		for {
			if _, err := agent.Read(buf); err != nil {
				return
			}
		}
	}()
	b.createAndClaim(ipc.NewConn(broker), stub, "telegram", "main", guestTestGroup, madeUpToken, "/work", false, false, false)
	if len(ch.createCalls) != 0 {
		t.Errorf("a topic named with the bot token was made")
	}
}
