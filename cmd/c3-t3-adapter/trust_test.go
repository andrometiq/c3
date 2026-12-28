package main

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

// The agent and the owner's card are told that a chat has guests, the agent again once its context is empty.
func TestAChatWithGuestsIsAnnounced(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	connect := func(notice string) string {
		t.Helper()
		chat.set(func() { chat.notice = notice })
		card, err := adapter.attach(t.Context(), threadID, &ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram"})
		if err != nil {
			t.Fatal(err)
		}
		return card
	}
	const notice = "This is a guest chat."
	if card := connect(notice); !strings.Contains(card, notice) {
		t.Errorf("the card says %q", card)
	}
	for i, test := range []struct {
		text string
		want bool
	}{{"hello", true}, {"again", false}, {"/new start over", true}} {
		chat.push(message(int64(i+1), test.text))
		if text := waitForTexts(t, server, i+1)[i]; strings.Contains(text, notice) != test.want {
			t.Errorf("%q came as %q, want the notice: %v", test.text, text, test.want)
		}
		waitForEmptyQueue(t, chat)
	}
	if card := connect(""); strings.Contains(card, notice) {
		t.Errorf("without guests the card says %q", card)
	}
	chat.push(message(4, "just us"))
	defer func() { // the same chat again: the agent still has the rules
		waitForEmptyQueue(t, chat)
		connect("")
		chat.push(message(5, "and now?"))
		if text := waitForTexts(t, server, 5)[4]; strings.Contains(text, "CHANNEL CAPABILITIES") {
			t.Errorf("the rules came again: %q", text)
		}
	}()
	if text := waitForTexts(t, server, 4)[3]; strings.Contains(text, notice) || !strings.Contains(text, "CHANNEL CAPABILITIES") {
		t.Errorf("without guests the agent reads %q", text)
	}
}

func TestACallOfAnEndedRunProvesNothing(t *testing.T) {
	const call = `turn-item.updated {"id":"item:2","type":"dynamic_tool","runId":"run:100","status":"running","toolName":"c3_t3.reply","nativeItemRef":{"nativeId":"call:1"}}`
	for name, event := range map[string]string{"it was stopped": runIs("run:100", 100, "interrupted", "typed:1"), "the next one runs": runIs("run:101", 101, "running", "typed:2")} {
		t.Run(name, func(t *testing.T) {
			server, _, adapter := connectedChat(t)
			thread := toolsOf(t, adapter)
			server.tell(runIs("run:100", 100, "running", "typed:1"), call)
			if !thread.HasToolCall(t.Context(), "call:1", "reply") {
				t.Fatal("the call isn't seen while its run goes on")
			}
			server.tell(event)
			settle()
			if thread.HasToolCall(t.Context(), "call:1", "reply") {
				t.Error("the call still counts")
			}
		})
	}
}
