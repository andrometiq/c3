package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// firstVersion puts a file into a folder that C3 wrote when a thread's one chat had no state of its own.
func firstVersion(t *testing.T, folder string) (path string, data []byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "threads-1.json"))
	path = filepath.Join(folder, "threads.json")
	if err := errors.Join(err, os.WriteFile(path, data, 0o600)); err != nil {
		t.Fatal(err)
	}
	return path, data
}

func TestAFileOfTheFirstVersionLosesNothing(t *testing.T) {
	folder := t.TempDir()
	path, old := firstVersion(t, folder)
	if err := os.WriteFile(path+".tmp", []byte(`{"Version":2,"Thr`), 0o600); err != nil { // C3 ended as it wrote the new one
		t.Fatal(err)
	}
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	if data, _ := os.ReadFile(path); !bytes.Equal(data, old) {
		t.Error("the old file changed before the new one was whole")
	}
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	var before map[string]map[string]any
	var after struct {
		Version int
		Threads map[string]map[string]any
	}
	data, _ := os.ReadFile(path)
	if err := errors.Join(json.Unmarshal(old, &before), json.Unmarshal(data, &after)); err != nil || after.Version != 3 || len(after.Threads) != len(before) {
		t.Fatalf("%v: version %d, %d threads", err, after.Version, len(after.Threads))
	}
	for id, fields := range before {
		thread := after.Threads[id]
		chats, _ := thread["Chats"].([]any)
		if isLoose := fields["IsLoose"].(bool); isLoose != (len(chats) == 0) || len(chats) > 1 {
			t.Fatalf("%s has %d chats", id, len(chats))
		} else if isLoose {
			continue
		}
		delete(fields, "IsLoose")
		if trying, isTrying := fields["Trying"].(map[string]any); isTrying && fields["IsFresh"] == true {
			trying["IsFresh"] = true // else the context would be emptied for the next one too
		}
		chat := chats[0].(map[string]any)
		fields["Route"] = fields["Chat"]
		delete(fields, "Chat")
		for name, want := range fields {
			onThread, isThreads := thread[name]
			got, isChats := chat[name]
			if isThreads {
				got = onThread
			}
			if isThreads == isChats || !reflect.DeepEqual(got, want) {
				t.Errorf("%s: %s is %v, was %v; the thread's: %v, the chat's: %v", id, name, got, want, isThreads, isChats)
			}
			if isThreads && slices.Contains([]string{"Outbox", "Pending", "Answers", "Closed", "HasGuests"}, name) {
				t.Errorf("%s isn't the chat's", name)
			}
		}
	}
	if closed := store.thread(threadID).chat().Closed; !slices.Equal(closed, []string{"request:refused", "item:blocked", "0123456789abcdef01234567"}) {
		t.Errorf("closed: %q", closed)
	}
	if again, err := openStore(folder); err != nil || !reflect.DeepEqual(again.threads, store.threads) {
		t.Errorf("read again: %+v, %v", again, err)
	}
}

func TestTheWorkGoesOnFromAFileOfTheFirstVersion(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	firstVersion(t, folder)
	pending := messagePrefix + "119dad9e893ce88c748184a8.dcb47033"
	server.runs, server.forgotten = 3, 50
	server.tell(runIs("run:2", 2, "running", "typed:2"), `message.updated {"id":"typed:2","runId":"run:2","createdBy":"user"}`,
		`turn-item.updated {"id":"item:1","type":"user_input_request","runId":"run:2","status":"completed","requestId":"request:1"}`,
		runIs("run:3", 3, "running", pending), `message.updated {"id":"`+pending+`","runId":"run:3","createdBy":"user"}`)
	startAdapter(t, server, folder)
	lines := []string{inDoubt, "42 [map[kind:photo path:/work/plot.png]]", "Which bird?"}
	waitForChat(t, chat, lines...)

	server.tell(says("run:2", "Blue costs 90,000."), runIs("run:2", 2, "completed", "typed:2"),
		says("run:3", "It is 42."), runIs("run:3", 3, "completed", pending))
	lines = append(lines, stayedText, "It is 42.") // the question was answered in chat, where guests read; the message came after a reply
	waitForChat(t, chat, lines...)

	chat.push(message(7, "what is 6 times 7?"))
	chat.push(message(8, "and 6 times 8?"))
	waitForEmptyQueue(t, chat)
	if texts := server.texts(); len(texts) != 1 || !strings.Contains(texts[0], "and 6 times 8?") {
		t.Fatalf("the agent got %q", texts)
	}
	if got := server.last(); got["commandId"] != "c3:cmd:fdf0e737e9437375b46d7094.dcb47033:2" || got["freshContext"] != true {
		t.Errorf("T3 may have had the message, and gets it as %v", got)
	}
	server.answer("48")
	waitForChat(t, chat, append(lines, "48")...)
}

func TestAFileOfANewerVersionStaysAsItIs(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, "threads.json")
	newer := []byte(`{"Version":4,"Threads":{"thread:1":{"Folder":"/work","Chats":{"telegram/-100/5":{"Outbox":[{"Text":"42"}]}}}}}`)
	if err := os.WriteFile(path, newer, 0o600); err != nil {
		t.Fatal(err)
	}
	store, err := openStore(folder)
	if store != nil || !errors.Is(err, errNewer) || !strings.Contains(err.Error(), path) {
		t.Errorf("opened %+v, %v", store, err)
	}
	if data, _ := os.ReadFile(path); !bytes.Equal(data, newer) {
		t.Errorf("the file has %s", data)
	}
}

// A test version of C3 kept there that an agent is to restart later.
func TestAFileWithARestartToComeLoads(t *testing.T) {
	folder := t.TempDir()
	if err := os.WriteFile(filepath.Join(folder, "threads.json"), []byte(`{"Version":3,"Threads":{"thread:1":{"Folder":"/work","RestartDue":"telegram/-100/5"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if store, err := openStore(folder); err != nil || store.thread(threadID).Folder != "/work" {
		t.Errorf("opened %+v, %v", store, err)
	}
}
