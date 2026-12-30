package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/mode/modetest"
	"github.com/Andrometiq/c3/internal/t3"
)

func hasRules(text string) bool { return strings.Contains(text, "CHANNEL CAPABILITIES") }

func compacts(id string, ordinal int, status string) string {
	return fmt.Sprintf(`turn-item.updated {"id":%q,"type":"compaction","runId":"run:1","status":%q,"ordinal":%d}`, id, status, ordinal)
}

// turnWith has the owner write and the agent answer, and returns what the agent got.
func turnWith(t *testing.T, server *fakeT3, chat *fakeBroker, id int64) string {
	t.Helper()
	before := len(server.texts())
	chat.push(message(id, fmt.Sprint("message ", id)))
	text := waitForTexts(t, server, before+1)[before]
	waitForEmptyQueue(t, chat)
	server.answer(fmt.Sprint("answer ", id))
	want := fmt.Sprint("answer ", id)
	eventually(t, want, func() bool { got := chat.received(); return len(got) > 0 && got[len(got)-1] == want })
	return text
}

// startAgain has a second adapter go on where the first ended, with its state edited.
func startAgain(t *testing.T, server server, folder string, first *adapter, edit func(*threadState)) *adapter {
	t.Helper()
	first.stop()
	store, err := openStore(folder)
	if err != nil {
		t.Fatal(err)
	}
	edit(store.thread(threadID))
	if err := store.save(); err != nil {
		t.Fatal(err)
	}
	return startAdapter(t, server, folder)
}

// The agent reads the protocol in the instructions of C3's server, in every thread, and in the rules of the chat that it answers.
func TestT3HasAllOfTheProtocol(t *testing.T) {
	newRuntimeFolder(t)
	client, _ := startAgent(t)
	told := client.InitializeResult().Instructions
	modetest.Check(t, modetest.T3Instructions, told)
	if !strings.HasPrefix(told, chatRules) { // where an answer goes counts most, so no cut may take it
		t.Errorf("the instructions begin with %.80q", told)
	}
	if length := utf8.RuneCountInString(told); length > mode.MaxInstructionsRunes {
		t.Errorf("the instructions have %d characters", length)
	}

	m := aMember(t)
	topicCaps, webCaps := (&telegram.Channel{}).Capabilities(), (&web.Channel{}).Capabilities()
	m.caps = map[string]*c3types.Capabilities{"telegram": &topicCaps, "web": &webCaps}
	guests := newChatState(routeID(alpha()))
	guests.HasGuests = true
	for name, chat := range map[string]*chatState{"a topic": newChatState(routeID(alpha())), "a topic with guests": guests, "the web chat": newChatState("web/1")} {
		for _, replyMode := range []string{sheetReplyAsked, sheetReplyDirect} {
			for _, hasTools := range []bool{false, true} {
				t.Run(fmt.Sprint(name, ", ", replyMode, ", has tools ", hasTools), func(t *testing.T) {
					modetest.Check(t, modetest.T3ChatRules, sheetFor(m.manual(chat), replyMode, hasTools, false))
				})
			}
		}
	}
	board := newChatState("board/12") // it shows plain text only, so it has rules of its own and none of these
	if text := sheetFor(m.manual(board), sheetReplyDirect, true, true); !strings.HasSuffix(text, channel.BoardRules(board.selector(), true)) || strings.Contains(text, mode.FormatRule) {
		t.Errorf("a board's rules are %q", text)
	}
}

func TestTheRulesGoAgainOnceTheyAreOthers(t *testing.T) {
	for name, test := range map[string]struct {
		edit func(*chatState)
		want bool
	}{
		"the same C3":                          {func(*chatState) {}, false},
		"an older C3, which noted no digest":   {func(chat *chatState) { chat.SheetDigest = "" }, true},
		"another C3, with other words in them": {func(chat *chatState) { chat.SheetDigest = digest("the rules of then") }, true},
		"a guest is in the chat since":         {func(chat *chatState) { chat.HasGuests = true }, true},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
			first := startAdapter(t, server, folder)
			if text := turnWith(t, server, chat, 1); !hasRules(text) {
				t.Fatalf("a new chat has no rules: %q", text)
			}
			second := startAgain(t, server, folder, first, func(state *threadState) { test.edit(state.chat()) })
			chat.push(message(2, "/review"))
			if texts := waitForTexts(t, server, 2); texts[1] != "/review" {
				t.Fatalf("a slash command went in as %q", texts[1])
			}
			waitForEmptyQueue(t, chat)
			server.answer("reviewed")
			if text := turnWith(t, server, chat, 3); hasRules(text) != test.want {
				t.Errorf("the rules come: %v, want %v: %q", !test.want, test.want, text)
			}
			if text := turnWith(t, server, chat, 4); hasRules(text) {
				t.Errorf("the rules come once more: %q", text)
			}
			m := second.members[threadID]
			want := sheetDigest(m.manual(m.chat()), sheetReplyDirect, false)
			m.locked(func() {
				if got := m.chat().SheetDigest; got != want {
					t.Errorf("the digest is %q, want %q", got, want)
				}
			})
		})
	}
}

// Whether the agent has C3's tools shows only at its first call, and a restart forgets it: no reason to send the rules again.
func TestTheDigestLeavesTheToolsOut(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	first := startAdapter(t, server, folder)
	turnWith(t, server, chat, 1)
	first.members[threadID].hasTools.Store(true)
	if text := turnWith(t, server, chat, 2); hasRules(text) {
		t.Errorf("after the agent's first call it gets %q", text)
	}
	startAgain(t, server, folder, first, func(*threadState) {})
	if text := turnWith(t, server, chat, 3); hasRules(text) {
		t.Errorf("after a restart it gets %q", text)
	}
}

// Until the broker tells of a channel, the rules would say that a chat there can show nothing.
func TestNoRulesOfAChannelThatIsNotKnownYet(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	turnWith(t, server, chat, 1)
	m := adapter.members[threadID]
	var noted string
	caps := m.caps["telegram"]
	m.locked(func() { noted = m.chat().SheetDigest; delete(m.caps, "telegram"); m.chat().HasGuests = true })
	if text := turnWith(t, server, chat, 2); hasRules(text) {
		t.Errorf("it gets %q", text)
	}
	m.locked(func() {
		if got := m.chat().SheetDigest; got != noted {
			t.Errorf("the digest went from %q to %q without the rules", noted, got)
		}
		m.caps["telegram"] = caps
	})
	if text := turnWith(t, server, chat, 3); !hasRules(text) {
		t.Errorf("once it is known, the agent gets %q", text)
	}
}

// T3 keeps the first text that comes under an id. If that can have had other rules than the next try, only another message
// settles which ones the agent has.
func TestRulesThatChangedWhileAMessageWasInDoubt(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	turnWith(t, server, chat, 1)
	m := adapter.members[threadID]
	server.refuses(func(command map[string]any) error {
		if command["type"] == "message.dispatch" {
			m.locked(func() { m.chat().HasGuests = true })
			server.refuse = nil
			return t3.ErrLost
		}
		return nil
	})
	chat.push(message(2, "two"))
	if texts := waitForTexts(t, server, 2); !hasRules(texts[1]) {
		t.Fatalf("the second try is %q", texts[1])
	}
	waitForEmptyQueue(t, chat)
	m.locked(func() {
		if got := m.chat().SheetDigest; got != sheetInDoubt {
			t.Errorf("the digest is %q", got)
		}
	})
	server.answer("ok")
	for i, want := range []bool{true, false} {
		if text := turnWith(t, server, chat, int64(3+i)); hasRules(text) != want {
			t.Errorf("message %d: %q", 3+i, text)
		}
	}
}

func TestABoardsRulesCameWithItsNotice(t *testing.T) {
	m := aMember(t)
	chat := newChatState("board/12")
	chat.Name = "board:plan"
	rules := m.manual(chat)
	if rules != channel.BoardRules(chat.selector(), true) {
		t.Errorf("the board's rules are %q", rules)
	}
	if sheetDigest(rules, sheetReplyDirect, true) == sheetDigest(rules, sheetReplyDirect, false) {
		t.Error("a board's rules count as those of another chat")
	}
}

func TestTheRulesGoAgainAfterACompaction(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	first := startAdapter(t, server, folder)
	is := func(id int64, want bool) {
		t.Helper()
		if text := turnWith(t, server, chat, id); hasRules(text) != want {
			t.Errorf("the rules come with message %d: %v, want %v: %q", id, !want, want, text)
		}
	}
	is(1, true)
	is(2, false)
	server.tell(compacts("item:c", 2000002, "running"))
	waitForEvents(t, server, first)
	is(3, false)
	server.tell(compacts("item:c", 2000002, "completed"))
	waitForEvents(t, server, first)
	is(4, true)
	is(5, false)
	server.tell(compacts("item:c", 2000002, "completed")) // T3 repeats an item when something else about it changes
	waitForEvents(t, server, first)
	is(6, false)

	first.stop()
	server.set(func() { server.forgotten = int64(len(server.events)) }) // so the next adapter gets a snapshot, with the old one in it
	server.tell(`thread.updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
	server.set(func() { server.forgotten = int64(len(server.events)) })
	second := startAdapter(t, server, folder)
	waitForEvents(t, server, second)
	is(7, false)

	second.stop()
	server.tell(compacts("item:d", 7000003, "completed")) // while C3 was away
	server.set(func() { server.forgotten = int64(len(server.events)) })
	third := startAdapter(t, server, folder)
	waitForEvents(t, server, third)
	is(8, true)
	is(9, false)
}

func TestACompactionIsForAllChatsAndOnlyOnce(t *testing.T) {
	c := newConversation(&threadState{Chats: []*chatState{newChatState(routeID(alpha())), newChatState("web/1")}})
	settled := func() {
		for _, chat := range c.Chats {
			chat.NeedsSheet, chat.SheetReply, chat.SheetDigest = false, sheetReplyAsked, "x"
		}
		c.isChanged = false
	}
	is := func(what string, want bool) {
		t.Helper()
		for _, chat := range c.Chats {
			if chat.NeedsSheet != want || chat.SheetReply != sheetReplyAsked || chat.SheetDigest != "x" {
				t.Errorf("%s: %s is %+v", what, chat.Route, chat)
			}
		}
		if c.isChanged != want {
			t.Errorf("%s: it is to be saved: %v", what, c.isChanged)
		}
	}
	settled()
	c.noteCompacted(0)
	is("none", false)
	c.noteCompacted(2000002)
	is("the first", true)
	settled()
	c.noteCompacted(2000002)
	c.noteCompacted(1000005)
	is("told again", false)
	c.noteCompacted(3000001)
	is("the next", true)
}

// A message that was written before a compaction and got in after it can have its rules compacted away.
func TestACompactionWhileTheRulesAreOnTheirWay(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	m := adapter.members[threadID]
	server.refuses(func(command map[string]any) error {
		if command["type"] == "message.dispatch" {
			server.refuse = nil
			server.add(compacts("item:c", 5, "completed"))
			return t3.ErrLost
		}
		return nil
	})
	if text := turnWith(t, server, chat, 1); !hasRules(text) {
		t.Fatalf("the first message is %q", text)
	}
	m.locked(func() {
		if m.Compacted != 5 {
			t.Fatalf("the last compaction is %d", m.Compacted)
		}
	})
	for i, want := range []bool{true, false} {
		if text := turnWith(t, server, chat, int64(2+i)); hasRules(text) != want {
			t.Errorf("message %d: %q", 2+i, text)
		}
	}
}

func TestWhyAFileIsNotThere(t *testing.T) {
	const tooBig = "telegram: the bot server refused to download this file — telegram: file is too big: attachment over the channel's download limit. Retrying won't help: call upload_link and send the user the link it returns; the file comes back through it."
	for name, test := range map[string]struct {
		reason, want string
	}{
		"no word on it":           {" \n", "(The document could not be fetched from the chat.)"},
		"a reason":                {"telegram: getFile: Bad Request: wrong file_id.\n", "(The document could not be fetched from the chat: telegram: getFile: Bad Request: wrong file_id.)"},
		"in one line":             {"first\n\n  second\tthird", "(The document could not be fetched from the chat: first second third.)"},
		"the broker's way out":    {tooBig, "(The document could not be fetched from the chat: " + tooBig + ")"},
		"too big, with no hint":   {"telegram: Bad Request: file is too big", "(The document could not be fetched from the chat: telegram: Bad Request: file is too big. " + offerUpload + ")"},
		"over a channel's limit":  {"attachment over the channel's download limit", "(The document could not be fetched from the chat: attachment over the channel's download limit. " + offerUpload + ")"},
		"a token in an address":   {`Get "https://files.example/file/bot` + "123456789:" + strings.Repeat("Ab-_9", 7) + `/x.pdf": EOF`, `(The document could not be fetched from the chat: Get "https://files.example/file/bot<redacted>/x.pdf": EOF.)`},
		"too big, in a long word": {strings.Repeat("ä", 2*reasonLimit) + " file is too big", "(The document could not be fetched from the chat: " + strings.Repeat("ä", reasonLimit-1) + "…. " + offerUpload + ")"},
	} {
		got := notFetched("document", test.reason)
		if got != test.want || !utf8.ValidString(got) {
			t.Errorf("%s: %q, want %q", name, got, test.want)
		}
	}
}

// Two files of a kind can have failed for different reasons.
func TestTheSameGoesOnlyForAFileWithTheSameReason(t *testing.T) {
	server, chat, _ := connectedChat(t)
	in := message(1, "look")
	chat.set(func() { chat.noFile = map[string]string{} })
	for _, file := range [][3]string{{"document", "a", "expired"}, {"document", "b", "file is too big"}, {"photo", "c", "expired"}, {"document", "d", "expired"},
		{"document", "e", "file is too big"}, {"document", "f", "expired"}} {
		in.Attachments = append(in.Attachments, c3types.Attachment{Kind: file[0], FileID: file[1]})
		chat.set(func() { chat.noFile[file[1]] = file[2] })
	}
	chat.push(in)
	const another = "(The same goes for another document.)"
	want := asJSON([]string{notFetched("document", "expired"), another, another, notFetched("document", "file is too big"), another, notFetched("photo", "expired")})
	if text := waitForTexts(t, server, 1)[0]; !strings.Contains(text, `"files":`+want) {
		t.Errorf("the agent gets %q, want the files %s", text, want)
	}
}

func TestAFileThatC3CannotRead(t *testing.T) {
	server, chat, _ := connectedChat(t)
	chat.files["a.pdf"] = t.TempDir() + "/a.pdf"
	in := message(1, "look")
	in.Attachments = []c3types.Attachment{{Kind: "document", FileID: "a.pdf"}}
	chat.push(in)
	_, err := os.ReadFile(chat.files["a.pdf"])
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if text := waitForTexts(t, server, 1)[0]; !strings.Contains(text, "(The document could not be fetched from the chat: "+err.Error()+".)") {
		t.Errorf("the agent gets %q", text)
	}
}
