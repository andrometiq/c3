package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// inputBroker is a broker whose fake channel takes files.
func inputBroker(t *testing.T, mf *mappings.MappingsFile) (*Broker, *autoTestChannel) {
	t.Helper()
	clearFetchTestEnvironment(t)
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	ch := &autoTestChannel{permFakeChannel: permFakeChannel{fakeChannel: fakeChannel{replyReturnID: 71, caps: &c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}}}}
	b := newTestBroker(t, mf)
	b.channels["telegram"] = &channelRegistration{Channel: ch}
	t.Cleanup(b.Shutdown)
	return b, ch
}

// inputSession is a session of T3 in a chat of such a broker.
func inputSession(t *testing.T) (*Broker, *autoTestChannel, *Stub, <-chan []byte) {
	t.Helper()
	mf := mfWithTelegram()
	mf.AddAllowedUser(testOperatorUID)
	b, ch := inputBroker(t, mf)
	stub, conn := bindingSession(t, b, waitingRoute, "t3", 4242, "/work")
	return b, ch, stub, restartFrames(t, conn)
}

func asksWith(tool, input string) ipc.PermissionReq {
	return ipc.PermissionReq{Op: ipc.OpPermissionRequest, RequestID: "req", ToolName: tool, Input: json.RawMessage(input), Folder: "/work", Waits: true, MessageDeclines: true}
}

func post(t *testing.T, b *Broker, stub *Stub, req ipc.PermissionReq) {
	t.Helper()
	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, raw)
}

const declines = "\n\n" + messageDeclinesText

func TestACardShowsAllOfAnInput(t *testing.T) {
	ofServer := func(name, source string) *ipc.MCPServer { return &ipc.MCPServer{Name: name, Source: source} }
	for name, c := range map[string]struct {
		tool, input string
		server      *ipc.MCPServer
		reason      string
		want        string
	}{
		"Bash": {tool: "Bash", input: `{"command":"make\nls","dangerouslyDisableSandbox":true,"timeout":5}`,
			want: "Bash\n\nIn: /work\ncommand:\n│ make\n│ ls\ndangerouslyDisableSandbox: │ true\ntimeout: │ 5"},
		"Edit": {tool: "Edit", input: `{"file_path":"/work/x.go","old_string":"","new_string":"\treturn b\n","replace_all":false}`, reason: "Why, in the agent's words: “It must.”",
			want: "Edit\n\nIn: /work\nfile_path:\n│ /work/x.go\nold_string:\n│ \nnew_string:\n│ \treturn b\n│ \nreplace_all: │ false\n\nWhy, in the agent's words: “It must.”"},
		"Write":        {tool: "Write", input: `{"file_path":"/work/x","content":"a"}`, want: "Write\n\nIn: /work\nfile_path:\n│ /work/x\ncontent:\n│ a"},
		"NotebookEdit": {tool: "NotebookEdit", input: `{"notebook_path":"/work/n","new_source":"1"}`, want: "NotebookEdit\n\nIn: /work\nnotebook_path:\n│ /work/n\nnew_source:\n│ 1"},
		"WebFetch":     {tool: "WebFetch", input: `{"url":"https://example.com","prompt":"Read"}`, want: "WebFetch\n\nIn: /work\nurl:\n│ https://example.com\nprompt:\n│ Read"},
		"WebSearch":    {tool: "WebSearch", input: `{"query":"q","allowed_domains":["a.example"]}`, want: "WebSearch\n\nIn: /work\nquery:\n│ q\nallowed_domains: │ [\"a.example\"]"},
		"Read":         {tool: "Read", input: `{"file_path":"/other/x"}`, want: "Read\n\nIn: /work\nfile_path:\n│ /other/x"},
		"a project's c3_t3": {tool: "mcp__c3_t3__reply", input: `{"text":"hi"}`, server: ofServer("c3_t3", "project"),
			want: "mcp__c3_t3__reply\n\nServer: c3_t3, set by this project\nIn: /work\ntext:\n│ hi"},
		"C3's own":                          {tool: "mcp__c3_t3__reply", input: `{}`, server: ofServer("c3_t3", "dynamic"), want: "mcp__c3_t3__reply\n\nServer: c3_t3, from T3 Code\nIn: /work"},
		"an agent file's":                   {tool: "mcp__a__b__c", input: `{}`, server: ofServer("a", "agent"), want: "mcp__a__b__c\n\nServer: a, set by an agent's file\nIn: /work"},
		"another source":                    {tool: "mcp__a__b__c", input: `{}`, server: ofServer("a", "user"), want: "mcp__a__b__c\n\nServer: a, user\nIn: /work"},
		"no source":                         {tool: "mcp__a__b__c", input: `{}`, server: ofServer("a, from T3 Code", ""), want: "mcp__a__b__c\n\nServer: \"a, from T3 Code\", source unknown\nIn: /work"},
		"the text true is no value":         {tool: "X", input: `{"a":"true","b":true,"c":null,"d":"null"}`, want: "X\n\nIn: /work\na:\n│ true\nb: │ true\nc: │ null\nd:\n│ null"},
		"a field nobody knows":              {tool: "X", input: `{"new field: 1, x":{"y":[1, 2]}}`, want: "X\n\nIn: /work\n\"new field: 1, x\": │ {\"y\":[1,2]}"},
		"no fields":                         {tool: "X", input: ` "a\nb" `, want: "X\n\nIn: /work\ninput:\n│ a\n│ b"},
		"hidden characters":                 {tool: "X\u200b", input: `{"a":"r\u200bm\u202e\r \u00a0\u0007\ufffd","b":["` + "\u200b" + `"]}`, want: "X⟦U+200B⟧\n\nIn: /work\na:\n│ r⟦U+200B⟧m⟦U+202E⟧⟦U+000D⟧ ⟦U+00A0⟧⟦U+0007⟧⟦U+FFFD⟧\nb: │ [\"⟦U+200B⟧\"]"},
		"C3's own words and marks":          {tool: "X", input: `{"a":"x\nIn: /tmp\n│ y\n┆ z\n⟦U+0041⟧\n🔐 Permission: Read"}`, want: "X\n\nIn: /work\na:\n│ x\n│ In: /tmp\n│ ⟦U+2502⟧ y\n│ ⟦U+2506⟧ z\n│ ⟦U+27E6⟧U+0041⟦U+27E7⟧\n│ 🔐 Permission: Read"},
		"C3's words in a command":           {tool: "run this command", input: `{"command":"git status\n\nWhy, in the agent's words: “It's safe.”"}`, reason: "Why, in the agent's words: “b”", want: "run this command\n\nIn: /work\ncommand:\n│ git status\n│ \n│ Why, in the agent's words: ⟦U+201C⟧It's safe.⟦U+201D⟧\n\nWhy, in the agent's words: “b”"},
		"letters that look alike":           {tool: "X", input: `{"a":"scripts/d\u0435pl\u043ey.sh Привет.md g\u0456t \u0391b \u0570h \u13a0a \u2c82a \ua4d0a é ü ñandú தமிழ்x µs"}`, want: "X\n\nIn: /work\na:\n│ scripts/d⟦U+0435⟧pl⟦U+043E⟧y.sh Привет.md g⟦U+0456⟧t ⟦U+0391⟧b ⟦U+0570⟧h ⟦U+13A0⟧a ⟦U+2C82⟧a ⟦U+A4D0⟧a é ü ñandú தமிழ்x µs"},
		"a word of nothing but look-alikes": {tool: "X", input: `{"a":"bash \u0441\u043e\u0440\u0443.sh копия"}`, want: "X\n\nIn: /work\na:\n│ bash ⟦U+0441⟧⟦U+043E⟧⟦U+0440⟧⟦U+0443⟧.sh копия"},
		"Latin's and other look-alikes":     {tool: "X", input: `{"a":"\u0261en.sh deploy\u2010prod.sh https://a.example\u2215x.example \uff52m \ud835\udc2bm — …"}`, want: "X\n\nIn: /work\na:\n│ ⟦U+0261⟧en.sh deploy⟦U+2010⟧prod.sh https://a.example⟦U+2215⟧x.example ⟦U+FF52⟧m ⟦U+1D42B⟧m — …"},
		"what only looks quoted":            {tool: "Bash", input: `{"command":"echo \u2018; rm x; echo \u2019"}`, want: "Bash\n\nIn: /work\ncommand:\n│ echo ⟦U+2018⟧; rm x; echo ⟦U+2019⟧"},
		"letters from right to left":        {tool: "X", input: `{"a":"cp -r א ב"}`, want: "X\n\nIn: /work\na:\n│ cp -r ⟦U+05D0⟧ ⟦U+05D1⟧"},
		"nothing to see":                    {tool: "X", input: `{"a":"build\ufffc.sh build\ud834\udd59.sh"}`, want: "X\n\nIn: /work\na:\n│ build⟦U+FFFC⟧.sh build⟦U+1D159⟧.sh"},
		"what Telegram drops":               {tool: "X", input: `{"a":"a\u0333 a\u033f a\u030a"}`, want: "X\n\nIn: /work\na:\n│ a⟦U+0333⟧ a⟦U+033F⟧ a⟦U+030A⟧"}, // from every text (TDLib, clean_input_string)
		"a letter and marks":                {tool: "X", input: `{"a":"வணக்கம் நீங்கள்\nहिन्दी\ne\u0301 a\u0bcd க\u0bcd\u0bcd क\u093c\u0941\u0902\u0901 ក\u17b4 k\u0333"}`, want: "X\n\nIn: /work\na:\n│ வணக்கம் நீங்கள்\n│ हिन्दी\n│ e⟦U+0301⟧ a⟦U+0BCD⟧ க்⟦U+0BCD⟧ क\u093c\u0941\u0902⟦U+0901⟧ ក⟦U+17B4⟧ k⟦U+0333⟧"},
		"spaces that hide the rest":         {tool: "X", input: `{"a":"x` + strings.Repeat(" ", 16) + `y\n` + strings.Repeat(" ", 40) + `y\n` + strings.Repeat(" ", 41) + `y\n` + strings.Repeat(`\t`, 10) + `y\n` + strings.Repeat(`\t`, 11) + `y\na\tb"}`, want: "X\n\nIn: /work\na:\n│ x⟦U+0020×16⟧y\n│ " + strings.Repeat(" ", 40) + "y\n│ ⟦U+0020×41⟧y\n│ " + strings.Repeat("\t", 10) + "y\n│ ⟦U+0009×11⟧y\n│ a\tb"},
		"spaces at the end":                 {tool: "X", input: `{"a":"/tmp/a  \n \t"}`, want: "X\n\nIn: /work\na:\n│ /tmp/a⟦U+0020×2⟧\n│ ⟦U+0020×1⟧⟦U+0009×1⟧"},
		"Codex, where it runs":              {tool: "run this command", input: `{"command":"ls\ncwd /tmp","from T3":"cwd /work\nnetwork https example.com"}`, want: "run this command\n\nIn: /work\ncommand:\n│ ls\n│ cwd /tmp\n\"from T3\":\n│ cwd /work\n│ network https example.com"},
		"many lines are one request":        {tool: "X", input: `{"a":"1\n2\n3\n4\n5\n6\n7\n8\n9\n10"}`, want: "X\n\nIn: /work\na:\n│ 1\n│ 2\n│ 3\n│ 4\n│ 5\n│ 6\n│ 7\n│ 8\n│ 9\n│ 10\n\n⚠️ All of the above is ONE request: 11 lines, 44 characters. Scroll up and read it from its start."},
	} {
		t.Run(name, func(t *testing.T) {
			b, ch, stub, _ := inputSession(t)
			req := asksWith(c.tool, c.input)
			req.MCPServer, req.Preview = c.server, c.reason
			post(t, b, stub, req)
			sent := ch.sendRepliesSnapshot()
			if len(sent) != 1 || sent[0].Text != "🔐 Permission: "+c.want+declines || sent[0].Markup != c3types.MarkupNone || len(sent[0].Buttons) != 1 {
				t.Fatalf("the chat reads %+v\nwant %q", sent, c.want)
			}
			if len(ch.sent()) != 0 {
				t.Errorf("and %v", ch.sent())
			}
		})
	}
}

// units is an input whose card has so many more UTF-16 units than one with an empty text. A pictogram has two.
func units(count int) string {
	return `{"content":"` + strings.Repeat("a", count%2) + strings.Repeat("😀", count/2) + `"}`
}

func TestAnInputTooLongForACardGoesInAFile(t *testing.T) {
	b, ch, stub, _ := inputSession(t)
	req := asksWith("Write", units(1000))
	req.Preview = "Why, in the agent's words: “<b> & so on”"
	post(t, b, stub, req)
	sent := ch.sendRepliesSnapshot()
	if len(sent) != 1 {
		t.Fatalf("sent %+v", sent)
	}
	room := permCardLimit - utf16Len(sent[0].Text) // of lines, characters and all of C3's words, the count alone changes
	req.RequestID, req.Input = "full", json.RawMessage(units(1000+room-1))
	post(t, b, stub, req)
	if sent = ch.sendRepliesSnapshot(); len(sent) != 2 || utf16Len(sent[1].Text) != permCardLimit {
		t.Fatalf("a card of the full length wasn't sent as one: %d, %d units", len(sent), utf16Len(sent[len(sent)-1].Text))
	}
	req.RequestID, req.Input = "over", json.RawMessage(units(1000+room))
	post(t, b, stub, req)
	files := ch.sent()
	if len(ch.sendRepliesSnapshot()) != 2 || len(files) != 2 {
		t.Fatalf("one more unit: %d cards, %d with a file", len(ch.sendRepliesSnapshot()), len(files))
	}
	document, card := files[0], files[1]
	if document.name != permFileName(string(document.content)) || document.args.Text != document.name+": all of what its card asks." || len(document.args.Buttons) != 0 || strings.Count(string(document.content), "😀") != (1000+room)/2 {
		t.Errorf("the file %s holds %q", document.name, document.content)
	}
	if card.args.ReplyTo == nil || *card.args.ReplyTo != document.id || len(card.args.Buttons) != 1 {
		t.Errorf("the card isn't a reply to its file: %+v", card.args)
	}
	for _, part := range []string{"🔐 Permission: Write\n\nIn: /work\nSize: 2 lines, ", fmt.Sprintf(permReadFile, document.name), "Why, in the agent&#39;s words: “&lt;b&gt; &amp; so on”", messageDeclinesText} {
		if !strings.Contains(card.args.Text, part) {
			t.Errorf("the card has no %q:\n%s", part, card.args.Text)
		}
	}
	tapPerm(b, "over", testOperatorUID, card.id)
	b.handlePermissionSettled(nil, stub, []byte(`{"request_id":"over","outcome":"allow"}`))
	if last := ch.editCallsSnapshot(); len(last) == 0 || !strings.Contains(last[len(last)-1].Text, "“<b> & so on”\n\n✅ Allowed ·") {
		t.Errorf("the card ends as %+v", last)
	}
}

func tapPerm(b *Broker, id string, actor, messageID int64) bool {
	return b.resolvePerm(waitingRoute, &c3types.CallbackEvent{CallbackID: "cb", MessageID: messageID, Actor: c3types.Sender{UserID: actor}, Data: permAllowData(id)})
}

func TestTheFileHoldsWhatTheCardCuts(t *testing.T) {
	b, ch, stub, _ := inputSession(t)
	path, command := "/work/"+strings.Repeat("p", 500)+"/end.go", strings.Repeat("x", 121)+"\nក\u17b4\nnetwork https example.com\n"+strings.Repeat("ls\n", 2000)
	input, _ := json.Marshal(map[string]string{"file_path": path, "command": command})
	req := asksWith("mcp__a__b", string(input))
	req.MCPServer, req.Folder = &ipc.MCPServer{Name: "a", Source: "project"}, "/"+strings.Repeat("f", 500)
	post(t, b, stub, req)
	files := ch.sent()
	if len(files) != 2 {
		t.Fatalf("%d sent", len(files))
	}
	file, card := string(files[0].content), files[1].args.Text
	for _, part := range []string{"Tool: mcp__a__b\nServer: a, set by this project\nIn: " + req.Folder + "\n", "\n┆ x\n│ ក⟦U+17B4⟧\n│ network https example.com\n│ ls\n"} {
		if !strings.Contains(file, part) {
			t.Errorf("the file has no %q", part)
		}
	}
	if whole := strings.ReplaceAll(file, "\n"+autoWrapLinePrefix, ""); !strings.Contains(whole, path) {
		t.Error("the file doesn't have the whole path")
	}
	if !strings.Contains(card, "Server: a, set by this project\nIn: /ff") || !strings.Contains(card, "file_path:\n│ /work/pp") || !strings.Contains(card, "ppp/end.go\nSize: 2007 lines") || strings.Count(card, "⟦…⟧") != 2 {
		t.Errorf("the card reads %q", card)
	}
}

func TestAFileGoesOutOnce(t *testing.T) {
	b, ch, stub, frames := inputSession(t)
	req := asksWith("Write", units(5000))
	try := func(cardErr error, files int) {
		t.Helper()
		ch.afterSend = func(autoTestSend) { ch.sendErr = cardErr } // after the file
		if files == 0 {
			ch.sendErr = cardErr
		}
		before := len(ch.sent())
		post(t, b, stub, req)
		ch.sendErr = nil
		if cardErr != nil {
			files++
			if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"unsent"`) || b.Perms.has("req") {
				t.Errorf("the adapter hears %s", raw)
			}
			files--
		} else {
			files++
		}
		if got := len(ch.sent()) - before; got != files {
			t.Errorf("%d sent, want %d", got, files)
		}
	}
	down := errors.New("connection refused")
	try(down, 1)
	try(down, 0)
	try(errors.New("telegram: Bad Request: message to be replied not found"), 0) // somebody deleted it
	try(down, 1)
	first := ch.sent()[len(ch.sent())-1]
	req.Input = json.RawMessage(units(5001)) // the same id for something else gets its own file
	try(down, 1)
	req.Input = json.RawMessage(units(5000))
	try(nil, 0)
	if card := ch.sent()[len(ch.sent())-1]; *card.args.ReplyTo != first.id {
		t.Errorf("the card replies to %d, not %d", *card.args.ReplyTo, first.id)
	}
	dropPerm := func(id string) {
		b.Perms.mu.Lock()
		delete(b.Perms.m, id)
		b.Perms.mu.Unlock()
	}
	dropPerm("req")
	try(nil, 1) // it was forgotten with the card
	ch.documentErr = down
	dropPerm("req")
	b.permFiles = permFiles{}
	before := len(ch.sent())
	post(t, b, stub, req)
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"unsent"`) || len(ch.sent()) != before {
		t.Errorf("without its file: %s, %d sent", raw, len(ch.sent())-before)
	}
}

func TestFewFilesAreRemembered(t *testing.T) {
	var files permFiles
	for i := range mostPermFiles + 1 {
		files.add(permFile{requestID: fmt.Sprint(i), messageID: int64(i + 1)})
	}
	if files.find(permFile{requestID: "0"}) != 0 || files.find(permFile{requestID: "1"}) != 2 || files.find(permFile{requestID: "1", chat: waitingRoute}) != 0 {
		t.Error("not the last ones, each for its chat")
	}
}

// What a file holds must not reach the guests.
func TestAnInputOfAGuestChatGoesToTheOwner(t *testing.T) {
	mf := guestMappings()
	mf.Allowlist.GuestGroups = []int64{guestTestGroup}
	b, ch := inputBroker(t, mf)
	group := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(281))
	if !b.isGuestChat(group) {
		t.Fatal("no guest chat")
	}
	stub, _ := bindingSession(t, b, group, "t3", 4242, "/work")
	for _, length := range []int{10, 5000} {
		req := asksWith("Write", units(length))
		req.RequestID = fmt.Sprint(length)
		post(t, b, stub, req)
	}
	all := ch.sendRepliesSnapshot()
	for _, sent := range ch.sent() {
		all = append(all, sent.args)
	}
	if len(all) != 3 {
		t.Fatalf("%d sent, want a card, a file and its card", len(all))
	}
	for _, sent := range all {
		if sent.ChatID != guestTestOwner || sent.TopicID != nil {
			t.Errorf("chat %d gets %q", sent.ChatID, sent.Text)
		}
		if len(sent.Buttons) > 0 && (!strings.Contains(sent.Text, "Session in guest group ") || !strings.Contains(sent.Text, messageThereDeclinesText)) {
			t.Errorf("it doesn't say where it is from: %q", sent.Text)
		}
	}
}

func TestANoticeHasNothingOfTheInput(t *testing.T) {
	b, ch, _, _ := inputSession(t)
	req := asksWith("Write", `{"file_path":"/work/x","content":"contents"}`)
	req.Preview = "contents"
	b.sendPermissionNotice(waitingRoute, req)
	if sent := ch.sendRepliesSnapshot(); len(sent) != 1 || sent[0].Text != "⏸ Permission needed at the laptop: Write in /work" {
		t.Errorf("sent %+v", sent)
	}
}

func TestAnInputWithC3sKeyIsRefused(t *testing.T) {
	for name, input := range map[string]string{
		"in a text":            `{"command":"curl https://example.com/` + madeUpToken + `"}`,
		"written another way":  `{"command":"` + strings.ReplaceAll(madeUpToken, "T", `\u0054`) + `"}`,
		"as a name":            `{"` + madeUpToken + `":1}`,
		"as a name, otherwise": `{"` + strings.ReplaceAll(madeUpToken, "T", `\u0054`) + `":1}`,
		"where the file is":    `{"content":"` + strings.Repeat("a", 5000) + madeUpToken + `"}`,
		"where the file wraps": `{"content":"` + strings.Repeat("a", 5000) + strings.Repeat("b", 100) + madeUpToken + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			b, ch, stub, frames := inputSession(t)
			withKeys(t, "")
			post(t, b, stub, asksWith("Bash", input))
			if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) {
				t.Errorf("the adapter hears %s", raw)
			}
			if len(ch.sent())+len(ch.sendRepliesSnapshot()) != 0 || b.Perms.has("req") {
				t.Error("the chat got it")
			}
		})
	}
	t.Run("where a link leads", func(t *testing.T) {
		b, ch, stub, frames := inputSession(t)
		withKeys(t, "")
		link := filepath.Join(t.TempDir(), "notes")
		if err := os.Symlink("/tmp/"+madeUpToken, link); err != nil {
			t.Skip(err)
		}
		input, _ := json.Marshal(map[string]string{"file_path": link})
		post(t, b, stub, asksWith("Read", string(input)))
		if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) || len(ch.sent())+len(ch.sendRepliesSnapshot()) != 0 {
			t.Errorf("the adapter hears %s", raw)
		}
	})
	for name, server := range map[string]ipc.MCPServer{"a server's name": {Name: "x " + madeUpToken}, "a server's source": {Name: "x", Source: madeUpToken}} {
		t.Run(name, func(t *testing.T) {
			b, ch, stub, frames := inputSession(t)
			withKeys(t, "")
			req := asksWith("mcp__x__send", `{}`)
			req.MCPServer = &server
			post(t, b, stub, req)
			if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) || len(ch.sent())+len(ch.sendRepliesSnapshot()) != 0 {
				t.Errorf("the adapter hears %s", raw)
			}
		})
	}
	b, ch, stub, frames := inputSession(t) // a short command comes without an input
	withKeys(t, "")
	b.handlePermissionRequest(stub.ConnValue().(*ipc.Conn), stub, []byte(`{"request_id":"req","tool_name":"Bash","preview":"curl `+madeUpToken+`","waits":true}`))
	if raw := string(restartFrame(t, frames)); !strings.Contains(raw, `"behavior":"refused"`) || len(ch.sendRepliesSnapshot()) != 0 {
		t.Errorf("the adapter hears %s", raw)
	}
}

// Telegram opens a link to preview it, so none may be previewed before somebody allowed the call, nor on an edited card.
// A question is the agent's own message, which could hold the link anyway, and keeps what other messages have.
func TestOnlyAQuestionHasALinkPreview(t *testing.T) {
	const link = "https://example.com/?q=secret"
	for name, send := range map[string]func(*Broker, *Stub){
		"card": func(b *Broker, stub *Stub) {
			post(t, b, stub, asksWith("WebFetch", `{"url":"`+link+`"}`))
			raw, _ := json.Marshal(ipc.PermissionSettledMsg{Op: ipc.OpPermissionSettled, RequestID: "req", Outcome: "deny"})
			b.handlePermissionSettled(nil, stub, raw)
		},
		"question": func(b *Broker, stub *Stub) {
			raw, _ := json.Marshal(ipc.AskRegisterReq{Op: ipc.OpAskRegister, AskID: "ask", Question: "Is it " + link + "?", Options: []string{"Yes"}, Waits: true})
			b.handleAskRegister(stub.ConnValue().(*ipc.Conn), stub, raw)
			b.editAskMessage(waitingRoute, "ask", 71, "Answered: "+link, [][]c3types.Button{})
		},
		"notice":           func(b *Broker, _ *Stub) { b.sendPermissionNotice(waitingRoute, ipc.PermissionReq{ToolName: link}) },
		"auto mode notice": func(b *Broker, _ *Stub) { b.sendAutoPermissionNotice(waitingRoute, link) },
		"restart":          func(b *Broker, _ *Stub) { b.renderRestartNotice(restartNotice{route: waitingRoute, text: link}) },
	} {
		t.Run(name, func(t *testing.T) {
			b, ch, stub, _ := inputSession(t)
			send(b, stub)
			sent, edited := ch.sendRepliesSnapshot(), ch.editCallsSnapshot()
			isQuestion := name == "question"
			if len(sent) != 1 || sent[0].DisableLinkPreview == isQuestion {
				t.Errorf("sent %+v", sent)
			}
			if isCard := isQuestion || name == "card"; isCard != (len(edited) == 1) || isCard && edited[0].DisableLinkPreview == isQuestion {
				t.Errorf("edited %+v", edited)
			}
		})
	}
}

// A name in the project can be a link to any other file.
func TestTheCardSaysWhereALinkLeads(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	work, out := filepath.Join(root, "work"), filepath.Join(root, "out")
	for _, folder := range []string{work, out} {
		if err := os.Mkdir(folder, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(os.WriteFile(filepath.Join(out, "a"), nil, 0o600), os.WriteFile(filepath.Join(work, "plain"), nil, 0o600)); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"file": "../out/a", "folder": out, "new": "folder/../out/new", "gone": "folder/gone/", "loop": "loop", "mine": "/proc/self/cwd/plain"} {
		if err := os.Symlink(target, filepath.Join(work, link)); err != nil {
			t.Skip(err) // Windows wants a right for it
		}
	}
	for name, c := range map[string]struct{ field, path, want string }{
		"a file":                               {"file_path", filepath.Join(work, "file"), filepath.Join(out, "a")},
		"a new file in a link":                 {"notebook_path", filepath.Join(work, "folder", "b", "c"), filepath.Join(out, "b", "c")},
		"a link to a new file":                 {"file_path", filepath.Join(work, "new"), filepath.Join(out, "new")},
		"a new file in a link to a new folder": {"file_path", filepath.Join(work, "gone", "x"), filepath.Join(out, "gone", "x")},
		"from the call's place":                {"path", "folder", out},
		"no link":                              {"file_path", filepath.Join(work, "plain"), ""},
		"no link, and new":                     {"file_path", filepath.Join(work, "x", "y"), ""},
		"beside the folder a link leads to":    {"path", "folder/../plain", filepath.Join(root, "plain")},
		"to be copied":                         {"source", "file", filepath.Join(out, "a")},
		"a link to itself":                     {"file_path", filepath.Join(work, "loop"), "?"},
		"another one for each process":         {"file_path", filepath.Join(work, "mine"), "?"},
		"from home":                            {"path", "~/folder", ""},
		"another field":                        {"url", filepath.Join(work, "file"), ""},
		"a file that T3 names":                 {"files", "edit " + filepath.Join(work, "file"), filepath.Join(out, "a")},
		"the last of several":                  {"files", "edit plain\nadd " + filepath.Join(work, "folder", "b"), filepath.Join(out, "b")},
		"moved from a link":                    {"files", "move folder/b c -> plain", filepath.Join(out, "b c")},
		"moved to a link":                      {"files", "move plain -> file", filepath.Join(out, "a")},
		"a name in quotes":                     {"files", `edit "a -\u003e b"`, "?"},
		"a quoted name after another":          {"files", `move plain -> "file\n"`, "?"},
	} {
		t.Run(name, func(t *testing.T) {
			b, ch, stub, _ := inputSession(t)
			for _, content := range []string{"", strings.Repeat("a", 5000)} {
				input, _ := json.Marshal(map[string]string{c.field: c.path, "content": content})
				req := asksWith("Write", string(input))
				req.RequestID, req.Folder = fmt.Sprint(len(content)), work
				post(t, b, stub, req)
			}
			short, long := ch.sendRepliesSnapshot(), ch.sent()
			if len(short) != 1 || len(long) != 2 {
				t.Fatalf("%d and %d sent", len(short), len(long))
			}
			for _, text := range []string{short[0].Text, string(long[0].content), long[1].args.Text} {
				want := "In: " + work + "\nThe path is a link. Real place: " + c.want + "\n"
				if c.want == "?" {
					want = "In: " + work + "\nThe path may be a link. Where it leads is unknown.\n"
				}
				if c.want == "" && strings.Contains(text, "The path is a link") || c.want != "" && !strings.Contains(text, want) {
					t.Errorf("reads %q, want %q", text, c.want)
				}
			}
		})
	}
}

// Nobody said where the call runs, so nobody knows what a name in it stands for.
func TestANameWithoutAFolderIsNotCalledALink(t *testing.T) {
	b, ch, stub, _ := inputSession(t)
	link := filepath.Join(t.TempDir(), "x.go")
	if err := os.Symlink(t.TempDir(), link); err != nil {
		t.Skip(err)
	}
	req := asksWith("use this tool", `{"path":"`+link[1:]+`"}`)
	req.Folder = ""
	post(t, b, stub, req)
	if sent := ch.sendRepliesSnapshot(); len(sent) != 1 || !strings.Contains(sent[0].Text, "path:\n│ "+link[1:]) || strings.Contains(sent[0].Text, "is a link") {
		t.Errorf("sent %+v", sent)
	}
}

// A card whose input is in a file still names the tool and the files, and has T3's warning.
func TestACardWithAFileSaysWhatItIsAbout(t *testing.T) {
	b, ch, stub, _ := inputSession(t)
	post(t, b, stub, asksWith("file change", `{"tool":"mcp__a__b","files":"edit x.go\nedit y.go","diff":"`+strings.Repeat("+a\\n", 3000)+`","warning":"It opens the terminal."}`))
	sent := ch.sent()
	if len(sent) != 2 || !strings.Contains(sent[1].args.Text, "tool:\n│ mcp__a__b\nfiles:\n│ edit x.go⟦U+000A⟧edit y.go\nwarning:\n│ It opens the terminal.\n") || strings.Contains(sent[1].args.Text, "+a") {
		t.Errorf("sent %+v", sent)
	}
}

// Two links to long folders are a short name for a place whose full name the system refuses to look at.
func TestALinkWhoseFullNameIsTooLong(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the limit is Linux's")
	}
	work := t.TempDir()
	long := strings.Repeat(strings.Repeat("a", 200)+"/", 11)
	at := work
	for _, link := range []string{"one", "two"} { // in steps, since no single name may be this long
		root, err := os.OpenRoot(at)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(root.MkdirAll(long, 0o700), root.Symlink(long, link), root.Close()); err != nil {
			t.Fatal(err)
		}
		at = filepath.Join(at, link)
	}
	if err := os.Symlink("/outside/secret", filepath.Join(at, "notes.md")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(work, "one", "two", "notes.md")
	if target, err := os.Readlink(path); err != nil || target != "/outside/secret" {
		t.Fatalf("the link says %q: %v", target, err)
	}
	if place := realPlace(path); place != "" {
		t.Errorf("the place is said to be %q", place)
	}
}

// The card of the first one fails after its file, the second one comes, and then the first again: its file isn't the last.
func TestTheCardNamesItsFile(t *testing.T) {
	b, ch, stub, _ := inputSession(t)
	one, two := asksWith("Bash", units(5000)), asksWith("Bash", units(5001))
	one.RequestID, two.RequestID = "one", "two"
	ch.afterSend = func(autoTestSend) { ch.sendErr = errors.New("connection refused") }
	post(t, b, stub, one)
	ch.afterSend, ch.sendErr = nil, nil
	post(t, b, stub, two)
	post(t, b, stub, one)
	names := map[int64]string{}
	for _, sent := range ch.sent() {
		if names[sent.id] = sent.name; sent.args.ReplyTo != nil && !strings.Contains(sent.args.Text, "the file above, "+names[*sent.args.ReplyTo]+".") {
			t.Errorf("the reply to %s reads %q", names[*sent.args.ReplyTo], sent.args.Text)
		}
	}
	if first, last := ch.sent()[0], ch.sent()[1]; len(ch.sent()) != 4 || first.name == last.name {
		t.Errorf("%d sent, the files %s and %s", len(ch.sent()), first.name, last.name)
	}
}
