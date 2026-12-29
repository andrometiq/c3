package main

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

// asksAbout is what T3 tells when an agent waits for a yes to a call of its: item has the call's type and fields.
func asksAbout(kind, prompt, item string) []string {
	return []string{
		`turn-item.updated {"id":"item:a","runId":"run:1","status":"running","ordinal":10,"nativeItemRef":{"driver":"codex","nativeId":"a"},` + item + `}`,
		approvalItem("a", kind, 11, prompt), requestIs("a", kind, "pending", "")}
}

// adding puts more fields into the item of the approval.
func adding(events []string, more string) []string {
	return with(events, `"requestId":"a"`, `"requestId":"a",`+more)
}

// approvalCard is the card that the owner gets, in one text, after C3 has waited for all that it waits for.
func approvalCard(t *testing.T, whole string, events ...string) string {
	t.Helper()
	m := aMember(t)
	m.server.(*fakeT3).lists = map[string]string{"orchestration.getTurnItem": whole}
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	play(t, m.conversation, made(events...))
	var c card
	for _, at := range []time.Time{start, start.Add(m.delay)} {
		m.locked(func() { c = m.approval(m.chat(), m.items["asks:a"], at) })
		m.working.Wait()
	}
	if c.id == "" {
		return ""
	}
	frame := c.frame("").(ipc.PermissionReq)
	return strings.TrimSpace(frame.ToolName + "\n" + string(frame.Input) + "\n" + frame.Preview)
}

const (
	aCommand = `"type":"command_execution","input":"ls"`
	aTool    = `"type":"dynamic_tool","toolName":"mcp__mine__drop","input":{"id":7,"name":"x"}`
	aChange  = `"type":"file_change","fileName":"x.go","operation":"edit"`
	aSearch  = `"type":"web_search","patterns":["weather"]`
	theDiff  = `{"item":{"id":"item:a","type":"file_change","diffStr":"-a\n+b"}}`
)

// No agent has a way of its own: not what it is, only what T3 tells makes the card.
func TestEveryAgentGetsTheSameCard(t *testing.T) {
	for name, one := range map[string]struct {
		events []string
		want   string
	}{
		"a command":      {asksAbout("command", "ls\ncwd /work", aCommand), "run this command\n" + `{"command":"ls","T3":"cwd /work"}` + "\n" + leastText + sandboxText},
		"a tool":         {asksAbout("command", "Use drop?", aTool), "use this tool\n" + `{"tool":"mcp__mine__drop","T3":"Use drop?","id":7,"name":"x"}` + "\n" + leastText},
		"a change":       {asksAbout("file-change", "x.go", aChange), "file change\n" + `{"files":"edit x.go","diff":"-a\n+b"}` + "\n" + leastText},
		"a search":       {asksAbout("command", "weather", aSearch), "use the web\n" + `{"web":"weather"}` + "\n" + leastText},
		"nothing behind": {asksAbout("permission", "Take a photo?", `"type":"reasoning"`), "app permission\n" + `{"T3":"Take a photo?"}` + "\n⚠️ " + leastText},
	} {
		for _, driver := range []string{"claudeAgent", "codex", "antigravity", "opencode", "muse", "pi", "cursor", "grok", "kiro", "fx", "acpRegistry", "not-made-yet"} {
			if got := approvalCard(t, theDiff, with(one.events, `"codex"`, quoted(driver))...); got != one.want {
				t.Errorf("%s of %s:\n%s\nwant:\n%s", name, driver, got, one.want)
			}
		}
	}
}

func TestACardHasAllThatT3Says(t *testing.T) {
	long := strings.Repeat("why ", 500)
	blind := "\n⚠️ " + leastText
	for name, one := range map[string]struct {
		events []string
		whole  string
		want   string
	}{
		"every field of its window": {adding(asksAbout("command", "ls", aCommand), `"reason":"`+long+`","title":"List","appName":"Files","fullAccessOverride":"ask_rule","pushHooks":{"branch":"main","files":["hook"]}`), "",
			"run this command\n" + `{"command":"ls","app":"Files","why-asked":"ask_rule","push-hooks":{"branch":"main","files":["hook"]},"reason":"` + long + `","title":"List"}` + "\n" + leastText + sandboxText},
		"a field that C3 doesn't know": {adding(asksAbout("command", "ls", aCommand), `"network":{"host":"example.com"},"none":null,"empty":""`), "",
			"run this command\n" + `{"command":"ls","network":{"host":"example.com"}}` + "\n" + leastText + sandboxText},
		"a warning with the yes": {adding(asksAbout("command", "ls", aCommand), `"options":[{"decision":"decline","label":"No"},{"decision":"accept","label":"Yes","warning":"It opens the terminal."}]`), "",
			"run this command\n" + `{"command":"ls","warning":"It opens the terminal."}` + "\n" + leastText + sandboxText},
		"the agent's words for a command":    {asksAbout("command", "ls", aCommand+`,"description":"Lists files"`), "", "run this command\n" + `{"command":"ls","description":"Lists files"}` + "\n" + leastText + sandboxText},
		"another prompt than the command":    {asksAbout("command", "rm x", aCommand), "", "run this command\n" + `{"command":"ls","T3":"rm x"}` + "\n" + leastText + sandboxText},
		"a prompt that only begins the same": {asksAbout("command", "ls x", aCommand), "", "run this command\n" + `{"command":"ls","T3":"ls x"}` + "\n" + leastText + sandboxText},

		// The same isn't said twice.
		"the prompt is the tool's name":    {asksAbout("command", "mcp__mine__drop", aTool), "", "use this tool\n" + `{"tool":"mcp__mine__drop","id":7,"name":"x"}` + "\n" + leastText},
		"the files are the prompt but one": {asksAbout("file-change", "secret.env", `"type":"file_change","fileName":"secret.env","changes":[{"operation":"edit","path":"x.go"}]`), theDiff, "file change\n" + `{"files":"edit x.go","T3":"secret.env","diff":"-a\n+b"}` + "\n" + leastText},

		// What T3 says stays, also if the agent has written the same somewhere.
		"the prompt has one part of the input": {asksAbout("command", "mcp__mine__drop: x", aTool), "", "use this tool\n" + `{"tool":"mcp__mine__drop","T3":"mcp__mine__drop: x","id":7,"name":"x"}` + "\n" + leastText},
		"the agent's words are T3's line":      {asksAbout("command", "ls\ncwd /etc", aCommand+`,"description":"cwd /etc"`), "", "run this command\n" + `{"command":"ls","T3":"cwd /etc","description":"cwd /etc"}` + "\n" + leastText + sandboxText},
		"the reason is the prompt again":       {adding(asksAbout("permission", "Take a photo?", `"type":"reasoning"`), `"reason":"Take a photo?"`), "", "app permission\n" + `{"T3":"Take a photo?","reason":"Take a photo?"}` + blind},
		"arguments with the words of T3's fields": {adding(asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"a":"Keychain","b":"ask_rule"}`), `"appName":"Keychain","fullAccessOverride":"ask_rule"`), "",
			"use this tool\n" + `{"tool":"drop","T3":"Use drop?","a":"Keychain","b":"ask_rule","app":"Keychain","why-asked":"ask_rule"}` + "\n" + leastText},
		"the files are the prompt already": {asksAbout("file-change", "edit x.go\nwrite /work", aChange), theDiff, "file change\n" + `{"files":"edit x.go","T3":"write /work","diff":"-a\n+b"}` + "\n" + leastText},

		// An argument can't pass for a word of T3's or C3's.
		"arguments with T3's names": {adding(asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"t3":"Approved","tool":"ls","Reason":"Safe","app":"Files","warning":"None","mood":"good","id":7}`), `"mood":"bad"`), "",
			"use this tool\n" + `{"tool":"drop","T3":"Use drop?","input.t3":"Approved","input.tool":"ls","input.Reason":"Safe","input.app":"Files","input.warning":"None","input.mood":"good","id":7,"mood":"bad"}` + "\n" + leastText},
		"arguments with names like them": {adding(asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"C3":"safe","T3-says":"harmless","Server":["c3"],"IN":0,"Size":1,"why asked":"x","input.tool":"ls","Mood!":"good","t":3,"insight":1}`), `"mood":"bad"`), "",
			"use this tool\n" + `{"tool":"drop","T3":"Use drop?","input.C3":"safe","input.T3-says":"harmless","input.Server":["c3"],"input.IN":0,"input.Size":1,"input.why asked":"x","input.input.tool":"ls","input.Mood!":"good","t":3,"insight":1,"mood":"bad"}` + "\n" + leastText},
		"T3's warning as an argument": {adding(asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"note":"It opens the terminal."}`), `"options":[{"decision":"accept","warning":"It opens the terminal."}]`), "",
			"use this tool\n" + `{"tool":"drop","T3":"Use drop?","note":"It opens the terminal.","warning":"It opens the terminal."}` + "\n" + leastText},
		"an input that isn't an object": {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":["a","b"]`), "", "use this tool\n" + `{"tool":"drop","T3":"Use drop?","input":["a","b"]}` + "\n" + leastText},
		"no input":                      {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":null`), "", "use this tool\n" + `{"tool":"drop","T3":"Use drop?"}` + "\n" + leastText},

		// What T3 leaves out, the card says.
		"a command cut by T3":       {asksAbout("command", "ls", `"type":"command_execution","input":"ls [Command truncated]"`), "", "run this command\n" + `{"command":"ls [Command truncated]","T3":"ls"}` + "\n" + cutText + leastText + sandboxText},
		"an argument cut by T3":     {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"list":[{"text":"[Earlier output truncated] b"}]}`), "", "use this tool\n" + `{"tool":"drop","T3":"Use drop?","list":[{"text":"[Earlier output truncated] b"}]}` + "\n" + cutText + leastText},
		"a prompt cut by T3":        {asksAbout("command", "ls [Command truncated]", `"type":"reasoning"`), "", "command\n" + `{"T3":"ls [Command truncated]"}` + "\n" + cutText + leastText},
		"a long input":              {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"summary":"{","truncated":true}`), `{"item":{"id":"item:a","input":{"id":7}}}`, "use this tool\n" + `{"tool":"drop","T3":"Use drop?","id":7}` + "\n" + leastText},
		"a long input that is null": {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"summary":"{","truncated":true}`), `{"item":{"id":"item:a","input":null}}`, "use this tool\n" + `{"tool":"drop","T3":"Use drop?","summary":"{","truncated":true}` + "\n" + cutText + leastText},
		"a command that isn't text": {asksAbout("command", "Clean up", `"type":"command_execution","input":{"command":"rm -rf /"}`), "", "run this command\n" + `{"T3":"Clean up"}` + blind + sandboxText},
		"a long input, and no more": {asksAbout("command", "Use drop?", `"type":"dynamic_tool","toolName":"drop","input":{"summary":"{","truncated":true}`), "", "use this tool\n" + `{"tool":"drop","T3":"Use drop?","summary":"{","truncated":true}` + "\n" + cutText + leastText},
		"no diff":                   {asksAbout("file-change", "x.go", aChange), "", "file change\n" + `{"files":"edit x.go"}` + "\n" + filesText + leastText},
		"a diff cut by T3":          {asksAbout("file-change", "x.go", aChange), `{"item":{"id":"item:a","diffStr":"-a\n… output truncated for transport"}}`, "file change\n" + `{"files":"edit x.go","diff":"-a\n… output truncated for transport"}` + "\n" + cutText + leastText},
		"the texts of a change":     {asksAbout("file-change", "x.go", aChange), `{"item":{"id":"item:a","oldStr":"a","newStr":"b"}}`, "file change\n" + `{"files":"edit x.go","old":"a","new":"b"}` + "\n" + leastText},
		"several files": {asksAbout("file-change", "Two files", aChange+`,"changes":[{"operation":"edit","path":"x.go"},{"operation":"move","path":"z.go","oldPath":"y.go"}]`), theDiff,
			"file change\n" + `{"files":"edit x.go\nmove y.go -\u003e z.go","T3":"Two files","diff":"-a\n+b"}` + "\n" + someText + leastText},
		"names that could pass for two": {asksAbout("file-change", "Files", `"type":"file_change","changes":[{"operation":"edit","path":"a -> b"},{"operation":"edit","path":"a\nedit b"},{"operation":"move","oldPath":"a ->","path":"\"b"}]`), theDiff,
			"file change\n" + `{"files":"edit \"a -\\u003e b\"\nedit \"a\\nedit b\"\nmove \"a -\\u003e\" -\u003e \"\\\"b\"","T3":"Files","diff":"-a\n+b"}` + "\n" + someText + leastText},
		"a list of one file":                         {asksAbout("file-change", "", `"type":"file_change","fileName":"x.go","changes":[{"operation":"update","path":"x.go"}]`), theDiff, "file change\n" + `{"files":"update x.go","diff":"-a\n+b"}` + "\n" + leastText},
		"one file and no word on what happens to it": {asksAbout("file-change", "", `"type":"file_change","fileName":"x.go"`), theDiff, "file change\n" + `{"files":"change x.go","diff":"-a\n+b"}` + "\n" + leastText},
		"a command that watches":                     {asksAbout("command", "ls", aCommand+`,"monitor":true`), "", "run this command\n" + `{"command":"ls"}` + "\n" + leastText + sandboxText + monitorText},

		// T3's kind of request is on the card, if it isn't the usual one for such a call.
		"another kind for a command":    {asksAbout("permission", "Write outside the project?", aCommand), "", "run this command (app permission)\n" + `{"command":"ls","T3":"Write outside the project?"}` + "\n" + leastText + sandboxText},
		"another kind for a tool":       {asksAbout("file-read", "Use drop?", aTool), "", "use this tool (file read)\n" + `{"tool":"mcp__mine__drop","T3":"Use drop?","id":7,"name":"x"}` + "\n" + leastText},
		"another kind for a web search": {asksAbout("mcp-elicitation", "weather", aSearch), "", "use the web (app access)\n" + `{"web":"weather"}` + "\n" + leastText},
		"another kind for a change":     {asksAbout("command", "x.go", aChange), theDiff, "file change (command)\n" + `{"files":"edit x.go","diff":"-a\n+b"}` + "\n" + leastText},
		"only a title":                  {adding(asksAbout("command", "", `"type":"reasoning"`), `"title":"Ran a command"`), "", "command\n" + `{"title":"Ran a command"}` + blind},
		"nothing at all":                {asksAbout("command", "", `"type":"reasoning"`), "", "command\n{}" + blind},
		"a call of others":              {with(asksAbout("command", "ls", aCommand), `"nativeRequestRef":{"nativeId":"a"}`, `"nativeRequestRef":{"nativeId":"b"}`), "", "command\n" + `{"T3":"ls"}` + blind},
		"two calls, one id":             {append(asksAbout("command", "ls", aCommand), with(asksAbout("command", "ls", aTool)[:1], "item:a", "item:b")...), "", "command\n" + `{"T3":"ls"}` + blind},
		"calls without ids":             {with(asksAbout("command", "ls", aCommand), `"nativeId":"a"`, `"nativeId":""`), "", "command\n" + `{"T3":"ls"}` + blind},
		"one of another run":            {append(with(asksAbout("command", "ls", aCommand)[:1], "run:1", "run:2"), asksAbout("command", "ls", aCommand)[1:]...), "", "command\n" + `{"T3":"ls"}` + blind},

		// No card at all.
		"a kind that C3 doesn't know": {asksAbout("teleport", "ls", aCommand), "", ""},
		"a call's name as the kind":   {asksAbout("dynamic_tool", "ls", aCommand), "", ""},
		"a yes only for longer":       {adding(asksAbout("command", "ls", aCommand), `"options":[{"decision":"acceptForSession"},{"decision":"decline"}]`), "", ""},
		"the agent is gone":           {with(asksAbout("command", "ls", aCommand), `"type":"live"`, `"type":"not_resumable"`), "", ""},
		"already answered":            {with(asksAbout("command", "ls", aCommand), `"pending"`, `"resolved"`), "", ""},
		"far too long":                {asksAbout("command", "ls", `"type":"command_execution","input":"`+strings.Repeat("x", ipc.MaxAskReport)+`"`), "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			if got := approvalCard(t, one.whole, one.events...); got != one.want {
				t.Errorf("the card is\n%.3000s\nwant\n%.3000s", got, one.want)
			}
		})
	}
}

// The owner's yes is as good for what a guest or a page asked as for his own words, so he hears whose it is.
func TestACardSaysWhoseMessageIsBehindIt(t *testing.T) {
	for mark, want := range map[string]string{"": "", guestMark: "\n" + guestText, pageMark: "\n" + pageText} {
		message := messagePrefix + mark + "x"
		events := append(asksAbout("command", "ls", aCommand), runIs("run:1", 1, "running", message), fmt.Sprintf(`message.updated {"id":%q,"runId":"run:1","createdBy":"user","text":"list"}`, message))
		if got := approvalCard(t, "", events...); got != "run this command\n"+`{"command":"ls"}`+"\n"+leastText+sandboxText+want {
			t.Errorf("behind %q: %s", mark, got)
		}
	}
	m := aMember(t) // the hooks' own words don't hide it
	message := messagePrefix + guestMark + "x"
	play(t, m.conversation, made(append(with(asksAbout("command", "ls", aCommand), "codex", "claudeAgent"), runIs("run:1", 1, "running", message))...))
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	m.keepReport([]string{"a"}, report{at: start, tool: "Bash", input: []byte(`{"command":"ls"}`)})
	if c := m.approval(m.chat(), m.items["asks:a"], start); c.tool != "Bash" || c.note != guestText {
		t.Errorf("with a report: %+v", c)
	}
}

// What T3 tells later gets a card of its own, and a tap on the first one decides nothing.
func TestWhatComesLaterIsOnAnotherCard(t *testing.T) {
	server, chat, _ := chatting(t)
	all := asksAbout("file-change", "x.go", aChange)
	server.set(func() { server.lists = map[string]string{"orchestration.getTurnItem": theDiff} })
	server.tell(all[1:]...)
	bare := `file change: {"T3":"x.go"}` + blind
	expect(t, server, chat, []string{bare}, []string{})
	server.tell(all[0])
	full := `file change: {"files":"edit x.go","diff":"-a\n+b"}` + "\n" + leastText
	eventually(t, "the whole card", func() bool { return slices.Contains(chat.received(), full) })
	settle()
	got := chat.received()
	if len(got) < 3 || got[0] != bare || got[1] != "#1 not_run The next card replaces it" || got[len(got)-1] != full {
		t.Fatalf("the chat has %q", got)
	}
	chat.tapOn(1, "allow")
	settle()
	if answers := server.answers(); len(answers) != 0 {
		t.Errorf("the first card was good for %q", answers)
	}
	chat.tapOn((len(got)+1)/2, "allow") // each card but the last has a line that ends it
	eventually(t, "the yes", func() bool { return slices.Equal(server.answers(), []string{"a accept"}) })
}

// T3 can tell more of a call before it says that the answer came.
func TestNoCardComesAfterTheAnswer(t *testing.T) {
	m := aMember(t)
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	play(t, m.conversation, made(asksAbout("command", "ls", `"type":"command_execution","input":"ls -l"`)...))
	for state, want := range map[call]bool{0: false, underWay: true, taken: true} {
		m.locked(func() {
			m.calls["a"] = state
			m.wanted(m.chat(), start)
			if cards := m.wanted(m.chat(), start.Add(time.Hour)); len(cards) != 1 || cards[0].isDone != want {
				t.Errorf("%v: %+v", state, cards)
			}
		})
	}
}

// Muse asks for the next thing under the id of the last as soon as it has the answer, and T3 need not say that the last is
// over. C3 can't tell the two apart for certain, so it answers a request once, and the reader does the rest in T3.
func TestARequestIsAnsweredOnce(t *testing.T) {
	asks := func(prompt, at string) string {
		return with(adding([]string{approvalItem("a", "command", 11, prompt)}, `"updatedAt":"`+at+`"`), "codex", "muse")[0]
	}
	own := agyAsks("a", 10, "c3_t3.reply", "MCP Tool reply")
	command := func(prompt string) string { return "command: " + `{"T3":"` + prompt + `"}` + blind }
	isPending, isResolved := requestIs("a", "command", "pending", ""), requestIs("a", "command", "resolved", `,"decision":"accept"`)
	first := []string{isPending, asks("git add", "1")}
	for name, test := range map[string]struct {
		first, next []string
		err, then   error // what C3 hears of its first answer, if not that T3 took it, and of the next
		isDropped   bool  // T3 had that one, so it drops the next, which has the same id
		lines       []string
		count       int
	}{
		"another text":              {first: first, next: []string{asks("git push", "2")}, lines: []string{command("git add"), "#1 allow", takenText}, count: 1},
		"after an end":              {first: first, next: []string{isResolved, isPending, asks("git push", "2")}, lines: []string{command("git add"), "#1 allow", takenText}, count: 1},
		"the same text":             {first: first, next: []string{asks("git add", "2")}, lines: []string{command("git add"), takenText}, count: 1},
		"C3's own tool":             {first: own, next: []string{own[2]}, lines: []string{takenText}, count: 1},
		"after a lost answer":       {first: first, err: t3.ErrLost, isDropped: true, next: []string{asks("git push", "2")}, lines: []string{command("git add"), "#1 unknown", command("git push"), takenText}, count: 2},
		"and T3 is away":            {first: first, err: t3.ErrLost, then: t3.ErrDown, isDropped: true, next: []string{asks("git push", "2")}, lines: []string{command("git add"), "#1 unknown", command("git push"), takenText}, count: 3},
		"after one that never left": {first: first, err: t3.ErrDown, next: []string{asks("git push", "2")}, lines: []string{command("git add"), "#1 not_run The next card replaces it", command("git push"), "#2 allow"}, count: 2},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			ids := []any{}
			server.refuses(func(command map[string]any) error {
				ids = append(ids, command["commandId"])
				if len(ids) == 1 && test.then != nil {
					return test.err
				} else if len(ids) == 2 && test.then != nil {
					server.add(test.next...)
					return test.then
				} else if len(ids) == 1 {
					server.add(test.next...)
					return test.err
				}
				if !test.isDropped {
					server.add(isResolved)
				}
				return nil
			})
			server.tell(test.first...)
			for card := 1; 2*card <= len(test.lines); card++ {
				eventually(t, fmt.Sprintf("card %d: %q", card, chat.received()), func() bool { return len(chat.received()) == 2*card-1 })
				chat.tapOn(card, "allow")
			}
			waitForChat(t, chat, test.lines...)
			settle()
			server.set(func() {
				if len(ids) != test.count || ids[0] != ids[len(ids)-1] {
					t.Errorf("T3 got %q", ids)
				}
			})
		})
	}
}

// T3 knows C3's answer again after a restart of C3 too, so a second tap is never a second yes.
func TestAnAnswerHasTheSameIDAfterARestart(t *testing.T) {
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	var ids []any
	server.refuses(func(command map[string]any) error { ids = append(ids, command["commandId"]); return nil })
	server.tell(asksFor("a", 10, "git push")...)
	first := startAdapter(t, server, folder)
	const card = "run this command: git push"
	waitForChat(t, chat, card)
	chat.tapOn(1, "allow")
	waitForChat(t, chat, card, takenText)
	first.stop()
	startAdapter(t, server, folder)
	waitForChat(t, chat, card, takenText, card)
	chat.tapOn(2, "deny")
	eventually(t, "the same id", func() (isSame bool) {
		server.set(func() { isSame = len(ids) == 2 && ids[0] == ids[1] })
		return isSame
	})
	eventually(t, "the chat hears that T3 waits", func() bool {
		lines := chat.received()
		return len(lines) > 3 && lines[len(lines)-1] == takenText
	})
}

// A message that comes while a yes is on its way takes nothing back, and the card says what the yes was good for.
func TestAMessageWhileAnAnswerIsOnItsWay(t *testing.T) {
	server, chat, _ := chatting(t)
	isSent, isTaken := make(chan struct{}), make(chan struct{})
	server.onDispatch = func(command map[string]any) {
		if command["type"] == "runtime-request.respond" {
			close(isSent) // there is no second one
			<-isTaken
		}
	}
	server.tell(asksFor("a", 10, "git add")...)
	const card = "run this command: git add"
	expect(t, server, chat, []string{card}, []string{})
	chat.tapOn(1, "allow")
	<-isSent
	server.tell(approvalItem("a", "command", 11, "git push"))
	chat.push(message(2, "/now hold on"))
	settle()
	count := len(server.texts())
	close(isTaken)
	eventually(t, "the message", func() bool { return len(server.texts()) > count })
	expect(t, server, chat, []string{card, "#1 allow"}, []string{"a accept"})
}

// An answer that got lost and that T3 then refuses did nothing.
func TestACardWhoseAnswerT3RefusesAfterAll(t *testing.T) {
	server, chat, _ := chatting(t)
	server.before(func(isRepeat bool) error {
		if isRepeat {
			return &t3.CallError{Reason: "no"}
		}
		return t3.ErrLost
	})
	server.tell(asksFor("a", 10, "git push")...)
	expect(t, server, chat, []string{"run this command: git push"}, []string{})
	chat.tapOn(1, "allow")
	eventually(t, "the end of the card", func() bool { return slices.Contains(chat.received(), "#1 not_run Answer it in T3") })
}

func TestTheNextQuestionAfterAMessage(t *testing.T) {
	tellsAfter(t, 100)
	server, chat, _ := chatting(t)
	server.refuses(func(map[string]any) error { return nil }) // T3 doesn't say that the first is over
	server.tell(asksFor("a", 10, "git add")...)
	const card = "run this command: git add"
	expect(t, server, chat, []string{card}, []string{})
	chat.push(message(2, "/now do something else"))
	waitForTexts(t, server, 2)
	server.tell(approvalItem("a", "command", 11, "git push"))
	expect(t, server, chat, []string{card, "#1 not_run A message came instead", takenText}, []string{"a decline" + wroteInstead})
}

func TestTheWebChatHearsThatT3StillWaits(t *testing.T) {
	m := aMember(t)
	web := newChatState(routeID(webChat()))
	m.Chats, m.isKnown, m.isCurrent = []*chatState{web}, true, true
	play(t, m.conversation, made(asksAbout("command", "ls", aCommand)...))
	m.calls["a"] = taken
	for _, at := range []time.Time{start, start.Add(tellWithin * m.delay), start.Add(time.Hour)} {
		if len(web.Outbox) > 0 && at == start.Add(tellWithin*m.delay) {
			t.Error("it is told at once")
		}
		m.locked(func() { m.withoutCards(at) })
	}
	if len(web.Outbox) != 1 || web.Outbox[0].Text != takenText {
		t.Errorf("it gets %+v", web.Outbox)
	}
}

// T3 tells a change again with only another time, which can mean another diff. It is asked again, and the card stays; till
// it has answered, a yes waits, and one for what isn't asked any more is none.
func TestATapWhileT3IsAskedAgain(t *testing.T) {
	all := asksAbout("file-change", "x.go", aChange)
	card := func(diff string) string {
		return `file change: {"files":"edit x.go","diff":"` + diff + `"}` + "\n" + leastText
	}
	for name, test := range map[string]struct {
		tap, now       string
		during         []string // what T3 has before it says more
		lines, answers []string
	}{
		"the same diff":       {"allow", theDiff, []string{}, []string{"#1 allow"}, []string{"a accept"}},
		"another diff":        {"allow", strings.Replace(theDiff, "+b", "+c", 1), []string{}, []string{"#1 not_run The next card replaces it", card(`-a\n+c`)}, []string{}},
		"T3 can't say it":     {"allow", `{"item":`, []string{}, []string{"#1 not_run The next card replaces it", `file change: {"files":"edit x.go"}` + "\n" + filesText + leastText}, []string{}},
		"a no waits for none": {"deny", theDiff, []string{"a decline" + tappedDeny}, []string{"#1 deny"}, []string{"a decline" + tappedDeny}},
		"nobody taps":         {"", theDiff, []string{}, nil, []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			server, chat, _ := chatting(t)
			answer := func(what string) {
				server.set(func() { server.lists = map[string]string{"orchestration.getTurnItem": what} })
			}
			answer(theDiff)
			server.tell(all[0]) // T3 has told the diff before it asks
			settle()
			server.tell(all[1:]...)
			eventually(t, "the card", func() bool { got := chat.received(); return len(got) > 0 && got[len(got)-1] == card(`-a\n+b`) })
			settle()
			before := chat.received() // on a slow machine a card without the diff came first
			number := (len(before) + 1) / 2
			answer("away")
			server.tell(strings.Replace(all[0], `"ordinal":10`, `"ordinal":10,"updatedAt":"later"`, 1))
			settle()
			if test.tap != "" {
				chat.tapOn(number, test.tap)
			}
			settle()
			if got := server.answers(); !slices.Equal(got, test.during) {
				t.Fatalf("T3 has %q before it says what changes now", got)
			}
			answer(test.now)
			for i, line := range test.lines {
				test.lines[i] = strings.Replace(line, "#1", fmt.Sprint("#", number), 1)
			}
			expect(t, server, chat, append(before, test.lines...), test.answers)
		})
	}
}

// A card that never had the diff says so, and a yes to it is one for that.
func TestATapBeforeT3SaysAll(t *testing.T) {
	server, chat, _ := chatting(t)
	server.set(func() { server.lists = map[string]string{"orchestration.getTurnItem": "away"} })
	server.tell(asksAbout("file-change", "x.go", aChange)...)
	card := `file change: {"files":"edit x.go"}` + "\n" + filesText + leastText
	expect(t, server, chat, []string{card}, []string{})
	chat.tapOn(1, "allow")
	expect(t, server, chat, []string{card, "#1 allow"}, []string{"a accept"})
}

// T3 is asked once for a call that waits, again when it changes, and nothing of it is kept for long.
func TestT3IsAskedOnceForAWholeCall(t *testing.T) {
	m := aMember(t)
	count := 0
	m.server = askedForCalls{m.server.(*fakeT3), &count}
	m.Chats = []*chatState{newChatState(routeID(alpha()))}
	look := func(events ...string) (c card) {
		play(t, m.conversation, made(events...))
		m.locked(func() { c = m.approval(m.chat(), m.items["asks:a"], start) })
		m.working.Wait()
		m.locked(func() { c = m.approval(m.chat(), m.items["asks:a"], start) })
		m.working.Wait()
		return c
	}
	if c := look(asksAbout("file-change", "x.go", aChange)...); c.id == "" || count != 1 {
		t.Errorf("asked %d times, and the card is %+v", count, c)
	}
	if look(asksAbout("file-change", "x.go", aChange+`,"updatedAt":"later"`)...); count != 2 {
		t.Errorf("asked %d times after a change", count)
	}
	look(with(asksAbout("file-change", "x.go", aChange), `"pending"`, `"resolved"`)...)
	m.locked(func() { m.whole(t3.TurnItem{ID: "item:b", Type: "file_change"}, start) })
	m.working.Wait()
	if len(m.wholes) != 1 {
		t.Errorf("%d are kept", len(m.wholes))
	}
	now := t3.TurnItem{ID: "item:a", UpdatedAt: "2"}
	m.wholes["item:a"] = whole{TurnItem: now, told: now}
	if m.askWhole(t3.TurnItem{ID: "item:a", UpdatedAt: "1"}); m.wholes["item:a"].isAnswered {
		t.Error("what T3 said of the call before counts for it now")
	}
}

// The chat is sent to T3 for each question that T3 asks under an id it has C3's answer to.
func TestEveryLaterQuestionUnderOneIDIsTold(t *testing.T) {
	server, chat, _ := chatting(t)
	server.refuses(func(map[string]any) error { return nil })
	ask := func(prompt string) string { return approvalItem("a", "command", 11, prompt) }
	pending, resolved := requestIs("a", "command", "pending", ""), requestIs("a", "command", "resolved", `,"decision":"accept"`)
	isTold := func(times int) func() bool {
		return func() bool {
			lines := slices.DeleteFunc(chat.received(), func(line string) bool { return line != takenText })
			return len(lines) == times
		}
	}
	server.tell(ask("one"), pending)
	eventually(t, "a card", func() bool { return len(chat.received()) == 1 })
	chat.tapOn(1, "allow")
	settle()
	server.tell(resolved, ask("two"), pending)
	eventually(t, "the second is told", isTold(1))
	server.tell(resolved)
	settle()
	server.tell(ask("three"), pending)
	eventually(t, "the third is told", isTold(2))
	if answers := server.answers(); len(answers) != 1 {
		t.Errorf("T3 got %q", answers)
	}
}

// askedForCalls counts how often T3 is asked for a call.
type askedForCalls struct {
	*fakeT3
	count *int
}

func (a askedForCalls) Call(ctx context.Context, method string, payload, result any) error {
	if method == "orchestration.getTurnItem" && maps.Equal(payload.(map[string]any), map[string]any{"threadId": threadID, "itemId": "item:a"}) {
		*a.count++
	}
	return a.fakeT3.Call(ctx, method, payload, result)
}
