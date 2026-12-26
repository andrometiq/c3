package main

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	methodOlder    = "orchestration.getOlderSettledThreads"
	methodFind     = "orchestration.searchThreads"
	methodArchived = "orchestration.getArchivedShellSnapshot"
	isPutAway      = `"thread":{"archivedAt":"2026-01-01T00:00:00Z",`
)

// withThreads is a T3 whose list has these threads.
func withThreads(t *testing.T, shell string) (*fakeT3, *runner) {
	t.Helper()
	server := newFakeT3()
	if err := json.Unmarshal([]byte(shell), &server.shell); err != nil {
		t.Fatal(err)
	}
	server.lists = map[string]string{methodArchived: `{"projects":[],"threads":[]}`, methodFind: `{"matches":[]}`}
	return server, newRunner(t.Context(), server, nil)
}

func rows(from, to int) string {
	var all []string
	for i := from; i < to; i++ {
		all = append(all, fmt.Sprintf(`{"id":"t%d","title":"check %d","settledAt":"2026-01-01T00:%02d:00Z"}`, i, i, 59-i%60))
	}
	return strings.Join(all, ",")
}

func idsOf(threads []ipc.T3Thread) (ids []string) {
	for _, thread := range threads {
		ids = append(ids, thread.ID)
	}
	return ids
}

func TestTheListSaysWhereTheOlderThreadsBegin(t *testing.T) {
	for name, test := range map[string]struct {
		shell string
		count int
		older string
	}{
		"nothing at all":          {`{}`, 0, ""},
		"more than fit on a page": {`{"threads":[` + rows(0, 60) + `]}`, 60, ""},
		"none are older":          {`{"threads":[` + rows(0, 8) + `],"olderBefore":"2026-01-01"}`, 8, ""},
		"some are":                {`{"threads":[` + rows(0, 9) + `],"olderBefore":"2026-01-01","hasOlder":true}`, 9, "2026-01-01"},
		"only older ones":         {`{"olderBefore":"2026-01-01","hasOlder":true}`, 0, "2026-01-01"},
	} {
		_, r := withThreads(t, test.shell)
		if answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Threads}); err != nil || len(answer.Threads) != test.count || answer.Older != test.older {
			t.Errorf("%s: %d threads, older %q, %v", name, len(answer.Threads), answer.Older, err)
		}
	}
}

func TestTheOlderThreadsComeInPages(t *testing.T) {
	server, r := withThreads(t, `{"projects":[{"id":"p","workspaceRoot":"/work/one"}],"olderBefore":"2026-01-01","hasOlder":true}`)
	server.lists[methodOlder] = `{"threads":[` + rows(0, olderAtOnce) + `]}`
	answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Older, Cursor: "2026-01-01"})
	if err != nil || len(answer.Threads) != olderAtOnce || answer.Older != "2026-01-01T00:12:00Z t47" {
		t.Fatalf("%d threads, then from %q, %v", len(answer.Threads), answer.Older, err)
	}
	if got := asJSON(server.last()["payload"]); got != `{"before":{"settledAt":"2026-01-01"},"limit":48}` {
		t.Errorf("asked with %s", got)
	}
	server.lists[methodOlder] = `{"threads":[{"id":"last","title":"check","projectId":"p"},{"id":"below","lineage":{"sideChat":true}}]}`
	answer, err = r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Older, Cursor: answer.Older})
	if err != nil || len(answer.Threads) != 1 || answer.Threads[0].Folder != "/work/one" || answer.Older != "" {
		t.Errorf("the last page: %+v, %v", answer, err)
	}
	if got := asJSON(server.last()["payload"]); got != `{"before":{"settledAt":"2026-01-01T00:12:00Z","threadId":"t47"},"limit":48}` {
		t.Errorf("asked with %s", got)
	}
	hidden := strings.Repeat(`{"id":"below","settledAt":"2026-01-01T00:00:00Z","lineage":{"workflowStep":true}},`, olderAtOnce)
	server.lists[methodOlder] = `{"threads":[` + strings.TrimSuffix(hidden, ",") + `]}`
	server.then = map[string]string{methodOlder: `{"threads":[{"id":"last"}]}`}
	if answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Older, Cursor: "2026-01-01"}); err != nil || !slices.Equal(idsOf(answer.Threads), []string{"last"}) {
		t.Errorf("after a page of hidden ones: %+v, %v", answer, err)
	}
	server.lists[methodOlder] = "Unknown thread."
	if _, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Older, Cursor: "2026-01-01"}); err != errStale {
		t.Errorf("a page that T3 refuses: %v", err)
	}
}

func TestTheArchivedThreadsAreListed(t *testing.T) {
	server, r := withThreads(t, `{"projects":[{"id":"p","workspaceRoot":"/work/one"}]}`)
	server.lists[methodArchived] = `{"projects":[],"threads":[{"id":"a","createdAt":"2026-01-01"},{"id":"below","lineage":{"relationshipToParent":"subagent"}},` +
		`{"id":"b","title":"Old bills","projectId":"p","createdAt":"2026-01-02","status":"failed","latestRunCompletedAt":"2026-01-02"}]}`
	answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Archived})
	if want := []string{"b", "a"}; err != nil || !slices.Equal(idsOf(answer.Threads), want) {
		t.Fatalf("listed %v, %v; want %v", idsOf(answer.Threads), err, want)
	}
	if first := answer.Threads[0]; first.State != ipc.T3IsArchived || first.Folder != "/work/one" || first.Title != "Old bills" {
		t.Errorf("the first is %+v", first)
	}
}

func TestFindLooksAtTitlesAndMessages(t *testing.T) {
	const shell = `{"olderBefore":"2026-01-01","hasOlder":true,"threads":[
		{"id":"talk","title":"Something else","createdAt":"2026-03-03"},
		{"id":"title","title":"The Login page, and invoices","createdAt":"2026-03-02"},
		{"id":"half","title":"Only the login","createdAt":"2026-03-01"},
		{"id":"below","title":"login invoice","lineage":{"sideChat":true}}]}`
	const found = `{"matches":[{"threadId":"talk","snippet":"an invoice for the login"},{"threadId":"talk","snippet":"later"},{"threadId":"title","snippet":"both"},
		{"threadId":"below","snippet":"hidden"},{"threadId":"gone","snippet":"unknown"},{"threadId":"old talk","snippet":"long ago"}],
		"threads":[{"id":"old talk","title":"Other"},{"id":"old title","title":"INVOICE and login"},{"id":"branch","title":"By its branch"}]}`
	const archived = `{"threads":[{"id":"put away","title":"login invoice"},{"id":"other","title":"Other"}]}`
	for name, test := range map[string]struct {
		find, archived string
		want           []string
		missing        string
	}{
		"all of it":            {found, archived, []string{"title: both", "old title: ", "put away: ", "talk: an invoice for the login", "old talk: long ago", "branch: "}, ""},
		"no search":            {"It is off.", archived, []string{"title: ", "put away: "}, "T3's search didn't work, so these are only titles."},
		"no archive":           {found, "No.", []string{"title: both", "old title: ", "talk: an invoice for the login", "old talk: long ago", "branch: "}, "The archived threads are missing."},
		"nothing of both":      {"No.", "No.", []string{"title: "}, "T3's search didn't work, so these are only titles. The archived threads are missing."},
		"a T3 without older":   {`{"matches":[{"threadId":"half","snippet":"x"}]}`, archived, []string{"title: ", "put away: ", "half: x"}, ""},
		"no match in messages": {`{"matches":[]}`, `{"threads":[]}`, []string{"title: "}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			server, r := withThreads(t, shell)
			server.lists[methodFind], server.lists[methodArchived] = test.find, test.archived
			answer, err := r.answer(t.Context(), ipc.T3Request{Action: ipc.T3Find, Query: "login Invoice"})
			var got []string
			for _, thread := range answer.Threads {
				got = append(got, thread.ID+": "+thread.Line)
			}
			if err != nil || !slices.Equal(got, test.want) || answer.Text != test.missing {
				t.Errorf("found %q, %q, %v; want %q", got, answer.Text, err, test.want)
			}
			if asked := asJSON(server.taken()[0]["payload"]); asked != `{"limit":50,"olderSettledBefore":"2026-01-01","query":"login Invoice"}` {
				t.Errorf("asked with %s", asked)
			}
		})
	}
	server, r := withThreads(t, `{}`) // one that doesn't know the older ones would refuse the field
	if _, _, err := r.find(t.Context(), "login"); err != nil || asJSON(server.taken()[0]["payload"]) != `{"limit":50,"query":"login"}` {
		t.Errorf("asked %v, %v", server.taken(), err)
	}
}

func (f *fakeT3) did(command string) (count int) {
	for _, one := range f.taken() {
		if one["type"] == command {
			count++
		}
	}
	return count
}

func TestOnlyAThreadAtRestIsArchived(t *testing.T) {
	for name, test := range map[string]struct {
		old, new, agreed string
		text, err        string
		isQuestion, does bool
	}{
		"at rest":                 {text: archiveQuestion, isQuestion: true},
		"agreed":                  {agreed: archiveQuestion, text: archivedNowText, does: true},
		"agreed to another":       {agreed: taskQuestion, text: archiveQuestion, isQuestion: true},
		"at work":                 {old: `{"id":"run:1","status":"completed"}`, new: withRun, agreed: archiveQuestion, err: "it works right now"},
		"an approval":             {old: `"runtimeRequests":[`, new: `"runtimeRequests":[{"kind":"command","status":"pending"}`, agreed: archiveQuestion, err: "it waits for your approval"},
		"a question":              {old: `"runtimeRequests":[`, new: `"runtimeRequests":[{"kind":"user_input","status":"pending"}`, agreed: archiveQuestion, err: "it waits for your answer"},
		"a message waits":         {old: `"completed"}`, new: `"completed"},{"id":"run:2","status":"queued"}`, agreed: archiveQuestion, err: "a message waits in it"},
		"two that T3 holds back":  {old: `"completed"}`, new: `"completed"},{"id":"run:2","status":"queued","queueHeld":true},{"id":"run:3","status":"queued","queueHeld":true}`, agreed: archiveQuestion, err: "2 messages wait in it"},
		"background work":         {old: `{"id":"p1",`, new: withTask, agreed: archiveQuestion, err: "still running: npm run dev"},
		"runs that C3 can't read": {old: `"runs":[`, new: `"runs":{},"x":[`, agreed: archiveQuestion, err: errUnclear.Error()},
		"already archived":        {old: `"thread":{`, new: isPutAway, agreed: archiveQuestion, text: archivedNowText},
	} {
		t.Run(name, func(t *testing.T) {
			server, _, adapter := connectedChat(t)
			server.now(test.old, test.new)
			answer, problem := adapter.asks(t, ipc.T3Archive, test.agreed)
			if answer.Text != test.text || problem != test.err || answer.IsQuestion != test.isQuestion {
				t.Errorf("answered %+v, %q", answer, problem)
			}
			if did := server.did("thread.archive"); did != map[bool]int{true: 1}[test.does] || len(server.ended()) > 0 {
				t.Errorf("archived %d times, ended %v", did, server.ended())
			}
		})
	}

	server, _, adapter := connectedChat(t)
	server.now("", "")
	server.refuses(func(map[string]any) error { return t3.ErrLost })
	if answer, problem := adapter.asks(t, ipc.T3Archive, archiveQuestion); !answer.IsUnsure || problem == "" {
		t.Errorf("T3 may have done it: %+v, %q", answer, problem)
	}
	server.refuses(func(map[string]any) error { return context.DeadlineExceeded })
	if answer, _ := adapter.asks(t, ipc.T3Archive, archiveQuestion); !answer.IsUnsure {
		t.Errorf("T3 was too slow: %+v", answer)
	}
	server.refuses(func(map[string]any) error { return &t3.CallError{Reason: "A delegated task runs."} })
	if answer, problem := adapter.asks(t, ipc.T3Archive, archiveQuestion); answer.IsUnsure || problem != "T3 refused it: A delegated task runs." {
		t.Errorf("T3 refused it: %+v, %q", answer, problem)
	}
	shortly(t)
	adapter.members[threadID].handing.Lock() // a message goes in just now
	defer adapter.members[threadID].handing.Unlock()
	if _, problem := adapter.asks(t, ipc.T3Archive, archiveQuestion); problem != errOnItsWay.Error() {
		t.Errorf("during a message: %q", problem)
	}
}

func TestAThreadComesBackOnce(t *testing.T) {
	server, _, adapter := connectedChat(t)
	server.now(`"thread":{`, isPutAway)
	if answer, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "" || answer.Text != backText || server.did("thread.unarchive") != 1 {
		t.Errorf("brought back: %+v, %q", answer, problem)
	}
	server.now("", "")
	if _, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "" || server.did("thread.unarchive") != 1 {
		t.Errorf("twice: %q", problem)
	}
	server.now(`"thread":{`, isPutAway)
	server.refuses(func(map[string]any) error { return &t3.CallError{Reason: "The thread is locked."} })
	if _, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "T3 refused it: The thread is locked." {
		t.Errorf("refused: %q", problem)
	}
	server.refuses(func(map[string]any) error {
		server.projection = atRest // T3's window was faster
		return &t3.CallError{Reason: "It isn't archived."}
	})
	if _, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "" {
		t.Errorf("somebody else was faster: %q", problem)
	}
	server.now(`"thread":{`, isPutAway)
	server.refuses(func(map[string]any) error {
		server.projection = "away"
		return &t3.CallError{Reason: "The thread is locked."}
	})
	if _, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "T3 refused it: The thread is locked." {
		t.Errorf("refused, and then T3 is away: %q", problem)
	}
	server.now(`"thread":{`, `"thread":{"deletedAt":"2026-01-01T00:00:00Z","archivedAt":"2026-01-01T00:00:00Z",`)
	if _, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem != "the thread was deleted" {
		t.Errorf("deleted: %q", problem)
	}
	server.set(func() { server.projection = "away" })
	if answer, problem := adapter.asks(t, ipc.T3Unarchive, ""); problem == "" || answer.IsUnsure {
		t.Errorf("without T3: %+v, %q", answer, problem)
	}
}

func TestAThreadComesBackToTheChatThatPicksIt(t *testing.T) {
	server, chat, adapter := connectedChat(t)
	server.now(`"thread":{`, isPutAway)
	topic := ipc.AttachReq{Op: ipc.OpAttach, Channel: "telegram", ChatID: -100, TopicID: alpha().TopicID, Steal: true}
	pick := ipc.T3Request{Action: ipc.T3Unarchive, ThreadID: "thread:2", Attach: &topic, Open: []ipc.T3Session{{Agent: "claude", ID: "abc"}}}
	if _, err := adapter.answer(t.Context(), pick); err == nil || !strings.Contains(err.Error(), "open in a terminal") || server.did("thread.unarchive") != 0 {
		t.Errorf("a terminal has it: %v", err)
	}
	pick.Open = nil
	if answer, err := adapter.answer(t.Context(), pick); err != nil || server.did("thread.unarchive") != 1 || *chat.attach.TopicID != 5 || !slices.Contains(adapter.store.connected(), "thread:2") {
		t.Errorf("brought back: %+v, %v", answer, err)
	}
	chat.set(func() { chat.isTaken = true })
	pick.ThreadID = "thread:3"
	if _, err := adapter.answer(t.Context(), pick); err == nil || err.Error() != "the thread is back in T3, but isn't connected: someone has it" {
		t.Errorf("a refused claim: %v", err)
	}
}

func TestTheStatusOfAnArchivedThread(t *testing.T) {
	projection, _ := lenient[statusProjection](json.RawMessage(strings.Replace(strings.Replace(atRest, `"thread":{`, isPutAway, 1), `"completed"`, `"running"`, 1)))
	if status := statusOf(projection, nil); status.State != ipc.T3IsArchived || status.CanRestart || status.NeedsUser || status.Since.IsZero() {
		t.Errorf("it is %+v", status)
	}
}
