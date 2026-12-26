package t3

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// shown is T3's list as the client has it, or its error.
func shown(client *running) string {
	shell, err := client.Shell()
	if err != nil {
		return err.Error()
	}
	var names []string
	for _, project := range shell.Projects {
		names = append(names, project.ID+" "+project.WorkspaceRoot)
	}
	for _, thread := range shell.Threads {
		names = append(names, strings.TrimSpace(thread.ID+" "+thread.Title+" "+thread.Status))
	}
	return strings.Join(names, ", ")
}

func (r *running) followsShell(t *testing.T) {
	done := make(chan struct{})
	go func() { defer close(done); r.FollowShell(t.Context()) }()
	t.Cleanup(func() { <-done })
}

const shellStart = `{"kind":"snapshot","snapshot":{"snapshotSequence":7,"archivedThreads":[],"projects":[{"id":"p1","workspaceRoot":"/one"}],
	"threads":[{"id":"a","title":"A","status":"running"},{"id":"b","title":"B","status":"idle"}]}}`

func TestShellIsT3sListAcrossALostConnection(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	var asked []map[string]any
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		round := 0
		fake.set(func() { asked = append(asked, payload); round = len(asked) })
		switch round {
		case 1:
			s.chunk(id, entry(shellStart), entry(`{"kind":"synchronized"}`))
			s.chunk(id, entry(`{"kind":"snapshot","snapshot":{"snapshotSequence":8,"threads":[],"projects":[]},"resolvedRepositoryIdentityRoots":["/one"]}`),
				entry(`{"kind":"thread.updated","sequence":9,"location":"active","thread":{"id":"b","title":"B2","status":"failed"}}`),
				entry(`{"kind":"thread.removed","sequence":10,"location":"active","threadId":"a"}`),
				entry(`{"kind":"project.updated","sequence":11,"project":{"id":"p2","workspaceRoot":"/two"}}`),
				entry(`{"kind":"project.removed","sequence":12,"projectId":"p1"}`))
		case 2:
			if s.chunk(id, entry(`{"kind":"thread.updated","sequence":14,"location":"active","thread":{"id":"c","title":"C","status":"idle"}}`)) {
				eventually(t, "a look at the list before it is whole", func() bool { return fake.count("looked") == 1 })
				s.chunk(id, entry(`{"kind":"synchronized","throughSequence":15}`))
			}
		case 3:
			s.chunk(id, entry(`{"kind":"snapshot-required"}`))
		default:
			s.chunk(id, entry(strings.ReplaceAll(shellStart, `"b"`, `"d"`)))
		}
	})
	client := fake.run()
	if got := shown(client); got != ErrDown.Error() {
		t.Errorf("before T3 told anything: %s", got)
	}
	client.followsShell(t)
	eventually(t, "the changes", func() bool { return shown(client) == "p2 /two, b B2 failed" })
	fake.dropSockets()
	eventually(t, "a list that is out of date", func() bool { return errors.Is(func() error { _, err := client.Shell(); return err }(), ErrDown) })
	eventually(t, "the second stream", func() bool { return fake.count("orchestration.subscribeShell") == 2 })
	fake.set(func() { fake.requests = append(fake.requests, "looked") })
	eventually(t, "what changed meanwhile", func() bool { return shown(client) == "p2 /two, b B2 failed, c C idle" })
	fake.dropSockets()
	eventually(t, "a new list", func() bool { return shown(client) == "p1 /one, a A running, d B idle" })
	fake.set(func() {
		var after []any
		for _, payload := range asked {
			after = append(after, payload["afterSequence"])
			if payload["omitOlderSettled"] != true || payload["omitIdleSubagents"] != true || payload["requestCompletionMarker"] != true {
				t.Errorf("asked with %v", payload)
			}
		}
		if got := fmt.Sprint(after); got != "[<nil> 12 15 <nil>]" {
			t.Errorf("asked for what came after %s", got)
		}
	})
}

func TestWhatShellCannotReadCostsNothingElse(t *testing.T) {
	for name, test := range map[string]struct{ entries, want string }{
		"a field of another type":  {`{"kind":"thread.updated","sequence":8,"thread":{"id":"b","status":["idle"],"title":"B2"}}`, "p1 /one, a A running, b B2, z"},
		"a thread without an id":   {`{"kind":"thread.updated","sequence":8,"thread":{"title":"B2"}}`, "p1 /one, a A running, b B idle, z"},
		"no thread":                {`{"kind":"thread.updated","sequence":8}`, "p1 /one, a A running, b B idle, z"},
		"a kind that is new":       {`{"kind":"thread.praised","sequence":8,"thread":{"id":"b"}}`, "p1 /one, a A running, b B idle, z"},
		"something else":           {`"hello"`, "p1 /one, a A running, b B idle, z"},
		"a list without its parts": {`{"kind":"snapshot","snapshot":{"snapshotSequence":9,"threads":{}}}`, errUnreadable.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			fake.serves(func(s *socket, id, method string, _ map[string]any) {
				if method != "orchestration.subscribeShell" {
					s.exit(id, `{"_tag":"Success","value":{}}`)
				} else if fake.count(method) == 1 {
					s.chunk(id, entry(shellStart))
					s.chunk(id, entry(test.entries), entry(`{"kind":"thread.updated","sequence":10,"thread":{"id":"z"}}`))
				}
			})
			client := fake.run()
			client.followsShell(t)
			eventually(t, test.want, func() bool { return shown(client) == test.want })
			if _, off := client.Offers(); len(off) > 0 || client.Call(t.Context(), "any", nil, nil) != nil {
				t.Errorf("it turned off %v, or ended the connection", off)
			}
		})
	}
}

func TestShellKnowsWhereTheOlderThreadsBegin(t *testing.T) {
	for older, want := range map[string]string{
		`{"before":"2026-01-01","asOfSequence":7,"counts":[]}`:                                       "2026-01-01 false",
		`{"before":"2026-01-01","counts":[{"projectId":"a","count":0},{"projectId":"b","count":2}]}`: "2026-01-01 true",
		`"none"`: " false",
		`null`:   " false",
	} {
		var list shellList
		err := list.take([]byte(strings.Replace(shellStart, `"archivedThreads"`, `"olderSettled":`+older+`,"archivedThreads"`, 1)))
		if got := fmt.Sprint(list.shell.OlderBefore, " ", list.shell.HasOlder); got != want || err != nil || len(list.shell.Threads) != 2 {
			t.Errorf("%s: %q, %v; want %q", older, got, err, want)
		}
	}
}

func TestShellSaysThatT3RefusesIt(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		if fake.count(method) == 1 {
			s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"X","message":"no"}}]}`)
			return
		}
		eventually(t, "a look at the refusal", func() bool { return fake.count("looked") == 1 })
		s.chunk(id, entry(shellStart))
	})
	client := fake.run()
	client.followsShell(t)
	eventually(t, "the refusal", func() bool { return strings.Contains(shown(client), "T3 refused orchestration.subscribeShell") })
	fake.set(func() { fake.requests = append(fake.requests, "looked") })
	eventually(t, "the list", func() bool { return strings.HasPrefix(shown(client), "p1 /one") })
}
