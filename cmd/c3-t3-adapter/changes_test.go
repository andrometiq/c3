package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

func changesMember(t *testing.T, diffs map[int64]string, events ...string) (*member, func(item string) (ipc.T3Answer, error)) {
	t.Helper()
	server := newFakeT3()
	server.lists = map[string]string{}
	for turn, resp := range diffs {
		key := "orchestration.getTurnDiff"
		if turn > 0 {
			key = fmt.Sprintf("%s:%d", key, turn)
		}
		server.lists[key] = resp
	}
	m := aMember(t)
	m.server, m.conversation = server, connected()
	m.id, m.Folder = threadID, "/work"
	m.members[threadID] = m
	play(t, m.conversation, made(events...))
	return m, func(item string) (ipc.T3Answer, error) {
		t.Helper()
		return m.runner.answer(t.Context(), ipc.T3Request{Action: ipc.T3Changes, ThreadID: threadID, Chat: m.chat().Route, Item: item})
	}
}

type testRepo struct{ rel, diff string }

func jsonDiff(diff string, repos ...testRepo) string {
	body := map[string]any{"threadId": threadID, "diff": diff}
	if len(repos) > 0 {
		list := make([]map[string]any, 0, len(repos))
		for _, r := range repos {
			list = append(list, map[string]any{"name": r.rel, "repositoryPath": "/work/" + r.rel, "relativePath": r.rel, "diff": r.diff})
		}
		body["repositories"] = list
	}
	raw, _ := json.Marshal(body)
	return string(raw)
}

func oneFileDiff(path, line string) string {
	return fmt.Sprintf("diff --git a/%[1]s b/%[1]s\n--- a/%[1]s\n+++ b/%[1]s\n@@ -1 +1,2 @@\n-old\n+%s\n+more\n", path, line)
}

func TestChanges(t *testing.T) {
	other := newChatState("web/1")
	const sampleDiff = "" +
		"diff --git a/old name.go b/new name.go\n" +
		"similarity index 80%\n" +
		"rename from old name.go\n" +
		"rename to new name.go\n" +
		"--- a/old name.go\n" +
		"+++ b/new name.go\n" +
		"@@ -1 +1,2 @@\n" +
		"-old\n" +
		"+new\n" +
		"+line\n" +
		"diff --git a/dir/gone file.txt b/dir/gone file.txt\n" +
		"deleted file mode 100644\n" +
		"--- a/dir/gone file.txt\t\n" +
		"+++ /dev/null\n" +
		"@@ -1,2 +0,0 @@\n" +
		"-bye\n" +
		"-now\n" +
		"diff --git a/img 1.png b/img 1.png\n" +
		"index 111..222 100644\n" +
		"Binary files a/img 1.png and b/img 1.png differ\n"

	for name, tc := range map[string]struct {
		events    []string
		diffs     map[int64]string
		setup     func(*member)
		item      string
		wantList  string
		wantEmpty bool
		wantOut   string
		wantErr   string
		wantTurns []int64
	}{
		"one repository": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "one") + oneFileDiff("b.go", "two"))},
			wantList:  "a.go +2 −1|b.go +2 −1|",
			wantTurns: []int64{1},
		},
		"several repositories with root empty relativePath and duplicate inner path": {
			events: []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs: map[int64]string{1: jsonDiff("",
				testRepo{"", oneFileDiff("same.go", "ROOT")},
				testRepo{"app", oneFileDiff("same.go", "APP")},
				testRepo{"lib/core", oneFileDiff("same.go", "LIB")},
			)},
			wantList:  "same.go +2 −1|app/same.go +2 −1|lib/core/same.go +2 −1|",
			wantTurns: []int64{1},
		},
		"tap one of duplicate inner paths picks its repository": {
			events: []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs: map[int64]string{1: jsonDiff("",
				testRepo{"", oneFileDiff("same.go", "ROOT")},
				testRepo{"app", oneFileDiff("same.go", "APP")},
			)},
			item:      "run:1\napp/same.go",
			wantOut:   "+APP",
			wantTurns: []int64{1},
		},
		"both diff and repositories": {
			events: []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs: map[int64]string{1: jsonDiff(oneFileDiff("root.go", "ROOT"),
				testRepo{"finch", oneFileDiff("changed.txt", "FINCH")},
			)},
			wantList:  "root.go +2 −1|finch/changed.txt +2 −1|",
			wantTurns: []int64{1},
		},
		"tap from repository when both diff and repositories are filled": {
			events: []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs: map[int64]string{1: jsonDiff(oneFileDiff("root.go", "ROOT"),
				testRepo{"finch", oneFileDiff("changed.txt", "FINCH")},
			)},
			item:      "run:1\nfinch/changed.txt",
			wantOut:   "+FINCH",
			wantTurns: []int64{1},
		},
		"newest run without files falls back to older run": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "c3:msg:2"),
			},
			diffs:     map[int64]string{2: jsonDiff(""), 1: jsonDiff(oneFileDiff("a.go", "x"))},
			wantList:  "a.go +2 −1|",
			wantTurns: []int64{2, 1},
		},
		"refused run in between continues to older run": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "c3:msg:2"),
				runIs("run:3", 3, "completed", "c3:msg:3"),
			},
			diffs:     map[int64]string{3: jsonDiff(""), 2: "Checkpoint ref unavailable", 1: jsonDiff(oneFileDiff("a.go", "x"))},
			wantList:  "a.go +2 −1|",
			wantTurns: []int64{3, 2, 1},
		},
		"all refused says T3 has no record in one plain line": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "c3:msg:2"),
			},
			diffs:     map[int64]string{0: "Checkpoint ref unavailable"},
			wantErr:   "T3 has no record of the changes",
			wantTurns: []int64{2, 1},
		},
		"more than five runs stops after five": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "c3:msg:2"),
				runIs("run:3", 3, "completed", "c3:msg:3"),
				runIs("run:4", 4, "completed", "c3:msg:4"),
				runIs("run:5", 5, "completed", "c3:msg:5"),
				runIs("run:6", 6, "completed", "c3:msg:6"),
				runIs("run:7", 7, "completed", "c3:msg:7"),
			},
			diffs:     map[int64]string{0: jsonDiff(""), 1: jsonDiff(oneFileDiff("old.go", "x")), 2: jsonDiff(oneFileDiff("also-old.go", "x"))},
			wantEmpty: true,
			wantTurns: []int64{7, 6, 5, 4, 3},
		},
		"interrupted and cancelled runs are included": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "interrupted", "c3:msg:2"),
				runIs("run:3", 3, "cancelled", "c3:msg:3"),
			},
			diffs:     map[int64]string{3: jsonDiff(""), 2: jsonDiff(oneFileDiff("part.go", "PART"))},
			wantList:  "part.go +2 −1|",
			wantTurns: []int64{3, 2},
		},
		"tap on interrupted run succeeds": {
			events:    []string{runIs("run:2", 2, "interrupted", "c3:msg:2")},
			diffs:     map[int64]string{2: jsonDiff(oneFileDiff("part.go", "PART"))},
			item:      "run:2\npart.go",
			wantOut:   "+PART",
			wantTurns: []int64{2},
		},
		"group skips foreign, desk, failed and running turns": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "c3:msg:2"+chatMark(other.Route)),
				runIs("run:3", 3, "completed", "typed:1"),
				runIs("run:4", 4, "failed", "c3:msg:4"),
				runIs("run:5", 5, "running", "c3:msg:5"),
			},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "x"))},
			wantList:  "a.go +2 −1|",
			wantTurns: []int64{1},
		},
		"tap on desk turn refused in group without calling T3": {
			events:    []string{runIs("run:1", 1, "completed", "typed:1")},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("desk.go", "x"))},
			item:      "run:1\ndesk.go",
			wantErr:   "T3 doesn't have this change any more",
			wantTurns: []int64{},
		},
		"private chat shows desk turn": {
			events: []string{
				runIs("run:1", 1, "completed", "c3:msg:1"),
				runIs("run:2", 2, "completed", "typed:1"),
			},
			diffs:     map[int64]string{2: jsonDiff(oneFileDiff("desk.go", "x"))},
			setup:     func(m *member) { m.chat().Route = "telegram/100/5" },
			wantList:  "desk.go +2 −1|",
			wantTurns: []int64{2},
		},
		"guest chat refused": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "x"))},
			setup:     func(m *member) { m.chat().HasGuests = true },
			wantErr:   errNotShown.Error(),
			wantTurns: []int64{},
		},
		"lists renamed, deleted, binary and spaces": {
			events:    []string{runIs("run:2", 2, "completed", "c3:msg:1")},
			diffs:     map[int64]string{2: jsonDiff(sampleDiff)},
			wantList:  "new name.go +2 −1|dir/gone file.txt +0 −2|img 1.png|",
			wantTurns: []int64{2},
		},
		"tap renamed file with spaces": {
			events:    []string{runIs("run:2", 2, "completed", "c3:msg:1")},
			diffs:     map[int64]string{2: jsonDiff(sampleDiff)},
			item:      "run:2\nnew name.go",
			wantOut:   "rename to new name.go",
			wantTurns: []int64{2},
		},
		"tap on another chat's turn refused without calling T3": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1"+chatMark(other.Route))},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "x"))},
			item:      "run:1\na.go",
			wantErr:   "T3 doesn't have this change any more",
			wantTurns: []int64{},
		},
		"tap on a turn at work refused without calling T3": {
			events:    []string{runIs("run:1", 1, "running", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "x"))},
			item:      "run:1\na.go",
			wantErr:   "T3 doesn't have this change any more",
			wantTurns: []int64{},
		},
		"changed lines that look like a file's header, and a quoted name": {
			events: []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs: map[int64]string{1: jsonDiff("diff --git \"a/caf\\303\\251.sql\" \"b/caf\\303\\251.sql\"\n--- \"a/caf\\303\\251.sql\"\n+++ \"b/caf\\303\\251.sql\"\n" +
				"@@ -1,2 +1,2 @@\n--- a/gone.sql\n-rename to x\n+++ b/fake.sql\n+rename to y\n")},
			wantList:  "café.sql +2 −2|",
			wantTurns: []int64{1},
		},
		"cut inside a file's header": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(oneFileDiff("a.go", "x") + "diff --git a/src/component.go b/src/comp\n\n[truncated]")},
			wantList:  "a.go +2 −1|",
			wantTurns: []int64{1},
		},
		"tap deleted file with spaces": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(sampleDiff)},
			item:      "run:1\ndir/gone file.txt",
			wantOut:   "deleted file mode 100644",
			wantTurns: []int64{1},
		},
		"tap binary file with spaces": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff(sampleDiff)},
			item:      "run:1\nimg 1.png",
			wantOut:   "Binary files a/img 1.png and b/img 1.png differ",
			wantTurns: []int64{1},
		},
		"truncated diff before requested file": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{1: jsonDiff("", testRepo{"sub", "diff --git a/a.go b/a.go\n--- a/a.go\n+++ b/a.go\n@@ -1 +1 @@\n+x\n\n[truncated]"})},
			item:      "run:1\nsub/b.go",
			wantErr:   "T3 cut the diff short before this file",
			wantTurns: []int64{1},
		},
		"T3 away on list": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{0: "away"},
			wantErr:   t3.ErrDown.Error(),
			wantTurns: []int64{1},
		},
		"T3 away on tap": {
			events:    []string{runIs("run:1", 1, "completed", "c3:msg:1")},
			diffs:     map[int64]string{0: "away"},
			item:      "run:1\na.go",
			wantErr:   t3.ErrDown.Error(),
			wantTurns: []int64{1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			m, asks := changesMember(t, tc.diffs, tc.events...)
			if tc.setup != nil {
				tc.setup(m)
			}
			ans, err := asks(tc.item)
			if tc.wantTurns != nil {
				var gotTurns []int64
				for _, cmd := range m.server.(*fakeT3).taken() {
					p := cmd["payload"].(map[string]any)
					from, to := p["fromTurnCount"].(int64), p["toTurnCount"].(int64)
					if from != to-1 {
						t.Errorf("turn range %d..%d, want %d..%d", from, to, to-1, to)
					}
					gotTurns = append(gotTurns, to)
				}
				if !slices.Equal(gotTurns, tc.wantTurns) {
					t.Errorf("asked turns %v, want %v", gotTurns, tc.wantTurns)
				}
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("got err %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantEmpty && len(ans.Steps) != 0 {
				t.Errorf("got %+v, want empty list", ans.Steps)
			}
			if tc.wantList != "" {
				var got string
				for _, s := range ans.Steps {
					got += strings.TrimSpace(s.Object+" "+s.Words) + "|"
				}
				if got != tc.wantList {
					t.Errorf("list got %q, want %q", got, tc.wantList)
				}
			}
			if tc.wantOut != "" {
				if len(ans.Steps) != 1 || !strings.Contains(ans.Steps[0].Output, tc.wantOut) {
					t.Errorf("diff got %+v, want %q", ans.Steps, tc.wantOut)
				}
			}
		})
	}
}

func TestAVeryLongDiffKeepsBeginning(t *testing.T) {
	longDiff := "diff --git a/a.go b/a.go\n--- a/a.go\n+++ b/a.go\n@@ -1 +1 @@\n+START\n+" + strings.Repeat("é", 300_000) + "TAIL"
	_, asks := changesMember(t, map[int64]string{1: jsonDiff(longDiff)}, runIs("run:1", 1, "completed", "c3:msg:1"))
	ans, err := asks("run:1\na.go")
	if err != nil || len(ans.Steps) != 1 {
		t.Fatalf("got %+v, %v", ans, err)
	}
	out := ans.Steps[0].Output
	if len(out) > toldOfStep || !strings.Contains(out, "+START") || strings.Contains(out, "TAIL") || strings.Contains(out, "\uFFFD") {
		t.Errorf("length %d, starts %q", len(out), out[:min(len(out), 80)])
	}
}

// T3 saves what a turn changed a little after its end, and says no until then.
func TestAListRightAfterATurnWaitsForIt(t *testing.T) {
	justOver := strings.TrimSuffix(runIs("run:2", 2, "completed", "c3:msg:2"), "}") + `,"completedAt":"` + time.Now().Format(time.RFC3339Nano) + `"}`
	m, asks := changesMember(t, map[int64]string{2: "Checkpoint ref unavailable", 1: jsonDiff(oneFileDiff("old.go", "x"))}, runIs("run:1", 1, "completed", "c3:msg:1"), justOver)
	server := m.server.(*fakeT3)
	time.AfterFunc(savedWithin/10, func() {
		server.mu.Lock()
		defer server.mu.Unlock()
		server.lists["orchestration.getTurnDiff:2"] = jsonDiff(oneFileDiff("new.go", "x"))
	})
	if answer, err := asks(""); err != nil || len(answer.Steps) != 1 || answer.Steps[0].Object != "new.go" {
		t.Errorf("got %+v, %v, want the files of the turn just over", answer.Steps, err)
	}
}

func TestATurnThatMovedVeryManyFiles(t *testing.T) {
	var diff strings.Builder
	for i := range ipc.T3MostFiles + 1 {
		diff.WriteString(oneFileDiff(fmt.Sprintf("%d.go", i), "x"))
	}
	_, asks := changesMember(t, map[int64]string{1: jsonDiff(diff.String())}, runIs("run:1", 1, "completed", "c3:msg:1"))
	if answer, err := asks(""); err != nil || len(answer.Steps) != ipc.T3MostFiles {
		t.Errorf("%d files listed, %v", len(answer.Steps), err)
	}
}
