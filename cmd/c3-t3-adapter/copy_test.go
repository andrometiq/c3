package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	agyID         = "4f1c-77"
	agyThread     = "c3:session:agy:" + agyID
	agyTranscript = "brain/" + agyID + "/.system_generated/logs/transcript.jsonl"
	agyDatabase   = "conversations/" + agyID + ".db"
	agySaid       = `{"type":"USER_INPUT","status":"DONE","created_at":"2026-01-01T00:00:00Z","content":"go on"}` + "\n" +
		`{"type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-01-01T00:00:01Z","model":"gemini-x-low"}` + "\n"
)

// agyTerminal is a terminal that had a conversation of Antigravity. T3's own Antigravity has a home of its own.
type agyTerminal struct {
	*terminal
	from, to string // the homes
}

func anAgyTerminal(t *testing.T) agyTerminal {
	t.Helper()
	x := aTerminal(t)
	x.config = strings.Replace(x.config, `"providers":[`, `"providers":[{"instanceId":"antigravity","driver":"antigravity","enabled":true,"status":"ready","models":[{"slug":"other"},{"slug":"gemini-x"}]},`, 1)
	x.runner.home = t.TempDir()
	x.request.Session = &ipc.T3Session{Agent: "agy", ID: agyID, Folder: x.folder}
	a := agyTerminal{x, filepath.Join(x.home, ".gemini", "antigravity-cli"),
		filepath.Join(x.runner.home, "userdata/providers/antigravity/ac0a3dfd6dddb20962cecff6ee5fe65e19d3923be20e52c5ab52ff877f7e4c32/antigravity-acp")}
	for name, text := range map[string]string{agyTranscript: agySaid, agyDatabase: "a database", agyDatabase + "-wal": "", "brain/" + agyID + "/steps/1/output.txt": "an output",
		"conversations/other.db": "another", "brain/other/plan.md": "another's", "login.json": "a secret"} {
		x.write(t, filepath.Join(a.from, name), time.Hour, text)
	}
	if err := os.Symlink(filepath.Join(a.from, "login.json"), filepath.Join(a.from, "brain", agyID, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(a.to, 0o700); err != nil {
		t.Fatal(err)
	}
	return a
}

// filesIn are all files below a folder, with what is in them.
func filesIn(t *testing.T, folder string) (files []string) {
	t.Helper()
	err := filepath.WalkDir(folder, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		text, err := os.ReadFile(path)
		name, _ := filepath.Rel(folder, path)
		files = append(files, name+": "+string(text))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func TestAnAntigravityConversationGoesOnAsACopy(t *testing.T) {
	x := anAgyTerminal(t)
	before := filesIn(t, x.from)
	answer, problem := x.imports(t)
	if want := "T3 works on a copy. In a terminal, agy --conversation " + agyID + " in my.shop goes on without what happens here."; problem != "" || answer.Text != want {
		t.Fatalf("answered %+v, %s", answer, problem)
	}
	if got := x.store.connected(); !slices.Equal(got, []string{agyThread}) || len(x.created) != 1 {
		t.Fatalf("connected %v, made %v", got, x.created)
	}
	made := asJSON(x.created[0])
	for _, want := range []string{`"driver":"antigravity"`, `"nativeId":"` + agyID + `"`, `"instanceId":"antigravity"`, `"model":"gemini-x"`, `"runtimeMode":"auto"`} {
		if !strings.Contains(made, want) {
			t.Errorf("%s isn't in %s", want, made)
		}
	}
	want := []string{agyTranscript + ": " + agySaid, "brain/" + agyID + "/steps/1/output.txt: an output", agyDatabase + ": a database"}
	if got := filesIn(t, x.to); !slices.Equal(got, want) {
		t.Errorf("T3 has %q", got)
	}
	if got := filesIn(t, x.from); !slices.Equal(got, before) {
		t.Errorf("the terminal has %q", got)
	}

	// Both go on. T3's copy stays as it is, and so does the thread.
	x.write(t, filepath.Join(x.to, agyTranscript), time.Hour, agySaid+"T3's\n")
	if answer, problem := x.imports(t); problem != "" || strings.Contains(answer.Text, "gone on since") {
		t.Errorf("T3 has all, and it says %q, %s", answer.Text, problem)
	}
	x.write(t, filepath.Join(x.from, agyTranscript), time.Hour, agySaid+"the terminal's\n")
	if answer, problem := x.imports(t); problem != "" || !strings.HasSuffix(answer.Text, "\nThe terminal has gone on since T3 got its copy. T3 doesn't know what happened there.") {
		t.Errorf("it says %q, %s", answer.Text, problem)
	}
	if text, _ := os.ReadFile(filepath.Join(x.to, agyTranscript)); string(text) != agySaid+"T3's\n" || len(x.created) != 1 {
		t.Errorf("T3's copy is %q; made %v", text, x.created)
	}
}

// Whatever goes wrong, T3's Antigravity finds nothing that looks like the conversation.
func TestACopyThatFailsLeavesNothing(t *testing.T) {
	for name, test := range map[string]struct {
		edit func(*testing.T, agyTerminal)
		want string
	}{
		"it isn't written down": {func(t *testing.T, x agyTerminal) {
			x.write(t, filepath.Join(x.from, agyDatabase+"-wal"), time.Hour, "more")
		}, errUnsettled.Error()},
		"it was cut off while it was written": {func(t *testing.T, x agyTerminal) {
			x.write(t, filepath.Join(x.from, agyDatabase+"-journal"), time.Hour, "what was there before")
		}, errUnsettled.Error()},
		"its folder is a link": {func(t *testing.T, x agyTerminal) {
			own := filepath.Join(x.from, "brain", agyID)
			if err := errors.Join(os.Rename(own, own+"-elsewhere"), os.Symlink(agyID+"-elsewhere", own)); err != nil {
				t.Fatal(err)
			}
		}, errNoCopy.Error()},
		"no database": {func(_ *testing.T, x agyTerminal) { _ = os.Remove(filepath.Join(x.from, agyDatabase)) }, errNoCopy.Error()},
		"a file can't be read": {func(_ *testing.T, x agyTerminal) {
			_ = os.Chmod(filepath.Join(x.from, "brain", agyID, "steps/1/output.txt"), 0)
		},
			errNoCopy.Error()},
		"T3's Antigravity has no folder": {func(_ *testing.T, x agyTerminal) { _ = os.RemoveAll(x.runner.home) }, errNoHome.Error()},
		"T3 refuses the thread": {func(_ *testing.T, x agyTerminal) { x.deleted = []string{agyThread, agyThread + ":2", agyThread + ":3"} },
			"T3 refused it: Thread " + agyThread + ":3 already exists."},
		"T3 leaves the conversation out": {func(_ *testing.T, x agyTerminal) { x.isOlder = true }, errNoImport.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			x := anAgyTerminal(t)
			test.edit(t, x)
			if _, problem := x.imports(t); problem != test.want || x.hasChat() {
				t.Errorf("it says %q", problem)
			}
			if test.want == errUnsettled.Error() && len(x.taken()) != 0 {
				t.Errorf("a project for nothing: %v", x.taken())
			}
			if _, err := os.Stat(x.to); err == nil {
				if got := filesIn(t, x.to); len(got) != 0 {
					t.Errorf("T3 has %q", got)
				}
			}
		})
	}
	t.Run("the database can't be put in place", func(t *testing.T) {
		x := anAgyTerminal(t)
		if err := os.Mkdir(filepath.Join(x.to, "conversations"), 0o500); err != nil {
			t.Fatal(err)
		}
		if _, err := copyConversation(t.Context(), x.from, x.to, agyID); err == nil || len(filesIn(t, x.to)) != 0 {
			t.Errorf("%v; T3 has %q", err, filesIn(t, x.to))
		}
	})
	t.Run("somebody opens it meanwhile", func(t *testing.T) {
		x := anAgyTerminal(t)
		opening := meddler{t.Context(), func() { x.write(t, filepath.Join(x.from, agyDatabase), 0, "a database, and more") }}
		if _, err := copyConversation(opening, x.from, x.to, agyID); !errors.Is(err, errUnsettled) || len(filesIn(t, x.to)) != 0 {
			t.Errorf("%v; T3 has %q", err, filesIn(t, x.to))
		}
	})
	t.Run("no room", func(t *testing.T) {
		usual := spareRoom
		spareRoom = 1 << 62
		t.Cleanup(func() { spareRoom = usual })
		x := anAgyTerminal(t)
		if _, problem := x.imports(t); problem != errNoRoom.Error() || len(filesIn(t, x.to)) != 0 {
			t.Errorf("it says %q; T3 has %q", problem, filesIn(t, x.to))
		}
	})
	t.Run("C3 ends", func(t *testing.T) {
		x := anAgyTerminal(t)
		ended, end := context.WithCancel(t.Context())
		end()
		if _, err := copyConversation(ended, x.from, x.to, agyID); err == nil || len(filesIn(t, x.to)) != 0 {
			t.Errorf("%v; T3 has %q", err, filesIn(t, x.to))
		}
		x.write(t, filepath.Join(x.to, ".c3-"+agyID, agyDatabase), time.Hour, "half") // or it was killed
		if _, problem := x.imports(t); problem != "" || len(filesIn(t, x.to)) != 3 {
			t.Errorf("then %q; T3 has %q", problem, filesIn(t, x.to))
		}
	})
}

// meddler is a context that does something as it is asked whether it has ended, which is before each file.
type meddler struct {
	context.Context
	do func()
}

func (m meddler) Err() error { m.do(); return m.Context.Err() }

// The copy has what was said in T3, also after its thread was deleted there.
func TestACopyThatIsThereIsKept(t *testing.T) {
	x := anAgyTerminal(t)
	x.write(t, filepath.Join(x.to, agyDatabase), time.Hour, "T3's")
	x.deleted = []string{agyThread, agyThread + ":2", agyThread + ":3"}
	want := []string{agyDatabase + ": T3's"}
	if _, problem := x.imports(t); problem == "" || !slices.Equal(filesIn(t, x.to), want) {
		t.Errorf("T3 refused, and it has %q", filesIn(t, x.to))
	}
	x.deleted = nil
	if _, problem := x.imports(t); problem != "" || !slices.Equal(filesIn(t, x.to), want) || len(x.created) != 1 {
		t.Errorf("it says %q; T3 has %q", problem, filesIn(t, x.to))
	}
}

// A terminal's command would go on with the original.
func TestNoTerminalGoesOnWithACopy(t *testing.T) {
	for driver, want := range map[string]string{"codex": "codex resume id", "antigravity": ""} {
		one := t3.ProviderThread{ID: "p1", Driver: driver}
		one.NativeThreadRef.NativeID = "id"
		if got := (knownThread{ProviderThreads: []t3.ProviderThread{one}}).resume(); got != want {
			t.Errorf("%s: %q", driver, got)
		}
	}
}

// offAtTheThread is a T3 that goes off right before it gets the thread.
type offAtTheThread struct{ *importT3 }

func (s offAtTheThread) Call(ctx context.Context, method string, payload, result any) error {
	if fields, _ := payload.(map[string]any); fields["type"] == "thread.create" {
		return t3.ErrDown
	}
	return s.importT3.Call(ctx, method, payload, result)
}

// An old copy would hide from T3 what the terminal does until the next try.
func TestNoCopyStaysIfT3HeardNothing(t *testing.T) {
	x := anAgyTerminal(t)
	x.runner.server = offAtTheThread{x.importT3}
	if _, problem := x.imports(t); problem == "" || len(filesIn(t, x.to)) != 0 {
		t.Errorf("it says %q; T3 has %q", problem, filesIn(t, x.to))
	}
}

// An answer that got lost may have made the thread, and that needs its conversation.
func TestACopyStaysIfTheThreadMayBeThere(t *testing.T) {
	x := anAgyTerminal(t)
	x.isLosing = true
	if _, problem := x.imports(t); problem == "" || len(filesIn(t, x.to)) != 3 {
		t.Errorf("it says %q; T3 has %q", problem, filesIn(t, x.to))
	}
	if _, problem := x.imports(t); problem != "" || !slices.Equal(x.store.connected(), []string{agyThread}) {
		t.Errorf("then %q, connected %v", problem, x.store.connected())
	}
}

// If the agent can't take a conversation up, T3 puts an empty one in its place without a word.
func TestTheChatHearsThatT3BeganAnew(t *testing.T) {
	record := func(id, driver, conversation string) string {
		return `provider-thread.updated {"id":"` + id + `","driver":"` + driver + `","nativeThreadRef":{"nativeId":"` + conversation + `"}}`
	}
	for _, driver := range []string{"claudeAgent", "codex", "antigravity"} {
		t.Run(driver, func(t *testing.T) {
			x := aTerminal(t)
			said := func() (count int) {
				x.chat.set(func() {
					for _, text := range x.chat.sent {
						if text == beganAnew {
							count++
						}
					}
				})
				return count
			}
			x.tell(record("p1", driver, "old"), itsRun)
			m := x.connected(t, "thread:1")
			x.tell(record("p1", driver, "old"), record("p2", driver, ""), record("p2", driver, "after /new"))
			eventually(t, "the news of /new", func() (isIn bool) {
				m.locked(func() { isIn = m.agents["p2"].NativeThreadRef.NativeID != "" })
				return isIn
			})
			if settle(); said() != 0 {
				t.Fatal("it says so of a conversation that goes on, or after /new")
			}
			m.locked(func() { m.view = newView() }) // as after a restart: only the store knows the old one
			x.tell(record("p1", driver, "other"), record("p1", driver, "other"))
			eventually(t, "a word on it", func() bool { return said() > 0 })
			if settle(); said() != 1 {
				t.Errorf("it says so %d times", said())
			}
		})
	}
}

// Rolling back a thread can give it a new native conversation id; that is no loss, but a real loss later on the same thread is.
func TestARollbackIsNotANewConversation(t *testing.T) {
	record := func(id, conversation string) string {
		return `provider-thread.updated {"id":"` + id + `","driver":"claudeAgent","nativeThreadRef":{"nativeId":"` + conversation + `"}}`
	}
	x := aTerminal(t)
	said := func() (count int) {
		x.chat.set(func() {
			for _, text := range x.chat.sent {
				if text == beganAnew {
					count++
				}
			}
		})
		return count
	}
	x.tell(record("p1", "old"), runIs("run:1", 1, "completed", "c3:msg:1"), runIs("run:2", 2, "completed", "c3:msg:2"))
	m := x.connected(t, "thread:1")
	m.locked(func() { m.anewWait = time.Hour })
	x.tell(record("p1", "rewound"), runIs("run:2", 2, "rolled_back", "c3:msg:2"),
		`thread.metadata-updated {"id":"thread:1","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"}}`)
	eventually(t, "the rollback", func() (isIn bool) {
		m.locked(func() { isIn = m.runs["run:2"].Status == "rolled_back" })
		return isIn
	})
	m.locked(func() {
		if m.anewWait = time.Nanosecond; !m.Anew.IsZero() {
			t.Error("the rollback doesn't explain the new conversation")
		}
	})
	if settle(); said() != 0 {
		t.Fatalf("a rollback warned %d times", said())
	}
	x.tell(record("p1", "lost"))
	eventually(t, "a real loss later", func() bool { return said() > 0 })
	if settle(); said() != 1 {
		t.Errorf("a later loss warned %d times", said())
	}
}

// C3 can restart between the new conversation and its warning, or be off as somebody goes back.
func TestANewConversationOverARestart(t *testing.T) {
	for status, want := range map[string]int{"completed": 1, "rolled_back": 0} {
		c := connected()
		c.isCurrent, c.Anew = true, time.Now().Add(-time.Hour)
		c.runs["run:1"] = t3.Run{ID: "run:1", Ordinal: 1, Status: status}
		c.tick(time.Now())
		c.tick(time.Now())
		said := 0
		for _, line := range c.Chats[0].Outbox {
			if line.Text == beganAnew {
				said++
			}
		}
		if said != want {
			t.Errorf("%s: %d warnings", status, said)
		}
	}
}

// C3 was off as somebody went back: the view has the run already, and T3 then tells how it came to that.
func TestARollbackThatT3TellsAgain(t *testing.T) {
	c := connected()
	c.isCurrent, c.Conversations = false, map[string]string{"p1": "old"}
	c.runs["run:1"] = t3.Run{ID: "run:1", Ordinal: 1, Status: "rolled_back"}
	play(t, c, made(`thread.metadata-updated {"id":"thread:1","runtimeMode":"auto"}`))
	c.tick(time.Now())
	play(t, c, made(`provider-thread.updated {"id":"p1","driver":"claudeAgent","nativeThreadRef":{"nativeId":"rewound"}}`))
	if c.Anew.IsZero() {
		t.Fatal("the new conversation isn't noted")
	}
	c.isCurrent = true
	c.tick(time.Now().Add(time.Hour))
	if slices.ContainsFunc(c.Chats[0].Outbox, func(line outgoing) bool { return line.Text == beganAnew }) || !c.Anew.IsZero() {
		t.Error("a rollback warned")
	}
}
