package main

import (
	"context"
	"errors"
	"fmt"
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
	if want := connectSummary("", "Auto") + "\nT3 works on a copy. In a terminal, agy --conversation " + agyID + " in my.shop goes on without what happens here."; problem != "" || answer.Text != want {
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

// withPi adds Pi with Kimi and readable names for /model to a terminal's T3 config.
func withPi(config string) string {
	const pi = `{"instanceId":"pi","driver":"pi","displayName":"Pi","enabled":true,"status":"ready","models":[{"slug":"kimi","name":"Kimi"}]},`
	return strings.NewReplacer(
		`"providers":[`, `"providers":[`+pi,
		`{"slug":"gemini-x"}`, `{"slug":"gemini-x","name":"Gemini"}`,
		`{"slug":"gpt"}`, `{"slug":"gpt","name":"GPT"}`,
		`"driver":"codex",`, `"driver":"codex","displayName":"Codex",`,
		`"driver":"antigravity",`, `"driver":"antigravity","displayName":"Antigravity",`,
	).Replace(config)
}

func startImported(t *testing.T, x *terminal, id, instance, model string) *member {
	t.Helper()
	x.config = withPi(x.config)
	x.set(func() {
		x.events = nil
		x.add(fmt.Sprintf(`thread.created {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":%q,"model":%q}}`, id, instance, model), inIt)
	})
	return x.connected(t, id)
}

func TestAnotherAgentGetsTheEarlierRecord(t *testing.T) {
	const noteLead = "This thread went on from "
	const modelHint = ", and it gets the earlier conversation as a file to read."
	hasRules := func(text string) bool { return strings.Contains(text, "CHANNEL CAPABILITIES") }

	t.Run("Antigravity to Pi before the first message, and back to Antigravity", func(t *testing.T) {
		x := anAgyTerminal(t)
		if _, problem := x.imports(t); problem != "" {
			t.Fatal(problem)
		}
		x.config = withPi(x.config)
		x.tell(fmt.Sprintf(`thread.metadata-updated {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"antigravity","model":"gemini-x"}}`, agyThread))
		waitForThread := func(instance string) {
			eventually(t, "agent "+instance, func() bool { return x.members[agyThread].known().ModelSelection.InstanceID == instance })
		}
		waitForThread("antigravity")

		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Pi", "Kimi"} })
		x.chat.push(message(1, "/model"))
		eventually(t, "/model to Pi", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses Kimi (Pi)"+modelHint)
		})
		for _, line := range x.chat.received() {
			if strings.Contains(line, agyTranscript) || strings.Contains(line, x.home) || strings.Contains(line, x.runner.home) {
				t.Errorf("the chat saw a path: %q", line)
			}
		}

		copyPath := filepath.Join(x.to, agyTranscript)
		x.chat.push(message(2, "continue"))
		if texts := waitForTexts(t, x.fakeT3, 1); !strings.Contains(texts[0], "an Antigravity session") || !strings.Contains(texts[0], copyPath) {
			t.Errorf("Pi's first message: %q", texts[0])
		}
		x.fakeT3.answer("done")
		x.chat.push(message(3, "next"))
		if texts := waitForTexts(t, x.fakeT3, 2); strings.Contains(texts[1], noteLead) {
			t.Errorf("Pi's second message still has the note: %q", texts[1])
		}
		x.fakeT3.answer("done")
		eventually(t, "idle", func() (idle bool) {
			x.members[agyThread].locked(func() { idle = x.members[agyThread].canSwitch() })
			return idle
		})

		// Back to Antigravity: it has its own memory, so no hint and no note.
		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Antigravity", "Gemini"} })
		x.chat.push(message(4, "/model"))
		eventually(t, "/model back to Antigravity", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses Gemini (Antigravity).")
		})
		x.chat.push(message(5, "back to you"))
		if texts := waitForTexts(t, x.fakeT3, 3); !hasRules(texts[2]) || strings.Contains(texts[2], noteLead) {
			t.Errorf("back to Antigravity: %q", texts[2])
		}
	})

	t.Run("Antigravity to Pi after some turns, and terminal fallback", func(t *testing.T) {
		x := anAgyTerminal(t)
		if _, problem := x.imports(t); problem != "" {
			t.Fatal(problem)
		}
		x.config = withPi(x.config)
		x.tell(fmt.Sprintf(`thread.metadata-updated {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"antigravity","model":"gemini-x"}}`, agyThread))
		eventually(t, "Antigravity", func() bool { return x.members[agyThread].known().ModelSelection.InstanceID == "antigravity" })

		x.chat.push(message(1, "first turn"))
		if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) {
			t.Fatalf("Antigravity got %q", texts[0])
		}
		x.write(t, filepath.Join(x.to, agyTranscript), time.Hour, agySaid+"T3's turn\n")

		// Switched in T3's own window.
		x.tell(fmt.Sprintf(`thread.provider-switched {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"pi","model":"kimi"}}`, agyThread))
		eventually(t, "Pi", func() bool { return x.members[agyThread].known().ModelSelection.InstanceID == "pi" })
		x.chat.push(message(2, "take over"))
		copyPath := filepath.Join(x.to, agyTranscript)
		if texts := waitForTexts(t, x.fakeT3, 2); !strings.Contains(texts[1], copyPath) {
			t.Errorf("Pi after turns got %q, want %s", texts[1], copyPath)
		}

		// Without T3's copy, the terminal's transcript is named instead.
		_ = os.Remove(copyPath)
		x.tell(fmt.Sprintf(`thread.provider-switched {"id":%q,"runtimeMode":"auto","modelSelection":{"instanceId":"codex","model":"gpt"}}`, agyThread))
		eventually(t, "Codex", func() bool { return x.members[agyThread].known().ModelSelection.InstanceID == "codex" })
		x.chat.push(message(3, "fallback"))
		terminalPath := filepath.Join(x.from, agyTranscript)
		if texts := waitForTexts(t, x.fakeT3, 3); !strings.Contains(texts[2], terminalPath) {
			t.Errorf("without T3's copy, Codex got %q, want %s", texts[2], terminalPath)
		}
	})

	t.Run("Claude Code session to Codex", func(t *testing.T) {
		x := aTerminal(t)
		startImported(t, x, threadOfTerminal+":2", "claude", "large")
		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Codex", "GPT"} })
		x.chat.push(message(1, "/model"))
		eventually(t, "/model to Codex", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses GPT (Codex)"+modelHint)
		})
		x.chat.push(message(2, "go on"))
		if texts := waitForTexts(t, x.fakeT3, 1); !strings.Contains(texts[0], "a Claude Code session") || !strings.Contains(texts[0], x.record) {
			t.Errorf("Codex got %q, want %s", texts[0], x.record)
		}
	})

	t.Run("a thread that T3 imported itself", func(t *testing.T) {
		x := aTerminal(t)
		startImported(t, x, "import:claude:"+terminalID, "claude", "large")
		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Codex", "GPT"} })
		x.chat.push(message(1, "/model"))
		eventually(t, "/model on T3 import", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses GPT (Codex).")
		})
		x.chat.push(message(2, "go on"))
		if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) {
			t.Errorf("T3-imported thread got %q", texts[0])
		}
	})

	t.Run("a guest chat", func(t *testing.T) {
		for name, setup := range map[string]func(x *terminal, m *member){
			"paired with guests": func(_ *terminal, m *member) {
				_ = m.change(func() { m.chat().Notice, m.isChanged = "Guests read this chat.", true })
			},
			"guest wrote before": func(_ *terminal, m *member) { _ = m.change(func() { m.chat().HasGuests, m.isChanged = true, true }) },
		} {
			t.Run(name, func(t *testing.T) {
				x := anAgyTerminal(t)
				m := startImported(t, x.terminal, agyThread, "antigravity", "gemini-x")
				setup(x.terminal, m)
				x.chat.set(func() { x.chat.taps = []string{otherAgent, "Pi", "Kimi"} })
				x.chat.push(message(1, "/model"))
				eventually(t, "/model in guest chat", func() bool {
					return slices.Contains(x.chat.received(), "This thread now uses Kimi (Pi).")
				})
				x.chat.push(message(2, "hello"))
				if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) || strings.Contains(texts[0], agyTranscript) {
					t.Errorf("guest chat got %q", texts[0])
				}
			})
		}
		t.Run("first guest message", func(t *testing.T) {
			x := anAgyTerminal(t)
			startImported(t, x.terminal, agyThread, "pi", "kimi")
			guest := message(1, "[guest Asha]\n> hi")
			guest.Sender.Guest = "Asha"
			x.chat.push(guest)
			if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) || strings.Contains(texts[0], agyTranscript) {
				t.Errorf("first guest message got %q", texts[0])
			}
		})
	})

	t.Run("/new leaves the earlier record out", func(t *testing.T) {
		x := anAgyTerminal(t)
		startImported(t, x.terminal, agyThread, "pi", "kimi")
		x.chat.push(message(1, "/new"))
		eventually(t, "/new acknowledged", func() bool {
			return slices.Contains(x.chat.received(), "Your next message starts with an empty context.")
		})
		// Switching agent while /new is pending must not promise the earlier file either.
		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Codex", "GPT"} })
		x.chat.push(message(2, "/model"))
		eventually(t, "/model after /new", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses GPT (Codex).")
		})
		x.chat.push(message(3, "clean start"))
		if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) {
			t.Errorf("after /new got %q", texts[0])
		}
		x.chat.push(message(4, "/new start fresh again"))
		if texts := waitForTexts(t, x.fakeT3, 2); !hasRules(texts[1]) || strings.Contains(texts[1], noteLead) {
			t.Errorf("/new with text got %q", texts[1])
		}
	})

	t.Run("a record that is gone", func(t *testing.T) {
		x := anAgyTerminal(t)
		_ = os.Remove(filepath.Join(x.from, agyTranscript))
		_ = os.Remove(filepath.Join(x.to, agyTranscript))
		startImported(t, x.terminal, agyThread, "antigravity", "gemini-x")
		x.chat.set(func() { x.chat.taps = []string{otherAgent, "Pi", "Kimi"} })
		x.chat.push(message(1, "/model"))
		eventually(t, "/model without record", func() bool {
			return slices.Contains(x.chat.received(), "This thread now uses Kimi (Pi).")
		})
		x.chat.push(message(2, "go on"))
		if texts := waitForTexts(t, x.fakeT3, 1); !hasRules(texts[0]) || strings.Contains(texts[0], noteLead) {
			t.Errorf("missing record got %q", texts[0])
		}
	})
}

// After /new and a clean start, a later switch of agent shouldn't send the new agent back to the session from before.
func TestNoEarlierRecordAfterACleanStart(t *testing.T) {
	for name, words := range map[string][]string{"/new alone": {"/new", "clean start"}, "/new with text": {"/new clean start"}} {
		t.Run(name, func(t *testing.T) { noEarlierRecordAfter(t, words) })
	}
}

func noEarlierRecordAfter(t *testing.T, words []string) {
	x := anAgyTerminal(t)
	startImported(t, x.terminal, agyThread, "antigravity", "gemini-x")
	for i, text := range words {
		x.chat.push(message(int64(1+i), text))
		if text == "/new" {
			eventually(t, "/new acknowledged", func() bool {
				return slices.Contains(x.chat.received(), "Your next message starts with an empty context.")
			})
		}
	}
	waitForTexts(t, x.fakeT3, 1)
	eventually(t, "the fresh message landed", func() (done bool) {
		m := x.members[agyThread]
		m.locked(func() { done = !m.IsFresh && m.Fresh != "" })
		return done
	})
	x.fakeT3.answer("done")
	eventually(t, "idle", func() (idle bool) {
		x.members[agyThread].locked(func() { idle = x.members[agyThread].canSwitch() })
		return idle
	})

	x.chat.set(func() { x.chat.taps = []string{otherAgent, "Pi", "Kimi"} })
	x.chat.push(message(3, "/model"))
	eventually(t, "/model to Pi", func() bool {
		return slices.ContainsFunc(x.chat.received(), func(line string) bool { return strings.HasPrefix(line, "This thread now uses Kimi (Pi)") })
	})
	for _, line := range x.chat.received() {
		if strings.Contains(line, "earlier conversation") {
			t.Errorf("after a clean start the chat says: %q", line)
		}
	}
	x.chat.push(message(4, "go on"))
	if texts := waitForTexts(t, x.fakeT3, 2); strings.Contains(texts[1], "This thread went on from ") {
		t.Errorf("after a clean start Pi is sent to the session before it: %q", texts[1])
	}
}
