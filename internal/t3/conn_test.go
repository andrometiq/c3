package t3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// running is a client whose Run goes on beside the test.
type running struct {
	*Client
	ended chan error

	mu       sync.Mutex
	notified []error
}

func (f *fakeT3) run(changes ...func(*Client)) *running {
	r := &running{ended: make(chan error, 1)}
	r.Client = NewClient(f.keys, func(err error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.notified = append(r.notified, err)
	})
	r.firstDelay, r.renewCheck = 5*time.Millisecond, 20*time.Millisecond
	for _, change := range changes {
		change(r.Client)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.ended <- r.Run(ctx)
	}()
	f.t.Cleanup(func() { cancel(); <-done })
	return r
}

func (r *running) seen() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.notified)
}

func (r *running) isConnected() bool {
	conn, _ := r.current()
	return conn != nil
}

var errEnough = errors.New("enough")

type entry = json.RawMessage

func runEvent(sequence int, status string) entry {
	return entry(fmt.Sprintf(`{"kind":"event","sequence":%d,"event":{"type":"run.updated","payload":{"id":"run:1","ordinal":1,"status":%q,"userMessageId":"c3:msg:1"}}}`, sequence, status))
}

func snapshot(sequence int) entry {
	return entry(fmt.Sprintf(`{"kind":"snapshot","snapshotSequence":%d,"projection":%s}`, sequence, emptyThread))
}

// The recorded thread asks a question, T3 restarts under it, and the answer starts a second run.
func TestFollowReadsARecordedThreadAcrossARestart(t *testing.T) {
	var recording struct {
		BeforeRestart, AfterRestart [][]entry
		Projection                  entry
	}
	readTestdata(t, "restart.json", &recording)
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	var resumed map[string]any
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		chunks := recording.BeforeRestart
		if payload["afterSequence"] != nil {
			resumed, chunks = payload, recording.AfterRestart
		} else if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":`+string(recording.Projection)+`}`)
			return
		}
		for _, chunk := range chunks {
			if !s.chunk(id, chunk...) {
				return
			}
		}
		if resumed == nil {
			fake.set(func() { fake.isDown = true })
			_ = s.Close()
		}
	})
	client := fake.run()
	go func() {
		eventually(t, "two refusals while T3 starts", func() bool {
			refusals := 0
			for _, err := range client.seen() {
				if err != nil && strings.Contains(err.Error(), "HTTP 503") {
					refusals++
				}
			}
			return refusals >= 2
		})
		fake.set(func() { fake.isDown = false })
	}()

	var sequences []int64
	var story []string
	err := client.Follow(t.Context(), "thread:1", 0, func(update Update) error {
		if update.Snapshot {
			story = append(story, "snapshot")
		}
		if update.Lost {
			story = append(story, "lost")
		} else if update.Events == nil {
			story = append(story, "live")
		}
		for _, event := range update.Events {
			if event.Broken != "" {
				t.Errorf("%s at %d lacks something: %v", event.Type, update.Sequence, event)
			}
			switch record := event.Record.(type) {
			case *Run:
				story = append(story, fmt.Sprintf("run %d %s", record.Ordinal, record.Status))
			case *Request:
				story = append(story, fmt.Sprintf("%s %s, answered by %s", record.Kind, record.Status, record.ResponseCapability.Type))
			case *TurnItem:
				if record.Type == "assistant_message" {
					story = append(story, "answer: "+record.Text)
				}
			}
		}
		if update.Sequence != 0 {
			sequences = append(sequences, update.Sequence)
		}
		if update.Sequence == 1870 {
			return errEnough
		}
		return nil
	})
	if err != errEnough {
		t.Fatal(err)
	}
	if resumed["afterSequence"] != 1759.0 {
		t.Errorf("resumed with %v, want the last sequence before the restart", resumed)
	}
	if !slices.IsSorted(sequences) || len(slices.Compact(slices.Clone(sequences))) != len(sequences) {
		t.Errorf("not each once and in order: %v", sequences)
	}
	want := []string{"snapshot", "live", "run 1 starting", "run 1 running", "user_input pending, answered by live", "lost",
		"user_input pending, answered by message", "run 1 cancelled", "live", "user_input resolved, answered by message",
		"run 2 starting", "run 2 running", "answer: Blue", "run 2 completed", "run 2 completed"}
	if story = slices.Compact(story); !slices.Equal(story, slices.Compact(want)) {
		t.Errorf("read\n%s\nwant\n%s", strings.Join(story, "\n"), strings.Join(want, "\n"))
	}
	if _, off := client.Offers(); len(off) != 0 {
		t.Errorf("features off: %v", off)
	}
}

func TestFollowSkipsWhatItHasAndWhatItCannotUse(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
			return
		}
		if payload["afterSequence"] == 12.0 {
			s.chunk(id, runEvent(12, "running"), runEvent(13, "completed"))
			return
		}
		s.chunk(id, runEvent(9, "queued"), runEvent(10, "starting"))
		s.chunk(id, runEvent(10, "starting"), // where the stored part met the live one
			entry(`{"kind":"event","sequence":11,"event":{"type":"thread.moved-to-the-moon","payload":{"id":7}}}`),
			entry(`{"kind":"event","sequence":12,"event":{"type":"turn-item.updated","payload":{"type":"hologram"}}}`),
			entry(`{"kind":"not known yet"}`))
		_ = s.Close()
	})
	var read []string
	err := fake.run().Follow(t.Context(), "thread:1", 9, func(update Update) error {
		if update.Lost {
			return nil
		}
		read = append(read, fmt.Sprint(update.Sequence, update.Events[0].Record.(*Run).Status))
		if update.Sequence == 13 {
			return errEnough
		}
		return nil
	})
	if want := []string{"10starting", "13completed"}; err != errEnough || !slices.Equal(read, want) {
		t.Errorf("read %v and ended with %v, want %v", read, err, want)
	}
}

// T3 answers with a snapshot when it no longer has what came after a sequence, and that can be an older one.
func TestFollowTakesASnapshotInPlaceOfWhatItHad(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
			return
		}
		s.chunk(id, snapshot(40), entry(`{"kind":"synchronized"}`))
		s.chunk(id, runEvent(41, "running"))
	})
	var read []int64
	err := fake.run().Follow(t.Context(), "thread:1", 900, func(update Update) error {
		if update.Snapshot && update.Events[0].Record.(*Thread).Title != "demo" {
			t.Errorf("the snapshot's first event is not the thread: %+v", update.Events[0])
		}
		if read = append(read, update.Sequence); update.Sequence == 41 {
			return errEnough
		}
		return nil
	})
	if err != errEnough || !slices.Equal(read, []int64{40, 0, 41}) {
		t.Errorf("read %v and ended with %v", read, err)
	}
}

func TestFollowTellsAStreamCutShortFromARefusal(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, _ string, _ map[string]any) {
		if fake.count("orchestration.subscribeThread") < 3 {
			s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Interrupt","fiberId":4}]}`)
			return
		}
		s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"message":"no such thread","cause":{"message":"No orchestration projection exists for thread thread:1."}}}]}`)
	})
	err := fake.run().Follow(t.Context(), "thread:1", 0, func(Update) error { return nil })
	var refusal *CallError
	if !errors.As(err, &refusal) || refusal.Reason != "no such thread" || !refusal.HasNoThread {
		t.Errorf("ended with %v", err)
	}
}

func TestARefusalForAMissingRightIsKnown(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		tag := "EnvironmentAuthorizationError"
		if method == "other" {
			tag = "OrchestrationDispatchCommandError"
		}
		s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"`+tag+`","message":"missing required scope","requiredScope":"providers:manage"}}]}`)
	})
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	for method, want := range map[string]bool{"one": true, "other": false} {
		var refusal *CallError
		if err := client.Call(t.Context(), method, nil, nil); !errors.As(err, &refusal) || refusal.LacksRight != want {
			t.Errorf("%s: %#v", method, err)
		}
	}
}

func TestFollowEndsWithItsContext(t *testing.T) {
	client := NewClient(newFakeT3(t).keys, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := client.Follow(ctx, "thread:1", 0, nil); !errors.Is(err, context.Canceled) {
		t.Errorf("ended with %v", err)
	}
}

func TestCallSaysWhetherItWentThrough(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, _ string, payload map[string]any) {
		name, _ := payload["say"].(string)
		if name == "" {
			_ = s.Close()
			return
		}
		if name == "refused with one word" { // as T3 0.1.17 does when a force stop comes too late
			s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"OrchestrationV2ForceStopThreadError","threadId":"thread:1","reason":"superseded"}}]}`)
			return
		}
		var frame struct{ Exit json.RawMessage }
		_ = json.Unmarshal(recorded(t, name), &frame)
		s.write(`{"_tag":"Pong"}`)
		s.exit(id, string(frame.Exit))
	})
	idle := NewClient(fake.keys, nil)
	if err := idle.Call(t.Context(), "m", nil, nil); err != ErrDown {
		t.Errorf("before connecting: %v", err)
	}
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	call := func(say string) (int64, error) {
		var stored struct{ Sequence int64 }
		err := client.Call(t.Context(), "orchestration.dispatchCommand", map[string]string{"say": say}, &stored)
		return stored.Sequence, err
	}
	if sequence, err := call("dispatched"); sequence != 607 || err != nil {
		t.Errorf("dispatched: %d, %v", sequence, err)
	}
	for say, reason := range map[string]string{"refused as a defect": "Unknown request tag: orchestration.nope", "refused as an error": "is resolved.", "refused with one word": "superseded"} {
		var refusal *CallError
		if _, err := call(say); !errors.As(err, &refusal) || !strings.HasSuffix(refusal.Reason, reason) {
			t.Errorf("%s: %#v", say, err)
		} else if strings.Contains(err.Error(), reason) {
			t.Errorf("T3's words are in the error's text: %v", err)
		}
	}
	if _, err := call(""); err != ErrLost {
		t.Errorf("cut off before the answer: %v", err)
	}
	eventually(t, "a call after it reconnected", func() bool { _, err := call("dispatched"); return err == nil })
	ctx, cancel := context.WithCancel(t.Context())
	fake.serves(func(*socket, string, string, map[string]any) { cancel() })
	if err := client.Call(ctx, "m", nil, nil); err != context.Canceled {
		t.Errorf("given up before the answer: %v", err)
	}
}

// A request that T3 is stuck with holds up what comes after it only for a while, and isn't carried out later.
func TestARequestThatT3NeverAnswersEnds(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	silent := make(chan func(), 1)
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		answer := func() { s.exit(id, `{"_tag":"Success","value":{"sequence":7}}`) }
		switch method {
		case "stuck":
			silent <- answer
		case "with a file":
			time.AfterFunc(1500*time.Millisecond, answer)
		default:
			answer()
		}
	})
	client := fake.run(func(c *Client) { c.answerLimit = time.Second })
	eventually(t, "a connection", client.isConnected)
	ended := make(chan error, 1)
	go func() { ended <- client.Call(t.Context(), "stuck", nil, nil) }()
	if err := result(t, ended); !errors.Is(err, ErrSilent) || !errors.Is(err, ErrLost) {
		t.Errorf("ended with %v", err)
	}
	eventually(t, "T3 is told to leave it", func() bool { return fake.count("Interrupt 1") == 1 })
	(<-silent)()
	var stored struct{ Sequence int64 }
	if err := client.Call(t.Context(), "next", nil, &stored); err != nil || stored.Sequence != 7 {
		t.Errorf("the next request: %v, %v", stored, err)
	}
	if err := client.Call(t.Context(), "with a file", map[string]any{"attachments": []Attachment{{ID: "1"}}}, nil); err != nil {
		t.Errorf("T3 reads the files of a message before it answers, but: %v", err)
	}
	if count := len(fake.opened()); count != 1 {
		t.Errorf("%d connections", count)
	}
}

// One that has begun can be silent for as long as nothing happens in the thread.
func TestAStreamThatNeverBeginsIsAskedForAgain(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, _ string, _ map[string]any) {
		if fake.count("orchestration.subscribeThread") > 1 {
			s.chunk(id, snapshot(3))
			time.Sleep(700 * time.Millisecond)
			s.chunk(id, runEvent(4, "running"))
		}
	})
	client := fake.run(func(c *Client) { c.answerLimit = 300 * time.Millisecond })
	eventually(t, "a connection", client.isConnected)
	ended := make(chan error, 1)
	var read []int64
	go func() {
		ended <- client.Follow(t.Context(), "thread:1", 0, func(update Update) error {
			if read = append(read, update.Sequence); update.Sequence == 4 {
				return errEnough
			}
			return nil
		})
	}()
	if err := result(t, ended); err != errEnough || !slices.Equal(read, []int64{0, 3, 4}) || fake.count("orchestration.subscribeThread") != 2 {
		t.Errorf("read %v in %d streams and ended with %v", read, fake.count("orchestration.subscribeThread"), err)
	}
}

// T3 may send no more than it was allowed before an Ack; a client that let it would grow without end.
func TestAFloodWithoutAcksEndsTheConnection(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	fake.serves(func(s *socket, id, _ string, _ map[string]any) {
		for range 50 {
			s.write(`{"_tag":"Chunk","requestId":"` + id + `","values":[{"kind":"synchronized"}]}`)
		}
	})
	client := fake.run()
	hold := make(chan struct{})
	go func() {
		_ = client.Follow(t.Context(), "thread:1", 0, func(Update) error { <-hold; return nil })
	}()
	eventually(t, "a lost connection", func() bool { return slices.Contains(client.seen(), ErrLost) })
	close(hold)
}

func TestRunKeepsTryingAT3ThatDoesNotFit(t *testing.T) {
	for name, change := range map[string]struct{ environment, version, reason string }{
		"another protocol":      {`{"serverVersion":"0.3.0","orchestrationProtocolVersion":3}`, "0.3.0", "protocol"},
		"no protocol":           {`{"serverVersion":"0.1.17"}`, "0.1.17", "protocol"},
		"an older T3":           {`{"serverVersion":"0.1.16","orchestrationProtocolVersion":2}`, "0.1.16", "0.1.17 or newer"},
		"a preview of the same": {`{"serverVersion":"0.1.17-nightly.1","orchestrationProtocolVersion":2}`, "0.1.17-nightly.1", "0.1.17 or newer"},
		"HTTP 426":              {"", "unknown", "protocol"},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * 24 * time.Hour)
			usual := fake.environment
			if change.environment != "" {
				fake.set(func() { fake.environment = change.environment })
			} else {
				fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
					if name == "/ws" {
						w.WriteHeader(http.StatusUpgradeRequired)
						fmt.Fprint(w, `{"code":"orchestration_protocol_incompatible","orchestrationProtocolVersion":3}`)
					}
					return name == "/ws"
				})
			}
			client := fake.run()
			eventually(t, "two tries", func() bool { return len(client.seen()) >= 2 })
			var unfit *Incompatible
			if err := client.seen()[0]; !errors.As(err, &unfit) || unfit.Version != change.version || !strings.Contains(unfit.Reason, change.reason) {
				t.Errorf("notified of %v", err)
			}
			if err := client.Call(t.Context(), "m", nil, nil); err != ErrDown {
				t.Errorf("a call to it: %v", err)
			}
			fake.set(func() { fake.environment, fake.answer = usual, nil })
			eventually(t, "a connection once T3 is updated", client.isConnected)
		})
	}
}

// What is off stays off over a reconnect, and gets another chance with another version of T3.
func TestAFeatureComesBackWithAnotherVersion(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * 24 * time.Hour)
	usual := fake.environment
	fake.set(func() { fake.environment = strings.Replace(usual, `"freshContext":true`, `"freshContext":false`, 1) })
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	version, off := client.Offers()
	if version != "0.1.17" || len(off) != 1 || off[FreshContext] == "" {
		t.Errorf("T3 %s with %v off", version, off)
	}
	fake.set(func() { fake.environment = usual })
	connections := len(client.seen())
	fake.dropSockets()
	eventually(t, "a reconnect", func() bool { return len(client.seen()) > connections+1 && client.isConnected() })
	if _, off := client.Offers(); off[FreshContext] == "" {
		t.Error("on again without a new version")
	}
	fake.set(func() { fake.environment = strings.Replace(usual, "0.1.17", "0.1.18", 1) })
	fake.dropSockets()
	eventually(t, "the new version with everything on", func() bool {
		version, off := client.Offers()
		return version == "0.1.18" && len(off) == 0
	})
}

// T3 ends a healthy stream too: when its buffer for this reader is full, or a read from its store fails.
func TestFollowGoesOnAfterT3EndsARunningStream(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
			return
		}
		if payload["afterSequence"] == nil {
			s.chunk(id, runEvent(10, "running"))
			s.exit(id, streamFailed)
			return
		}
		s.chunk(id, runEvent(int(payload["afterSequence"].(float64))+1, "running"))
	})
	var read []int64
	err := fake.run().Follow(t.Context(), "thread:1", 0, func(update Update) error {
		if update.Lost {
			return nil
		}
		if read = append(read, update.Sequence); len(read) == 2 {
			return errEnough
		}
		return nil
	})
	if err != errEnough || !slices.Equal(read, []int64{10, 11}) {
		t.Errorf("read %v and ended with %v", read, err)
	}
}

const streamFailed = `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"_tag":"OrchestrationV2GetThreadProjectionError","threadId":"thread:1","message":"Failed while streaming orchestration V2 thread thread:1"}}]}`

// A new event between two failures starts the waiting anew; a snapshot doesn't, as T3 can send one each time.
func TestAStreamThatKeepsEndingIsAskedForLessAndLess(t *testing.T) {
	for name, test := range map[string]struct {
		entry   func(n int) entry
		atLeast time.Duration // for 6 tries
		atMost  time.Duration
	}{
		"only snapshots": {snapshot, 1550 * time.Millisecond, time.Minute}, // 50+100+200+400+800
		"new events":     {func(n int) entry { return runEvent(n, "running") }, 250 * time.Millisecond, 1500 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			var asked []time.Time
			enough := make(chan struct{})
			fake.serves(func(s *socket, id, method string, _ map[string]any) {
				if method == "orchestration.getThreadProjection" {
					s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
					return
				}
				n := 0
				fake.set(func() { asked = append(asked, time.Now()); n = len(asked) })
				if n == 6 {
					close(enough)
				}
				s.chunk(id, test.entry(n), entry(`{"kind":"synchronized"}`)) // T3 sends that each time as well
				s.exit(id, streamFailed)
			})
			client := fake.run(func(c *Client) { c.firstDelay = 50 * time.Millisecond })
			eventually(t, "a connection", client.isConnected)
			ctx, cancel := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() { ended <- client.Follow(ctx, "thread:1", 0, func(Update) error { return nil }) }()
			<-enough
			cancel()
			if err := result(t, ended); !errors.Is(err, context.Canceled) {
				t.Errorf("ended with %v", err)
			}
			fake.set(func() {
				if took := asked[5].Sub(asked[0]); took < test.atLeast || took > test.atMost {
					t.Errorf("6 tries took %v", took)
				}
			})
		})
	}
}

// The connection looks fine then, so nothing else would tell.
func TestAStreamThatKeepsEndingIsToldOnceUntilItRecovers(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	client := fake.run(func(c *Client) { c.longestDelay = 6 * c.firstDelay })
	eventually(t, "a connection", client.isConnected)
	told := func() (count int) {
		for _, err := range client.seen() {
			if err != nil && strings.Contains(err.Error(), "ending the stream of thread thread:1") {
				count++
			}
		}
		return count
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tries, toldBy := 0, map[int]int{}
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
			return
		}
		try, count := 0, told()
		fake.set(func() { tries++; try = tries; toldBy[try] = count })
		s.chunk(id, entry(`{"kind":"synchronized"}`))
		if try == 10 {
			s.chunk(id, runEvent(1, "running"))
		}
		if try == 20 {
			cancel()
		}
		s.exit(id, streamFailed)
	})
	if err := client.Follow(ctx, "thread:1", 0, func(Update) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Errorf("ended with %v", err)
	}
	fake.set(func() { // the waits are 1, 2, 4 and then 6 times the first
		for try, want := range map[int]int{4: 0, 5: 1, 10: 1, 13: 1, 14: 2, 20: 2} {
			if toldBy[try] != want {
				t.Errorf("told %d times by try %d, want %d", toldBy[try], try, want)
			}
		}
	})
}

func TestALostConnectionStartsTheWaitForAStreamAnew(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	var lost time.Time
	tries, again := 0, make(chan time.Duration, 1)
	fake.serves(func(s *socket, id, _ string, _ map[string]any) {
		try := 0
		fake.set(func() {
			if tries++; tries == 7 {
				lost = time.Now()
			}
			try = tries
		})
		switch {
		case try < 7:
			s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Interrupt","fiberId":4}]}`)
		case try == 7: // without the lost connection the next wait would be 1.28 s
			_ = s.Close()
		default:
			fake.set(func() { again <- time.Since(lost) })
			s.chunk(id, runEvent(1, "running"))
		}
	})
	client := fake.run(func(c *Client) { c.firstDelay = 20 * time.Millisecond })
	eventually(t, "a connection", client.isConnected)
	if err := client.Follow(t.Context(), "thread:1", 0, func(update Update) error {
		if update.Lost {
			return nil
		}
		return errEnough
	}); err != errEnough {
		t.Fatal(err)
	}
	if waited := <-again; waited > time.Second {
		t.Errorf("asked again only after %v", waited)
	}
}

func TestFollowAcksByItsRequestAndEndsItsStream(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	acked := make(chan string, 1)
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		if method != "orchestration.subscribeThread" {
			s.exit(id, `{"_tag":"Success","value":{}}`)
			return
		}
		if payload["requestCompletionMarker"] != true {
			t.Errorf("asked with %v", payload)
		}
		s.write(`{"_tag":"Chunk","requestId":"` + id + `","values":[` + string(runEvent(1, "running")) + `]}`)
		acked <- id + " " + <-s.acks
		s.chunk(id, runEvent(2, "running"))
	})
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	if err := client.Call(t.Context(), "first", nil, nil); err != nil { // so that the stream isn't request 1
		t.Fatal(err)
	}
	err := client.Follow(t.Context(), "thread:1", 0, func(update Update) error {
		if update.Sequence == 2 {
			return errEnough
		}
		return nil
	})
	if err != errEnough || <-acked != "2 2" {
		t.Errorf("ended with %v", err)
	}
	eventually(t, "the end of the stream in T3", func() bool { return fake.count("Interrupt 2") == 1 })
	if !client.isConnected() {
		t.Error("the connection ended as well")
	}
}

func TestResumingChecksTheThreadAgainstTheContract(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, method string, _ map[string]any) {
		if method == "orchestration.getThreadProjection" {
			s.exit(id, `{"_tag":"Success","value":{}}`)
			return
		}
		s.chunk(id, runEvent(8, "running"))
	})
	client := fake.run()
	_ = client.Follow(t.Context(), "thread:1", 7, func(Update) error { return errEnough })
	if _, off := client.Offers(); off[Delivery] == "" {
		t.Error("delivery stays on though the thread lacks everything")
	}
}

func TestASilentT3EndsTheConnection(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	client := NewClient(fake.keys, func(error) {})
	client.silenceLimit = 100 * time.Millisecond
	client.renewCheck = 10 * time.Millisecond
	ended := make(chan error, 1)
	go func() { ended <- client.connect(t.Context(), stored(t, fake.keys)) }()
	if err := result(t, ended); err != ErrLost {
		t.Errorf("ended with %v", err)
	}
}

func TestCallWithoutAResultSaysThatItWentThrough(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	if err := client.Call(t.Context(), "orchestration.dispatchCommand", nil, nil); err != nil {
		t.Errorf("ended with %v", err)
	}
}

// /status asks for lists that nothing else reads. A T3 that changed them must not lose its messages for that.
func TestACallLeavesTheContractAlone(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, _ string, _ map[string]any) {
		s.exit(id, `{"_tag":"Success","value":{"thread":7,"subagents":"none","runtimeRequests":{}}}`)
	})
	client := fake.run()
	eventually(t, "the connection", client.isConnected)
	var raw json.RawMessage
	if err := client.Call(t.Context(), "orchestration.getThreadProjection", map[string]any{"threadId": "thread:1", "fields": []string{"subagents"}}, &raw); err != nil || !strings.Contains(string(raw), `"subagents":"none"`) {
		t.Fatalf("got %s, %v", raw, err)
	}
	if _, off := client.Offers(); len(off) != 0 {
		t.Errorf("off now: %v", off)
	}
}

// At the start of the adapter the whole thread has just come over this connection.
func TestTheThreadIsFetchedOnceForTheCheck(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.serves(func(s *socket, id, method string, payload map[string]any) {
		switch {
		case method == "orchestration.getThreadProjection":
			s.exit(id, `{"_tag":"Success","value":`+emptyThread+`}`)
		case payload["afterSequence"] == nil:
			s.chunk(id, snapshot(7))
		default:
			s.chunk(id, runEvent(8, "running"))
		}
	})
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	read := func(thread string, after int64) (sequence int64) {
		err := client.Follow(t.Context(), thread, after, func(update Update) error {
			if sequence = update.Sequence; update.Lost {
				return nil
			}
			return errEnough
		})
		if err != errEnough {
			t.Error(err)
		}
		return sequence
	}
	fetched := func() int { return fake.count("orchestration.getThreadProjection") }
	if first, then := read("thread:1", 0), read("thread:1", 7); first != 7 || then != 8 || fetched() != 0 {
		t.Errorf("read %d and %d, and fetched the thread %d times more", first, then, fetched())
	}
	if read("thread:2", 7); fetched() != 1 {
		t.Errorf("another thread was fetched %d times", fetched())
	}
	connections := len(client.seen())
	fake.dropSockets()
	eventually(t, "a reconnect", func() bool { return len(client.seen()) > connections+1 && client.isConnected() })
	if read("thread:1", 7); fetched() != 2 { // it may be another version of T3 now
		t.Errorf("after a new connection it was fetched %d times", fetched()-1)
	}
}
