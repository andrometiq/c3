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

func (f *fakeT3) run() *running {
	r := &running{ended: make(chan error, 1)}
	r.Client = NewClient(f.keys, func(err error) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.notified = append(r.notified, err)
	})
	r.firstDelay, r.renewCheck = 5*time.Millisecond, 20*time.Millisecond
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
		if update.Events == nil {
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
	want := []string{"snapshot", "live", "run 1 starting", "run 1 running", "user_input pending, answered by live",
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
		s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"message":"no such thread"}}]}`)
	})
	err := fake.run().Follow(t.Context(), "thread:1", 0, nil)
	var refusal *CallError
	if !errors.As(err, &refusal) || refusal.Reason != "no such thread" {
		t.Errorf("ended with %v", err)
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
	for say, reason := range map[string]string{"refused as a defect": "Unknown request tag: orchestration.nope", "refused as an error": "is resolved."} {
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
