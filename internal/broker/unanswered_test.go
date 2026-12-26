package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/queue"
)

// quietSession is an adapter whose host gives no receipts, with a process of its
// own that a test can end.
type quietSession struct {
	t    *testing.T
	b    *Broker
	key  RouteKey
	proc *exec.Cmd
	peer *ipc.Conn
	drop func() // closes the connection and waits until the broker has seen it
}

func newQuietSession(t *testing.T, b *Broker, key RouteKey) *quietSession {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX sleep helper not available on Windows")
	}
	s := &quietSession{t: t, b: b, key: key, proc: exec.Command("sleep", "60")}
	if err := s.proc.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.kill)
	s.connect()
	if err := s.peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Target: "dm"}); err != nil {
		t.Fatal(err)
	}
	readOp(t, s.peer, ipc.OpAttached)
	return s
}

func (s *quietSession) kill() { _ = s.proc.Process.Kill(); _ = s.proc.Wait() }

func (s *quietSession) connect() {
	s.t.Helper()
	brokerEnd, adapterEnd := net.Pipe()
	done := make(chan struct{})
	go func() { s.b.HandleConn(brokerEnd); close(done) }()
	s.peer = ipc.NewConn(adapterEnd)
	s.drop = func() { _ = adapterEnd.Close(); <-done }
	s.t.Cleanup(s.drop)
	if err := s.peer.WriteJSON(ipc.HelloMsg{Build: "test", Op: ipc.OpHello, CLI: "grok", PID: s.proc.Process.Pid, CWD: "/x"}); err != nil {
		s.t.Fatal(err)
	}
	readOp(s.t, s.peer, ipc.OpHelloAck)
}

// receive has the session take message id, which leaves the queue with that.
func (s *quietSession) receive(id int64) {
	s.t.Helper()
	for !s.b.Workers.Submit(s.key, Job{Kind: JobInbound, Inbound: inboundOn(s.key.ChatID, nil, id, "hello")}) {
		time.Sleep(time.Millisecond) // the idle worker is just ending
	}
	var push ipc.InboundMsg
	if err := json.Unmarshal(readOp(s.t, s.peer, ipc.OpInbound), &push); err != nil {
		s.t.Fatal(err)
	}
	if err := s.peer.WriteJSON(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: id, DeliveryToken: push.DeliveryToken, OK: true, Count: push.Covered}); err != nil {
		s.t.Fatal(err)
	}
	if n := pendingWithin(s.t, s.b, s.key, 0); n != 0 {
		s.t.Fatalf("queued after the delivery: %d", n)
	}
}

func quietBroker(t *testing.T) (*Broker, RouteKey) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	b.Workers.idle = 20 * time.Millisecond
	return b, MakeRouteKey("telegram", 42, nil)
}

func TestUnansweredMessageComesBackWhenItsSessionDies(t *testing.T) {
	pastIdle := func() { time.Sleep(100 * time.Millisecond) }
	for _, tc := range []struct {
		name string
		end  func(b *Broker, s *quietSession)
	}{
		{"in a turn longer than the worker's idle time", func(_ *Broker, s *quietSession) { pastIdle(); s.kill(); s.drop() }},
		{"after a reconnect", func(_ *Broker, s *quietSession) { s.drop(); s.connect(); s.kill(); s.drop() }},
		{"after a reconnect, with the next session there first", func(b *Broker, s *quietSession) {
			s.drop()
			s.connect()
			s.drop()
			s.kill()
			newQuietSession(t, b, s.key)
		}},
		{"with nobody looking", func(_ *Broker, s *quietSession) { s.drop(); pastIdle(); s.kill() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, key := quietBroker(t)
			s := newQuietSession(t, b, key)
			s.receive(50)
			tc.end(b, s)
			if n := pendingWithin(t, b, key, 1); n != 1 {
				t.Fatalf("queued after the death: %d, want 1", n)
			}
		})
	}
}

func TestAnsweredMessageStaysAwayAfterAQuit(t *testing.T) {
	b, key := quietBroker(t)
	s := newQuietSession(t, b, key)
	s.receive(50)
	if err := s.peer.WriteJSON(ipc.ToolCallReq{Op: ipc.OpToolCall, ID: "1", Name: "reply", Args: map[string]any{"text": "answer"}}); err != nil {
		t.Fatal(err)
	}
	readOp(t, s.peer, ipc.OpToolResult)
	s.kill()
	s.drop()
	done := make(chan BacklogResult, 1) // the worker answers this after the death
	b.Workers.Submit(key, Job{Kind: JobBacklog, Backlog: &BacklogJob{ResultCh: done}})
	if r := <-done; r.Err != nil || r.Total != 0 {
		t.Fatalf("queued after the quit: %+v", r)
	}
}

func TestWorkerEndsForUnansweredMessageOnATopicNobodyHolds(t *testing.T) {
	b, key := quietBroker(t)
	s := newQuietSession(t, b, key)
	s.receive(50)
	b.Workers.mu.Lock()
	w := b.Workers.workers[key]
	b.Workers.mu.Unlock()
	time.Sleep(60 * time.Millisecond)
	if w == nil || workerExited(w) {
		t.Fatal("the worker ended while the session had not answered")
	}
	if err := s.peer.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-w.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("the worker outlives the claim")
	}
}

// Deliveries: 1 and 2 merged, then 3.
func TestReplyRetiresOnlyWhatItAnswers(t *testing.T) {
	reply := func(replyTo any) *OutboundJob {
		args := map[string]any{"text": "answer"}
		if replyTo != nil {
			args["reply_to"] = replyTo
		}
		return &OutboundJob{Tool: "reply", Args: args}
	}
	all := []int64{1, 2, 3}
	for _, tc := range []struct {
		name  string
		job   *OutboundJob
		setup func(w *RouteWorker, owner *Stub, job *OutboundJob)
		want  []int64
	}{
		{"without reply_to", reply(nil), nil, nil},
		{"to one message of a merged delivery", reply(float64(1)), nil, []int64{3}},
		{"to an unknown message", reply(float64(99)), nil, all},
		{"called before the last delivery", reply(nil), func(_ *RouteWorker, _ *Stub, job *OutboundJob) { job.CalledAt = time.Unix(150, 0) }, []int64{3}},
		{"another tool", &OutboundJob{Tool: "react", Args: map[string]any{"message_id": float64(3), "emoji": "👍"}}, nil, all},
		{"failed", reply(nil), func(w *RouteWorker, _ *Stub, _ *OutboundJob) {
			registerTestChannel(w.broker, &fakeChannel{sendReplyErr: os.ErrDeadlineExceeded})
		}, all},
		{"from a session with receipts", reply(nil), func(_ *RouteWorker, owner *Stub, _ *OutboundJob) { owner.ReceiptConfirming = true }, all},
		{"from a session that lost the topic", reply(nil), func(w *RouteWorker, owner *Stub, _ *OutboundJob) { w.broker.Routes.Release(w.key, owner.ConnID) }, all},
		{"deliveries of another session", reply(nil), func(w *RouteWorker, _ *Stub, _ *OutboundJob) {
			for i := range w.pendingAck {
				w.pendingAck[i].owner = &Stub{CLI: "grok", PID: 1}
			}
		}, all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, w, owner, _ := shadowFixture(t)
			in := func(id int64) *c3types.Inbound { return inboundOn(-100, nil, id, "hello") }
			w.trackPendingOccurrencesFor(owner, time.Unix(100, 0), unsourcedInbounds([]*c3types.Inbound{in(1), in(2)}))
			w.trackPendingOccurrencesFor(owner, time.Unix(200, 0), unsourcedInbounds([]*c3types.Inbound{in(3)}))
			tc.job.Owner, tc.job.CalledAt = owner, time.Unix(300, 0)
			if tc.setup != nil {
				tc.setup(w, owner, tc.job)
			}
			result := make(chan OutboundResult, 1)
			tc.job.ResultCh = result
			w.dispatchOutbound(context.Background(), tc.job)
			if r := <-result; (r.Err != nil) != (tc.name == "failed") {
				t.Fatal(r.Err)
			}
			var left []int64
			for _, p := range w.pendingAck {
				for _, source := range p.sources {
					left = append(left, source.MessageID)
				}
			}
			if !slices.Equal(left, tc.want) {
				t.Fatalf("still unanswered: %v, want %v", left, tc.want)
			}
		})
	}
}

func TestDeathRestoresOnlyTheDeadSessionsMessages(t *testing.T) {
	b, w, live, _ := shadowFixture(t)
	dead := &Stub{CLI: "grok", PID: deadPID(t), ConnID: 9}
	in := func(id int64) []inboundOccurrence {
		return unsourcedInbounds([]*c3types.Inbound{inboundOn(-100, nil, id, "hello")})
	}
	w.trackPendingOccurrencesFor(dead, time.Now(), in(1))
	w.trackPendingOccurrencesFor(live, time.Now(), in(2))
	w.flushPendingAckFor(dead, "The session exited")
	rows, err := b.Queue.Peek(queueRouteKey(w.key), -1)
	if err != nil || len(rows) != 1 || rows[0].MessageID != 1 {
		t.Fatalf("restored %+v, %v; want message 1 alone", rows, err)
	}
	if len(w.pendingAck) != 1 || w.pendingAck[0].owner != live {
		t.Fatalf("the living session's delivery is gone: %+v", w.pendingAck)
	}
}

func TestDeathNoticeAFullWorkerCannotTakeIsLogged(t *testing.T) {
	b, key := quietBroker(t)
	logs := &matrixLogBuffer{}
	previous := log.Writer()
	log.SetOutput(logs)
	defer log.SetOutput(previous)
	b.Workers.mu.Lock()
	b.Workers.workers[key] = &RouteWorker{queue: make(chan Job), done: make(chan struct{})}
	b.Workers.mu.Unlock()
	b.notifyHolderDeath(key, &Stub{CLI: "grok", PID: 1})
	if !strings.Contains(logs.text(), "queue full") {
		t.Fatalf("no log line: %q", logs.text())
	}
}

func TestMessageDuringADrainIsDeliveredAfterIt(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	s, frames := negotiatedHolder(t, b, key, 1)
	send := func(id int64) {
		b.Workers.Submit(key, Job{Kind: JobInbound, Inbound: inboundOn(-100, nil, id, "hello")})
	}
	send(1)
	first := nextDeliver(t, frames)
	waits := func(want int) { // past their window, and not on their way
		waitForVoiceCondition(t, fmt.Sprintf("%d waiting messages", want), func() bool {
			seen := make(chan BacklogResult, 1)
			b.Workers.Submit(key, Job{Kind: JobBacklog, Backlog: &BacklogJob{ResultCh: seen}})
			return (<-seen).Total == want
		})
	}
	send(2)
	waits(1)
	drainTestHookAfterCopy = func() { // 2 is copied; 1 is confirmed and 3 arrives
		b.Workers.Submit(key, Job{Kind: JobAttemptResult, AttemptResult: resultFor(s, first, "confirmed")})
		pendingWithin(t, b, key, 1)
		send(3)
		waits(2)
	}
	defer func() { drainTestHookAfterCopy = nil }()
	if res, err := b.Drain(DrainSpec{Source: key, Target: MakeRouteKey("telegram", -200, nil)}); err != nil || res.RemovedFromSource != 1 {
		t.Fatalf("drain: %+v, %v", res, err)
	}
	if f := nextDeliver(t, frames); f.Inbound.MessageID != 3 {
		t.Fatalf("delivered message %d, want 3", f.Inbound.MessageID)
	}
}

func TestDeliveryIsTriedAgainAfterAnUnreadableQueue(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, fastDebounceTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	key := MakeRouteKey("telegram", -100, nil)
	if err := b.Queue.Append(queueRouteKey(key), inboundOn(-100, nil, 1, "hello")); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(filepath.Dir(b.Queue.RetentionDir()), queueRouteKey(key).File()+".jsonl")
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	_, frames := negotiatedHolder(t, b, key, 1)
	tried := make(chan BacklogResult, 1)
	b.Workers.Submit(key, Job{Kind: JobBacklog, Backlog: &BacklogJob{Notice: true, ResultCh: tried}})
	if r := <-tried; r.Err == nil {
		t.Fatal("setup: the queue is readable")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".saved", path); err != nil {
		t.Fatal(err)
	}
	select {
	case <-frames:
	case <-time.After(10 * time.Second):
		t.Fatal("the message was not delivered once the queue was back")
	}
}

// Telegram, and C3 for uploaded files, hand a message over again that could not
// be stored; for the web chat and boards the live session is the only chance.
func TestUnstoredMessageGoesLiveOnlyWhenNobodySendsItAgain(t *testing.T) {
	for _, tc := range []struct {
		name, notice string
		isLive       bool
		send         func(w *RouteWorker, in *c3types.Inbound)
	}{
		{"typed", "send it again", true, func(w *RouteWorker, in *c3types.Inbound) {
			w.flushInbounds(context.Background(), []*c3types.Inbound{in})
		}},
		{"uploaded", "C3 will redeliver it", false, func(w *RouteWorker, in *c3types.Inbound) {
			in.Attachments = []c3types.Attachment{{Kind: "file", FileID: "upload"}}
			result := make(chan error, 1)
			w.handleUpload(context.Background(), &UploadJob{Inbound: in, ResultCh: result})
			if err := <-result; err == nil {
				t.Error("an upload that was not stored counts as handed over")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearFetchTestEnvironment(t)
			b, _, web := brokerWithWeb(t, nil)
			t.Cleanup(b.Shutdown)
			key := MakeRouteKey("web", 42, nil)
			_, frames := liveHolderFrames(t, b, key)
			dir := t.TempDir()
			var err error
			if b.Queue, err = queue.NewStore(dir); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			w := newRouteWorker(context.Background(), key, time.Hour, b)
			t.Cleanup(w.Stop)
			in := inboundOn(42, nil, 11, "disk full")
			in.Channel = "web"
			tc.send(w, in)
			if tc.isLive {
				if push := waitInboundPush(t, frames); push.Inbound.Text != "disk full" || push.Covered != 0 {
					t.Fatalf("pushed %+v", push)
				}
			} else if len(w.pendingAck) != 0 {
				t.Fatal("pushed to the session although it comes again")
			}
			replies := web.sendRepliesSnapshot()
			if len(replies) != 1 || !strings.Contains(replies[0].Text, tc.notice) {
				t.Fatalf("notices: %+v, want %q", replies, tc.notice)
			}
		})
	}
}
