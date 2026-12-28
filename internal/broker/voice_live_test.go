package broker

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

type liveVoiceTestChannel struct {
	*fakeChannel
	mu            sync.Mutex
	nextID        int64
	shows         []c3types.TranscribingArgs
	readbacks     []c3types.ReadbackArgs
	edits         []c3types.EditArgs
	replies       []c3types.ReplyArgs
	removed       []int64
	showHook      func(c3types.TranscribingArgs) (int64, error)
	editHook      func(c3types.EditArgs) error
	replyHook     func(c3types.ReplyArgs) error
	removeHook    func(chatID, message int64) error
	editErr       error
	fetchHook     func(ctx context.Context, fileID string) (string, int64, error)
	showWaiters   map[int64]chan struct{}
	readbackEvent chan c3types.ReadbackArgs
	showEvent     chan c3types.TranscribingArgs
	editEvent     chan c3types.EditArgs
	replyEvent    chan c3types.ReplyArgs
}

func newLiveVoiceTestChannel() *liveVoiceTestChannel {
	return &liveVoiceTestChannel{
		fakeChannel:   &fakeChannel{},
		nextID:        500,
		readbackEvent: make(chan c3types.ReadbackArgs, 32),
		showEvent:     make(chan c3types.TranscribingArgs, 32),
		editEvent:     make(chan c3types.EditArgs, 32),
		replyEvent:    make(chan c3types.ReplyArgs, 32),
	}
}

func (c *liveVoiceTestChannel) markShownLocked(replyTo int64) {
	if c.showWaiters == nil {
		c.showWaiters = make(map[int64]chan struct{})
	}
	if w, ok := c.showWaiters[replyTo]; ok {
		select {
		case <-w:
		default:
			close(w)
		}
	} else {
		w = make(chan struct{})
		close(w)
		c.showWaiters[replyTo] = w
	}
}

func (c *liveVoiceTestChannel) shown(replyTo int64) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.showWaiters == nil {
		c.showWaiters = make(map[int64]chan struct{})
	}
	w, ok := c.showWaiters[replyTo]
	if !ok {
		w = make(chan struct{})
		c.showWaiters[replyTo] = w
		for _, s := range c.shows {
			if s.ReplyTo == replyTo {
				close(w)
				break
			}
		}
	}
	return w
}

func (c *liveVoiceTestChannel) ShowTranscribing(args c3types.TranscribingArgs) (int64, error) {
	if c.showHook != nil {
		id, err := c.showHook(args)
		c.mu.Lock()
		c.shows = append(c.shows, args)
		c.markShownLocked(args.ReplyTo)
		c.mu.Unlock()
		select {
		case c.showEvent <- args:
		default:
		}
		return id, err
	}
	c.mu.Lock()
	id := args.Message
	if id == 0 {
		c.nextID++
		id = c.nextID
	}
	c.shows = append(c.shows, args)
	c.markShownLocked(args.ReplyTo)
	c.mu.Unlock()
	select {
	case c.showEvent <- args:
	default:
	}
	return id, nil
}

func (c *liveVoiceTestChannel) SendReadback(args c3types.ReadbackArgs) (int64, error) {
	return c.SendReadbackWithHeld(args, 0)
}

func (c *liveVoiceTestChannel) SendReadbackWithHeld(args c3types.ReadbackArgs, _ int) (int64, error) {
	c.mu.Lock()
	c.readbacks = append(c.readbacks, args)
	id := args.Message
	if id == 0 {
		c.nextID++
		id = c.nextID
	}
	c.mu.Unlock()
	select {
	case c.readbackEvent <- args:
	default:
	}
	return id, nil
}

func (c *liveVoiceTestChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	c.mu.Lock()
	c.edits = append(c.edits, args)
	err := c.editErr
	hook := c.editHook
	c.mu.Unlock()
	if hook != nil {
		err = hook(args)
	}
	select {
	case c.editEvent <- args:
	default:
	}
	if err != nil {
		return nil, err
	}
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}

func (c *liveVoiceTestChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	c.mu.Lock()
	c.replies = append(c.replies, args)
	hook := c.replyHook
	c.nextID++
	id := c.nextID
	c.mu.Unlock()
	if hook != nil {
		if err := hook(args); err != nil {
			return 0, err
		}
	}
	select {
	case c.replyEvent <- args:
	default:
	}
	return id, nil
}

func (c *liveVoiceTestChannel) ShowWork(int64, *int64, int64, []channel.WorkLine, int, string) (int64, error) {
	return 0, channel.ErrNotNow
}

func (c *liveVoiceTestChannel) RemoveWork(chatID int64, message int64) error {
	c.mu.Lock()
	hook := c.removeHook
	c.mu.Unlock()
	if hook != nil {
		if err := hook(chatID, message); err != nil {
			return err
		}
	}
	c.mu.Lock()
	c.removed = append(c.removed, message)
	c.mu.Unlock()
	return nil
}

func (c *liveVoiceTestChannel) LastMessage(int64, *int64) int64 { return 0 }

func (c *liveVoiceTestChannel) FetchVoice(ctx context.Context, fileID string) (string, int64, error) {
	if c.fetchHook != nil {
		return c.fetchHook(ctx, fileID)
	}
	f, err := os.CreateTemp("", "c3-live-voice-*.oga")
	if err != nil {
		return "", 0, err
	}
	_, _ = f.WriteString("OggS")
	_ = f.Close()
	return f.Name(), 4, nil
}

func (c *liveVoiceTestChannel) showCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.shows)
}

func liveVoiceBroker(t *testing.T, ch channel.Channel, mf *mappings.MappingsFile) *Broker {
	t.Helper()
	t.Setenv("C3_QUEUE_DIR", t.TempDir())
	t.Setenv("TMPDIR", t.TempDir())
	if mf == nil {
		mf = &mappings.MappingsFile{
			SchemaVersion: 1,
			Channels: map[string]mappings.ChannelConfig{
				"telegram": {DebounceMS: 20, DebounceMaxMessages: 50},
			},
		}
	}
	b := newTestBroker(t, mf)
	b.chMu.Lock()
	b.channels[ch.Name()] = &channelRegistration{Channel: ch}
	b.chMu.Unlock()
	t.Cleanup(func() { b.ShutdownWithin(2 * time.Second) })
	return b
}

func TestVoiceLive_ShowsBeforeSTTEndsAndRemembersFirstService(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)
	_, pushes := liveHolderFrames(t, b, route)

	sttEntered := make(chan struct{})
	releaseSTT := make(chan struct{})
	var callNum atomic.Int32
	b.Plugins.OnVoiceReceived(func(_ context.Context, p c3types.VoicePayload) (string, error) {
		n := callNum.Add(1)
		if n == 1 {
			close(sttEntered)
			<-releaseSTT
			p.Report("OpenRouter", "google/gemini-3.7-flash")
			p.Report("Soniox", "stt-async-v5")
			return "first words", nil
		}
		// Second note confirms the remembered first service (no extra edit).
		<-ch.shown(p.MessageID)
		p.Report("OpenRouter", "google/gemini-3.7-flash")
		return "second words", nil
	})

	_, v1, _ := schedulerVoice(9001, "live-1")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v1}) {
		t.Fatal("submit v1 rejected")
	}

	// Message must be shown BEFORE STT finishes.
	select {
	case <-sttEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("STT never started")
	}
	select {
	case s := <-ch.showEvent:
		if s.Message != 0 || s.ReplyTo != 9001 || s.Service != "" || s.Model != "" {
			t.Fatalf("initial show = %+v, want Message=0 ReplyTo=9001 empty service/model", s)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ShowTranscribing not called before STT ended")
	}

	close(releaseSTT)
	rb1 := <-ch.readbackEvent
	if rb1.Message != 501 || rb1.Transcript != "first words" {
		t.Fatalf("readback1 = %+v, want Message=501 Transcript='first words'", rb1)
	}
	waitInboundPush(t, pushes)

	// Drain any intermediate engine edits from note 1 before checking note 2.
	showsBefore2 := ch.showCount()

	// Note 2 must start with remembered OpenRouter / gemini-3.7-flash and not edit again on confirm.
	_, v2, _ := schedulerVoice(9002, "live-2")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v2}) {
		t.Fatal("submit v2 rejected")
	}
	rb2 := <-ch.readbackEvent
	if rb2.Message != 502 || rb2.Transcript != "second words" {
		t.Fatalf("readback2 = %+v, want Message=502 Transcript='second words'", rb2)
	}
	ch.mu.Lock()
	note2Shows := ch.shows[showsBefore2:]
	ch.mu.Unlock()
	if len(note2Shows) != 1 || note2Shows[0].Service != "OpenRouter" || note2Shows[0].Model != "google/gemini-3.7-flash" {
		t.Fatalf("note 2 shows = %+v, want exactly 1 show with remembered OpenRouter/google/gemini-3.7-flash", note2Shows)
	}
}

func TestVoiceLive_SkippedWhenSTTOffForGuestsAndTranscriptOnly(t *testing.T) {
	t.Run("stt_off", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		b := liveVoiceBroker(t, ch, nil)
		route := MakeRouteKey("telegram", -100, nil)
		_, v, _ := schedulerVoice(9101, "stt-off")
		if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
			t.Fatal("submit rejected")
		}
		select {
		case <-ch.replyEvent:
		case <-time.After(5 * time.Second):
			t.Fatal("expected failure reply when STT off")
		}
		if ch.showCount() != 0 {
			t.Fatalf("ShowTranscribing called %d times when STT off, want 0", ch.showCount())
		}
	})

	t.Run("guest_chat", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		mf := &mappings.MappingsFile{
			SchemaVersion: 1,
			Allowlist:     &mappings.Allowlist{GuestGroups: []int64{-200}},
			Channels: map[string]mappings.ChannelConfig{
				"telegram": {
					DebounceMS:          20,
					DebounceMaxMessages: 50,
				},
			},
		}
		b := liveVoiceBroker(t, ch, mf)
		b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
			return "guest words", nil
		})
		route := MakeRouteKey("telegram", -200, nil)
		_, v, _ := schedulerVoice(9102, "guest-note")
		v.ChatID = -200
		if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
			t.Fatal("submit rejected")
		}
		rb := <-ch.readbackEvent
		if rb.Message != 0 || rb.Transcript != "guest words" {
			t.Fatalf("guest readback = %+v, want Message=0", rb)
		}
		if ch.showCount() != 0 {
			t.Fatalf("ShowTranscribing called %d times for guest chat, want 0", ch.showCount())
		}
	})

	t.Run("transcript_only_retranscribe", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		b := liveVoiceBroker(t, ch, nil)
		b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
			return "caller words", nil
		})
		route := MakeRouteKey("telegram", -100, nil)
		att := c3types.Attachment{Kind: "voice", FileID: "only-caller"}
		in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 9103, Attachments: []c3types.Attachment{att}}
		hook := make(chan voiceScheduleResult, 1)
		if err := b.Voice.ScheduleManual(route, "", in, att, true, hook); err != nil {
			t.Fatalf("ScheduleManual: %v", err)
		}
		res := <-hook
		if res.Err != nil || res.Transcript != "caller words" {
			t.Fatalf("manual result = %+v", res)
		}
		if ch.showCount() != 0 {
			t.Fatalf("ShowTranscribing called %d times for transcriptOnly, want 0", ch.showCount())
		}
	})
}

func TestVoiceLive_RetryKeepsSameMessageAndSlowNoticeEditsIt(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	var fetchCalls atomic.Int32
	fetch1Done := make(chan struct{})
	releaseFetch2 := make(chan struct{})
	ch.fetchHook = func(_ context.Context, _ string) (string, int64, error) {
		n := fetchCalls.Add(1)
		if n == 1 {
			defer close(fetch1Done)
			return "", 0, &channel.AttachmentTransientError{Err: errors.New("temp net")}
		}
		<-releaseFetch2
		f, err := os.CreateTemp("", "c3-live-retry-*.oga")
		if err != nil {
			return "", 0, err
		}
		_, _ = f.WriteString("OggS")
		_ = f.Close()
		return f.Name(), 4, nil
	}
	b := liveVoiceBroker(t, ch, nil)
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
		return "after retry", nil
	})
	b.Voice.mu.Lock()
	b.Voice.retryBase = 20 * time.Millisecond
	b.Voice.mu.Unlock()

	route := MakeRouteKey("telegram", -100, nil)
	_, v, _ := schedulerVoice(9201, "retry-fid")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}

	firstShow := <-ch.showEvent
	if firstShow.Message != 0 {
		t.Fatalf("first show = %+v, want Message=0", firstShow)
	}
	<-fetch1Done
	// Simulate 3 minutes elapsed before the next retry fails transiently, or verify slow edit directly:
	b.Voice.mu.Lock()
	for _, entry := range b.Voice.entries {
		entry.arrived = time.Now().Add(-3 * time.Minute)
	}
	b.Voice.mu.Unlock()
	// Also test slow notice editing the live message without sending a second reply:
	b.Voice.mu.Lock()
	var live *voiceLive
	for _, entry := range b.Voice.entries {
		live = entryLiveLocked(entry)
	}
	b.Voice.mu.Unlock()
	if !live.showSlow(c3types.VoiceSlowNotice) {
		t.Fatal("expected showSlow to handle slow notice on open live message")
	}
	slowShow := <-ch.showEvent
	if slowShow.Message != 501 || slowShow.Note != c3types.VoiceSlowNotice {
		t.Fatalf("slow show = %+v, want Message=501 Note=%q", slowShow, c3types.VoiceSlowNotice)
	}
	close(releaseFetch2)

	rb := <-ch.readbackEvent
	if rb.Message != 501 || rb.Transcript != "after retry" {
		t.Fatalf("readback = %+v, want Message=501", rb)
	}
	ch.mu.Lock()
	newSends := 0
	for _, s := range ch.shows {
		if s.Message == 0 {
			newSends++
		}
	}
	replies := len(ch.replies)
	ch.mu.Unlock()
	if newSends != 1 || replies != 0 {
		t.Fatalf("initial sends=%d replies=%d across retry+slow, want 1 and 0", newSends, replies)
	}
}

func TestVoiceLive_TwoNotesSecondDoneFirstDoesNotWait(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	b.Plugins.OnVoiceReceived(func(_ context.Context, p c3types.VoicePayload) (string, error) {
		<-ch.shown(p.MessageID)
		if p.FileID == "note-one" {
			close(firstStarted)
			<-releaseFirst
			return "words one", nil
		}
		return "words two", nil
	})

	_, v1, _ := schedulerVoice(9301, "note-one")
	_, v2, _ := schedulerVoice(9302, "note-two")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v1}) {
		t.Fatal("submit v1 rejected")
	}
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("note 1 never started")
	}
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v2}) {
		t.Fatal("submit v2 rejected")
	}

	// Note 2 finishes while Note 1 is still blocked; Note 2's readback must NOT wait.
	select {
	case rb := <-ch.readbackEvent:
		if rb.Transcript != "words two" || rb.Message == 0 {
			t.Fatalf("expected note 2 readback first with live Message, got %+v", rb)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("note 2 readback waited on note 1")
	}

	close(releaseFirst)
	select {
	case rb := <-ch.readbackEvent:
		if rb.Transcript != "words one" || rb.Message == 0 {
			t.Fatalf("expected note 1 readback second with live Message, got %+v", rb)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("note 1 readback did not arrive")
	}
}

func TestVoiceLive_MultiPartSharesOneMessageAndMixedFailureTakesTranscript(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)

	b.Plugins.OnVoiceReceived(func(_ context.Context, p c3types.VoicePayload) (string, error) {
		<-ch.shown(p.MessageID)
		if p.FileID == "part-ok" {
			return "part one words", nil
		}
		return "[STT FAILED: empty — see /tmp/broker.log]", nil
	})

	in := c3types.Inbound{
		Channel:   "telegram",
		ChatID:    -100,
		MessageID: 9401,
		Timestamp: time.Now(),
		Attachments: []c3types.Attachment{
			{Kind: "voice", FileID: "part-ok"},
			{Kind: "voice", FileID: "part-bad"},
		},
	}
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &in}) {
		t.Fatal("submit rejected")
	}

	rb := <-ch.readbackEvent
	if rb.Message != 501 || rb.Transcript != "part one words" {
		t.Fatalf("transcript should take the live message 501, got %+v", rb)
	}
	reply := <-ch.replyEvent
	if !strings.Contains(reply.Text, c3types.VoiceNoSpeechNotice) {
		t.Fatalf("failure part should be its own reply, got %+v", reply)
	}
	ch.mu.Lock()
	newSends := 0
	for _, s := range ch.shows {
		if s.Message == 0 {
			newSends++
		}
	}
	ch.mu.Unlock()
	if newSends != 1 {
		t.Fatalf("multi-part message sent %d initial transcribing messages, want 1", newSends)
	}
}

func TestVoiceLive_ShowInFlightWhenWordsArriveWaitsForShowNotPush(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	showEntered := make(chan struct{})
	releaseShow := make(chan struct{})
	ch.showHook = func(args c3types.TranscribingArgs) (int64, error) {
		close(showEntered)
		<-releaseShow
		return 777, nil
	}
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)
	_, pushes := liveHolderFrames(t, b, route)
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
		<-showEntered
		return "quick words", nil
	})

	_, v, _ := schedulerVoice(9501, "fast-note")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}
	<-showEntered

	// Agent push must arrive immediately even while ShowTranscribing is still blocked.
	push := waitInboundPush(t, pushes)
	if !strings.Contains(push.Inbound.Text, "quick words") {
		t.Fatalf("push = %+v", push)
	}
	// Release ShowTranscribing: readback must receive message 777.
	close(releaseShow)
	select {
	case rb := <-ch.readbackEvent:
		if rb.Message != 777 || rb.Transcript != "quick words" {
			t.Fatalf("readback = %+v, want Message=777", rb)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("readback did not arrive after show finished")
	}
}

func TestVoiceLive_HangingChannelDelaysNeitherPushNorIntake(t *testing.T) {
	origTimeout := voiceLiveTakeTimeout
	voiceLiveTakeTimeout = 80 * time.Millisecond
	t.Cleanup(func() { voiceLiveTakeTimeout = origTimeout })

	ch := newLiveVoiceTestChannel()
	unblock := make(chan struct{})
	t.Cleanup(func() { close(unblock) })
	ch.showHook = func(c3types.TranscribingArgs) (int64, error) {
		<-unblock
		return 0, nil
	}
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)
	_, pushes := liveHolderFrames(t, b, route)
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
		return "never delayed", nil
	})

	_, v, _ := schedulerVoice(9601, "hang-note")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}
	push := waitInboundPush(t, pushes)
	if !strings.Contains(push.Inbound.Text, "never delayed") {
		t.Fatalf("push = %+v", push)
	}
	// Readback times out waiting on the hung ShowTranscribing and falls back to Message=0.
	select {
	case rb := <-ch.readbackEvent:
		if rb.Message != 0 || rb.Transcript != "never delayed" {
			t.Fatalf("readback after hung show = %+v, want Message=0", rb)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("readback hung behind ShowTranscribing")
	}
}

func TestVoiceLive_StopClosesOpenMessage(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)

	sttEntered := make(chan struct{})
	b.Plugins.OnVoiceReceived(func(ctx context.Context, _ c3types.VoicePayload) (string, error) {
		close(sttEntered)
		<-ctx.Done()
		return "", ctx.Err()
	})

	_, v, _ := schedulerVoice(9701, "stop-note")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}
	<-sttEntered
	<-ch.showEvent

	b.Voice.StopWithin(2 * time.Second)
	select {
	case edit := <-ch.editEvent:
		if edit.MessageID != 501 || edit.Text != voiceStoppedNotice {
			t.Fatalf("stop edit = %+v, want MessageID=501 Text=%q", edit, voiceStoppedNotice)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ordered stop did not edit open Transcribing message")
	}
}

func TestVoiceLive_FailedSTTEditsOrFallsBackAndDeletesOld(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	ch.editErr = errors.New("edit refused")
	b := liveVoiceBroker(t, ch, nil)
	route := MakeRouteKey("telegram", -100, nil)
	b.Plugins.OnVoiceReceived(func(_ context.Context, p c3types.VoicePayload) (string, error) {
		<-ch.shown(p.MessageID)
		return "[STT FAILED: error — see /tmp/broker.log]", nil
	})

	_, v, _ := schedulerVoice(9801, "fail-note")
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}
	edit := <-ch.editEvent
	if edit.MessageID != 501 || !strings.Contains(edit.Text, c3types.VoiceTranscriptionFailureNoticePrefix) {
		t.Fatalf("edit = %+v", edit)
	}
	reply := <-ch.replyEvent
	if !strings.Contains(reply.Text, c3types.VoiceTranscriptionFailureNoticePrefix) {
		t.Fatalf("fallback reply = %+v", reply)
	}
	waitForVoiceCondition(t, "old message removed after fallback reply", func() bool {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return len(ch.removed) == 1 && ch.removed[0] == 501
	})
}

func TestVoiceLive_LoneVoiceStartsImmediatelyWithoutWaitingDebounce(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			// Deliberately long merge window: a lone voice note must not wait for it.
			"telegram": {DebounceMS: 5000, DebounceMaxMessages: 50},
		},
	}
	b := liveVoiceBroker(t, ch, mf)
	route := MakeRouteKey("telegram", -100, nil)
	started := make(chan struct{})
	b.Plugins.OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error) {
		close(started)
		return "instant", nil
	})

	_, v, _ := schedulerVoice(9901, "lone-fast")
	t0 := time.Now()
	if !b.Workers.Submit(route, Job{Kind: JobInbound, Inbound: &v}) {
		t.Fatal("submit rejected")
	}
	select {
	case <-started:
		if elapsed := time.Since(t0); elapsed > time.Second {
			t.Fatalf("lone voice waited %v (should bypass 5s debounce)", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lone voice note waited out the 5s merge window")
	}
}

func waitVoiceLiveIdle(t *testing.T, l *voiceLive) {
	t.Helper()
	waitForVoiceCondition(t, "voiceLive idle", func() bool {
		l.mu.Lock()
		defer l.mu.Unlock()
		return !l.sending
	})
}

func TestVoiceLive_FailedEngineEditRetriesAndAcceptsRepeat(t *testing.T) {
	t.Run("retries_automatically_while_open", func(t *testing.T) {
		origBase, origCap := voiceLiveRetryBase, voiceLiveRetryCap
		voiceLiveRetryBase = 5 * time.Millisecond
		voiceLiveRetryCap = 20 * time.Millisecond
		t.Cleanup(func() {
			voiceLiveRetryBase = origBase
			voiceLiveRetryCap = origCap
		})

		ch := newLiveVoiceTestChannel()
		var editAttempts atomic.Int32
		ch.showHook = func(a c3types.TranscribingArgs) (int64, error) {
			if a.Message == 0 {
				return 501, nil
			}
			if editAttempts.Add(1) <= 2 {
				return 0, channel.ErrNotNow
			}
			return 501, nil
		}

		l := newVoiceLive(c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1001})
		t.Cleanup(l.close)
		l.start(ch, "OpenRouter", "gemini")
		waitVoiceLiveIdle(t, l)

		l.updateEngine("Soniox", "stt-async-v5")
		waitForVoiceCondition(t, "engine edit retried until shown", func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return l.shownService == "Soniox" && l.shownModel == "stt-async-v5"
		})
		waitVoiceLiveIdle(t, l)
		if got := editAttempts.Load(); got < 3 {
			t.Fatalf("edit attempts = %d, want >= 3", got)
		}
	})

	t.Run("accepts_repeat_when_unshown", func(t *testing.T) {
		origBase := voiceLiveRetryBase
		voiceLiveRetryBase = time.Hour // prove the repeat triggers the edit, not the timer
		t.Cleanup(func() { voiceLiveRetryBase = origBase })

		ch := newLiveVoiceTestChannel()
		var busy atomic.Bool
		busy.Store(true)
		ch.showHook = func(a c3types.TranscribingArgs) (int64, error) {
			if a.Message != 0 && busy.Load() {
				return 0, channel.ErrNotNow
			}
			return 501, nil
		}

		l := newVoiceLive(c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1002})
		t.Cleanup(l.close)
		l.start(ch, "OpenRouter", "gemini")
		waitVoiceLiveIdle(t, l)

		l.updateEngine("Soniox", "stt-async-v5")
		waitVoiceLiveIdle(t, l)

		busy.Store(false)
		l.updateEngine("Soniox", "stt-async-v5")
		waitForVoiceCondition(t, "repeated engine report applied once chat is free", func() bool {
			l.mu.Lock()
			defer l.mu.Unlock()
			return l.shownService == "Soniox" && l.shownModel == "stt-async-v5"
		})
		waitVoiceLiveIdle(t, l)
	})

	t.Run("stops_retrying_on_close_and_refused", func(t *testing.T) {
		origBase, origCap := voiceLiveRetryBase, voiceLiveRetryCap
		voiceLiveRetryBase = 5 * time.Millisecond
		voiceLiveRetryCap = 10 * time.Millisecond
		t.Cleanup(func() {
			voiceLiveRetryBase = origBase
			voiceLiveRetryCap = origCap
		})

		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "close", err: channel.ErrNotNow},
			{name: "refused", err: channel.ErrRefused},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ch := newLiveVoiceTestChannel()
				var editAttempts atomic.Int32
				ch.showHook = func(a c3types.TranscribingArgs) (int64, error) {
					if a.Message == 0 {
						return 501, nil
					}
					editAttempts.Add(1)
					return 0, tc.err
				}

				l := newVoiceLive(c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1003})
				l.start(ch, "OpenRouter", "gemini")
				waitVoiceLiveIdle(t, l)

				l.updateEngine("Soniox", "stt-async-v5")
				waitForVoiceCondition(t, "initial edit attempt ran", func() bool {
					return editAttempts.Load() >= 1
				})
				if tc.name == "close" {
					l.close()
				}
				waitVoiceLiveIdle(t, l)
				afterStop := editAttempts.Load()
				time.Sleep(40 * time.Millisecond)
				if got := editAttempts.Load(); got != afterStop {
					t.Fatalf("retries continued after %s: before=%d after=%d", tc.name, afterStop, got)
				}
			})
		}
	})
}

func TestVoiceLive_SlowNoticeEditFailureFallsBackToReply(t *testing.T) {
	origBase := voiceLiveRetryBase
	voiceLiveRetryBase = 5 * time.Millisecond
	t.Cleanup(func() { voiceLiveRetryBase = origBase })

	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "busy", err: channel.ErrNotNow},
		{name: "network", err: errors.New("connection reset")},
		{name: "refused", err: channel.ErrRefused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ch := newLiveVoiceTestChannel()
			var slowTries atomic.Int32
			ch.showHook = func(a c3types.TranscribingArgs) (int64, error) {
				if a.Note == voiceSlowNoticeText {
					slowTries.Add(1)
					return 0, tc.err
				}
				return 501, nil
			}
			b := liveVoiceBroker(t, ch, nil)
			in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1010}
			l := newVoiceLive(in)
			t.Cleanup(l.close)
			l.start(ch, "OpenRouter", "gemini")
			waitVoiceLiveIdle(t, l)

			b.Voice.sendSlowNoticeLive(in, l)
			waitVoiceLiveIdle(t, l)

			ch.mu.Lock()
			replies := append([]c3types.ReplyArgs(nil), ch.replies...)
			ch.mu.Unlock()
			if len(replies) != 1 || !strings.Contains(replies[0].Text, voiceSlowNoticeText) {
				t.Fatalf("fallback replies = %+v, want 1 slow-notice reply", replies)
			}
			// Failed slow notice must not be retried onto the live message after falling back.
			time.Sleep(30 * time.Millisecond)
			if got := slowTries.Load(); got != 1 {
				t.Fatalf("slow edit attempts = %d, want exactly 1 (no retry after reply fallback)", got)
			}
		})
	}

	t.Run("success_does_not_double_send_reply", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		b := liveVoiceBroker(t, ch, nil)
		in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1011}
		l := newVoiceLive(in)
		t.Cleanup(l.close)
		l.start(ch, "OpenRouter", "gemini")
		waitVoiceLiveIdle(t, l)

		b.Voice.sendSlowNoticeLive(in, l)
		waitVoiceLiveIdle(t, l)

		ch.mu.Lock()
		replies := len(ch.replies)
		ch.mu.Unlock()
		if replies != 0 {
			t.Fatalf("got %d fallback replies after slow edit succeeded, want 0", replies)
		}
		l.mu.Lock()
		shownNote := l.shownNote
		l.mu.Unlock()
		if shownNote != voiceSlowNoticeText {
			t.Fatalf("shownNote = %q, want %q", shownNote, voiceSlowNoticeText)
		}
	})
}

func TestVoiceLive_TakeTimeoutRemovesLateInitialMessage(t *testing.T) {
	origTimeout := voiceLiveTakeTimeout
	voiceLiveTakeTimeout = 20 * time.Millisecond
	t.Cleanup(func() { voiceLiveTakeTimeout = origTimeout })

	ch := newLiveVoiceTestChannel()
	entered := make(chan struct{})
	release := make(chan struct{})
	ch.showHook = func(c3types.TranscribingArgs) (int64, error) {
		close(entered)
		<-release
		return 888, nil
	}

	l := newVoiceLive(c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1020})
	l.start(ch, "OpenRouter", "gemini")
	<-entered

	if id := l.take(context.Background()); id != 0 {
		t.Fatalf("take() during hung initial show = %d, want 0", id)
	}
	close(release)

	waitForVoiceCondition(t, "late initial message deleted after take timeout", func() bool {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return len(ch.removed) == 1 && ch.removed[0] == 888
	})
	waitVoiceLiveIdle(t, l)
}

func TestVoiceLive_UpdateArrivingAsRunEndsIsNeverLost(t *testing.T) {
	ch := newLiveVoiceTestChannel()
	ch.showHook = func(c3types.TranscribingArgs) (int64, error) { return 501, nil }

	const rounds = 2000
	for i := 0; i < rounds; i++ {
		l := newVoiceLive(c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1030})
		l.start(ch, "OpenRouter", "a")
		for {
			l.mu.Lock()
			shown := l.shownService == "OpenRouter"
			l.mu.Unlock()
			if shown {
				break
			}
		}
		l.updateEngine("Soniox", "b")
		for {
			l.mu.Lock()
			idle := !l.sending
			l.mu.Unlock()
			if idle {
				break
			}
		}
		l.mu.Lock()
		got := l.shownService
		l.mu.Unlock()
		if got != "Soniox" {
			t.Fatalf("round %d: shownService = %q, want Soniox (update lost as run ended)", i, got)
		}
	}
}

func TestVoiceLive_FailureNoticeFallbackRetriesRemoveOnBusy(t *testing.T) {
	origBase, origCap := voiceLiveCleanupRetryBase, voiceLiveCleanupRetryCap
	voiceLiveCleanupRetryBase = 5 * time.Millisecond
	voiceLiveCleanupRetryCap = 10 * time.Millisecond
	t.Cleanup(func() {
		voiceLiveCleanupRetryBase = origBase
		voiceLiveCleanupRetryCap = origCap
	})

	ch := newLiveVoiceTestChannel()
	ch.editErr = errors.New("telegram: 429")
	var removeTries atomic.Int32
	ch.removeHook = func(int64, int64) error {
		if removeTries.Add(1) <= 2 {
			return channel.ErrNotNow
		}
		return nil
	}

	in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1040}
	if err := sendVoiceNotice(ch, &in, c3types.VoiceStatusFailed, "failed", "", 501); err != nil {
		t.Fatalf("sendVoiceNotice fallback reply failed: %v", err)
	}
	waitForVoiceCondition(t, "busy RemoveWork retried until old message removed", func() bool {
		ch.mu.Lock()
		defer ch.mu.Unlock()
		return len(ch.removed) == 1 && ch.removed[0] == 501
	})
	if got := removeTries.Load(); got != 3 {
		t.Fatalf("remove attempts = %d, want 3", got)
	}
}

func TestVoiceLive_FailureNoticeBothEditAndReplyFailCleansOpenMessage(t *testing.T) {
	origBase, origCap := voiceLiveCleanupRetryBase, voiceLiveCleanupRetryCap
	voiceLiveCleanupRetryBase = 5 * time.Millisecond
	voiceLiveCleanupRetryCap = 10 * time.Millisecond
	t.Cleanup(func() {
		voiceLiveCleanupRetryBase = origBase
		voiceLiveCleanupRetryCap = origCap
	})

	t.Run("retries_late_edit_on_transient_error", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		var editTries atomic.Int32
		ch.editHook = func(c3types.EditArgs) error {
			if editTries.Add(1) <= 2 {
				return errors.New("telegram: 429")
			}
			return nil
		}
		ch.replyHook = func(c3types.ReplyArgs) error {
			return errors.New("telegram: 429")
		}

		in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1050}
		if err := sendVoiceNotice(ch, &in, c3types.VoiceStatusFailed, "failed", "", 501); err == nil {
			t.Fatal("expected error when both EditMessage and SendReply fail")
		}
		waitForVoiceCondition(t, "late edit replaced open Transcribing message", func() bool {
			return editTries.Load() == 3
		})
		ch.mu.Lock()
		lastEdit := ch.edits[len(ch.edits)-1]
		ch.mu.Unlock()
		if lastEdit.MessageID != 501 || !strings.Contains(lastEdit.Text, "failed") {
			t.Fatalf("last edit = %+v, want MessageID=501 with failure text", lastEdit)
		}
	})

	t.Run("removes_message_when_edit_refused_and_reply_fails", func(t *testing.T) {
		ch := newLiveVoiceTestChannel()
		ch.editErr = channel.ErrRefused
		ch.replyHook = func(c3types.ReplyArgs) error {
			return errors.New("telegram: 429")
		}

		in := c3types.Inbound{Channel: "telegram", ChatID: -100, MessageID: 1051}
		if err := sendVoiceNotice(ch, &in, c3types.VoiceStatusFailed, "failed", "", 501); err == nil {
			t.Fatal("expected error when EditMessage refused and SendReply fails")
		}
		waitForVoiceCondition(t, "refused open message removed after reply failed", func() bool {
			ch.mu.Lock()
			defer ch.mu.Unlock()
			return len(ch.removed) == 1 && ch.removed[0] == 501
		})
	})
}
