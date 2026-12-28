package broker

import (
	"context"
	"errors"
	"log"
	"runtime"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const voiceStoppedNotice = "⏸ Stopped before the words were there. After a restart they come as a new message."

var (
	voiceLiveTakeTimeout        = 10 * time.Second
	voiceLiveStopTimeout        = 5 * time.Second
	voiceLiveRetryBase          = 1 * time.Second
	voiceLiveRetryCap           = 10 * time.Second
	voiceLiveCleanupRetryBase   = 1 * time.Second
	voiceLiveCleanupRetryCap    = 10 * time.Second
	voiceLiveCleanupMaxAttempts = 6
)

// voiceLive owns the in-memory "Transcribing…" chat message for one voiceGroup.
// Show and edit calls run off the runner and route-worker goroutines so a slow
// or failing channel never delays STT or delivery to the agent.
type voiceLive struct {
	mu        sync.Mutex
	in        c3types.Inbound
	shower    channel.TranscribingShower
	ch        channel.Channel
	started   bool
	closed    bool
	abandoned bool
	refused   bool
	msgID     int64
	sending   bool
	done      chan struct{}

	retryTimer *time.Timer
	retryDelay time.Duration
	retryGen   uint64

	wantService string
	wantModel   string
	wantNote    string
	wantPending bool

	slowNote    string
	slowWaiters []chan bool

	shownService string
	shownModel   string
	shownNote    string
}

func newVoiceLive(in c3types.Inbound) *voiceLive {
	return &voiceLive{in: cloneVoiceInbound(in)}
}

func initialTranscribingNote(service, model string) string {
	if service != "" || model != "" || runtime.GOOS == "windows" {
		return ""
	}
	return "starting…"
}

// start launches the initial "Transcribing…" message in its own goroutine.
// Safe to call repeatedly across retries or multi-part voice messages: at most
// one message is ever created per voiceGroup.
func (l *voiceLive) start(ch channel.Channel, service, model string) {
	if l == nil || ch == nil {
		return
	}
	shower, ok := ch.(channel.TranscribingShower)
	if !ok {
		return
	}
	note := initialTranscribingNote(service, model)
	l.mu.Lock()
	if l.closed || l.started {
		l.mu.Unlock()
		return
	}
	l.started = true
	l.shower = shower
	l.ch = ch
	l.wantService, l.wantModel, l.wantNote = service, model, note
	l.wantPending = true
	l.sending = true
	l.done = make(chan struct{})
	l.mu.Unlock()
	go l.run()
}

// updateEngine updates the second line to service/model when it differs from
// what is already shown or queued.
func (l *voiceLive) updateEngine(service, model string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	if l.closed || !l.started || l.refused || (l.msgID == 0 && !l.sending) {
		l.mu.Unlock()
		return
	}
	nextNote := ""
	if l.slowNote != "" && l.wantNote == l.slowNote {
		nextNote = l.wantNote
	}
	alreadyCurrent := l.wantService == service && l.wantModel == model && l.wantNote == nextNote &&
		((l.msgID == 0 && l.sending) || (l.shownService == service && l.shownModel == model && l.shownNote == nextNote))
	if alreadyCurrent {
		l.mu.Unlock()
		return
	}
	l.wantService, l.wantModel, l.wantNote = service, model, nextNote
	l.wantPending = true
	l.stopRetryLocked()
	l.retryDelay = 0
	if l.sending {
		l.mu.Unlock()
		return
	}
	l.sending = true
	l.done = make(chan struct{})
	l.mu.Unlock()
	go l.run()
}

// showSlow puts the slow-note sentence on the existing "Transcribing…" message.
// It waits for the edit attempt to settle and returns false when no live message
// exists or the edit fails, so the caller can fall back to a normal reply.
func (l *voiceLive) showSlow(note string) bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	if l.closed || !l.started || l.refused || (l.msgID == 0 && !l.sending) {
		l.mu.Unlock()
		return false
	}
	if l.msgID != 0 && l.shownNote == note && l.wantNote == note {
		l.mu.Unlock()
		return true
	}
	wait := make(chan bool, 1)
	if l.slowNote != "" && l.slowNote != note {
		l.resolveSlowLocked(false)
	}
	l.wantNote = note
	l.slowNote = note
	l.wantPending = true
	l.slowWaiters = append(l.slowWaiters, wait)
	l.stopRetryLocked()
	if !l.sending {
		l.sending = true
		l.done = make(chan struct{})
		l.mu.Unlock()
		go l.run()
	} else {
		l.mu.Unlock()
	}
	return <-wait
}

func (l *voiceLive) needsEditLocked() bool {
	return l.msgID != 0 && (l.wantService != l.shownService || l.wantModel != l.shownModel || l.wantNote != l.shownNote)
}

func (l *voiceLive) finishRunLocked() {
	if l.sending {
		l.sending = false
		if l.done != nil {
			close(l.done)
			l.done = nil
		}
	}
}

func (l *voiceLive) resolveSlowLocked(ok bool) {
	if !ok && l.slowNote != "" && l.wantNote == l.slowNote {
		if l.shownNote != l.slowNote {
			l.wantNote = l.shownNote
		} else {
			l.wantNote = ""
		}
	}
	for _, ch := range l.slowWaiters {
		ch <- ok
	}
	l.slowWaiters = nil
	l.slowNote = ""
}

func (l *voiceLive) stopRetryLocked() {
	l.retryGen++
	if l.retryTimer != nil {
		l.retryTimer.Stop()
		l.retryTimer = nil
	}
}

func (l *voiceLive) scheduleRetryLocked() {
	if l.closed || l.refused || l.msgID == 0 {
		return
	}
	delay := l.retryDelay
	if delay <= 0 {
		delay = voiceLiveRetryBase
	} else {
		delay *= 2
		if delay > voiceLiveRetryCap {
			delay = voiceLiveRetryCap
		}
	}
	l.retryDelay = delay
	l.stopRetryLocked()
	gen := l.retryGen
	l.retryTimer = time.AfterFunc(delay, func() {
		l.mu.Lock()
		if l.retryGen != gen {
			l.mu.Unlock()
			return
		}
		l.retryTimer = nil
		if l.closed || l.refused || l.sending || l.msgID == 0 || !l.needsEditLocked() {
			l.mu.Unlock()
			return
		}
		l.wantPending = true
		l.sending = true
		l.done = make(chan struct{})
		l.mu.Unlock()
		go l.run()
	})
}

func (l *voiceLive) run() {
	finished := false
	finish := func() {
		l.finishRunLocked()
		finished = true
	}
	defer func() {
		if finished {
			return
		}
		l.mu.Lock()
		l.resolveSlowLocked(false)
		l.finishRunLocked()
		l.mu.Unlock()
	}()
	defer recoverGoroutine("voiceLive.run")

	for {
		l.mu.Lock()
		if l.closed || l.refused || !l.wantPending {
			l.resolveSlowLocked(false)
			finish()
			l.mu.Unlock()
			return
		}
		msgID := l.msgID
		svc, mdl, note := l.wantService, l.wantModel, l.wantNote
		l.wantPending = false
		shower := l.shower
		if msgID != 0 && svc == l.shownService && mdl == l.shownModel && note == l.shownNote {
			if note != "" && note == l.slowNote {
				l.resolveSlowLocked(true)
			}
			finish()
			l.mu.Unlock()
			return
		}
		args := c3types.TranscribingArgs{
			ChatID:  l.in.ChatID,
			TopicID: l.in.TopicID,
			ReplyTo: l.in.MessageID,
			Message: msgID,
			Service: svc,
			Model:   mdl,
			Note:    note,
		}
		l.mu.Unlock()

		id, err := shower.ShowTranscribing(args)

		l.mu.Lock()
		if err != nil {
			if !errors.Is(err, channel.ErrNotNow) {
				log.Printf("voice live: ShowTranscribing chat=%d msg=%d live=%d failed (non-fatal): %v",
					args.ChatID, args.ReplyTo, msgID, err)
			}
			l.resolveSlowLocked(false)
			if msgID == 0 {
				finish()
				l.mu.Unlock()
				return
			}
			if errors.Is(err, channel.ErrRefused) {
				l.refused = true
				l.stopRetryLocked()
				finish()
				l.mu.Unlock()
				return
			}
			if !l.closed && l.needsEditLocked() {
				l.wantPending = true
				l.scheduleRetryLocked()
			}
			finish()
			l.mu.Unlock()
			return
		}
		l.retryDelay = 0
		if msgID == 0 {
			if id == 0 {
				l.resolveSlowLocked(false)
				finish()
				l.mu.Unlock()
				return
			}
			if l.abandoned {
				ch := l.ch
				chatID := l.in.ChatID
				l.resolveSlowLocked(false)
				finish()
				l.mu.Unlock()
				if ch != nil {
					go removeLiveMessage(ch, chatID, id)
				}
				return
			}
			l.msgID = id
		}
		l.shownService, l.shownModel, l.shownNote = svc, mdl, note
		if note != "" && note == l.slowNote {
			l.resolveSlowLocked(true)
		}
		if l.closed || !l.wantPending {
			l.resolveSlowLocked(false)
			finish()
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
	}
}

// close prevents any further "Transcribing…" sends or edits from starting once
// the note's words are stored.
func (l *voiceLive) close() {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.closed = true
	l.stopRetryLocked()
	l.mu.Unlock()
}

func (l *voiceLive) markAbandoned() {
	l.mu.Lock()
	l.abandoned = true
	id := l.msgID
	l.msgID = 0
	ch := l.ch
	chatID := l.in.ChatID
	l.mu.Unlock()
	if id != 0 && ch != nil {
		go removeLiveMessage(ch, chatID, id)
	}
}

// take closes the live state, waits up to voiceLiveTakeTimeout for any in-flight
// ShowTranscribing call to settle, and transfers the message id to the caller.
func (l *voiceLive) take(ctx context.Context) int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	l.closed = true
	l.stopRetryLocked()
	done := l.done
	l.mu.Unlock()
	if done != nil {
		timer := time.NewTimer(voiceLiveTakeTimeout)
		defer timer.Stop()
		select {
		case <-done:
		case <-timer.C:
			l.markAbandoned()
			return 0
		case <-ctx.Done():
			l.markAbandoned()
			return 0
		}
	}
	l.mu.Lock()
	id := l.msgID
	l.msgID = 0
	l.mu.Unlock()
	return id
}

// removeLiveMessage deletes a stale "Transcribing…" message off the caller's
// goroutine, retrying boundedly on transient / ErrNotNow responses so a busy
// chat does not leave "Transcribing…" behind forever.
func removeLiveMessage(ch channel.Channel, chatID, msgID int64) {
	defer recoverGoroutine("voiceLive.remove")
	remover, ok := ch.(channel.WorkShower)
	if !ok || msgID == 0 {
		return
	}
	delay, capDelay, maxAttempts := voiceLiveCleanupRetryBase, voiceLiveCleanupRetryCap, voiceLiveCleanupMaxAttempts
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		err := remover.RemoveWork(chatID, msgID)
		if err == nil || errors.Is(err, channel.ErrRefused) {
			return
		}
		if attempt == maxAttempts {
			log.Printf("voice live: remove chat=%d live=%d failed after %d attempts (non-fatal): %v",
				chatID, msgID, attempt, err)
			return
		}
		time.Sleep(delay)
		delay *= 2
		if delay > capDelay {
			delay = capDelay
		}
	}
}

// retryVoiceNoticeEdit retries turning a still-open "Transcribing…" message
// into a failure notice after both the initial edit and the fallback SendReply
// failed. If editing is permanently refused, it removes the stale message.
func retryVoiceNoticeEdit(ch channel.Channel, args c3types.EditArgs) {
	defer recoverGoroutine("voiceLive.retryNoticeEdit")
	if ch == nil || args.MessageID == 0 {
		return
	}
	delay, capDelay, maxAttempts := voiceLiveCleanupRetryBase, voiceLiveCleanupRetryCap, voiceLiveCleanupMaxAttempts
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		time.Sleep(delay)
		_, err := ch.EditMessage(args)
		if err == nil {
			return
		}
		if errors.Is(err, channel.ErrRefused) {
			removeLiveMessage(ch, args.ChatID, args.MessageID)
			return
		}
		if attempt == maxAttempts {
			log.Printf("voice live: late failure notice edit chat=%d live=%d failed after %d attempts (non-fatal): %v",
				args.ChatID, args.MessageID, attempt, err)
			return
		}
		delay *= 2
		if delay > capDelay {
			delay = capDelay
		}
	}
}

// closeStopped turns an open "Transcribing…" message into the stop notice during
// an ordered stop or when the resolved row could not be re-read.
func (l *voiceLive) closeStopped() {
	if l == nil {
		return
	}
	defer recoverGoroutine("voiceLive.closeStopped")
	ctx, cancel := context.WithTimeout(context.Background(), voiceLiveStopTimeout)
	defer cancel()
	id := l.take(ctx)
	if id == 0 {
		return
	}
	l.mu.Lock()
	ch := l.ch
	in := l.in
	l.mu.Unlock()
	if ch == nil {
		return
	}
	if _, err := ch.EditMessage(c3types.EditArgs{
		Channel:   in.Channel,
		ChatID:    in.ChatID,
		MessageID: id,
		Text:      voiceStoppedNotice,
		Markup:    c3types.MarkupNone,
	}); err != nil {
		log.Printf("voice live: stop edit chat=%d msg=%d live=%d failed (non-fatal): %v",
			in.ChatID, in.MessageID, id, err)
	}
}
