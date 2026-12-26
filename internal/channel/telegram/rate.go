package telegram

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"
	"golang.org/x/time/rate"
)

// maxPauseWait is the longest a call waits for a pause to end. A tool call and
// an ask give up after 30 s, and would be sent twice if it still went out then;
// a topic's worker must be back in time to read a delivery's receipt (15 s).
const maxPauseWait = 10 * time.Second

// pausedError refuses a call during a longer pause. Whoever classifies it sees
// Telegram's own 429: nothing was sent, and the network is fine.
type pausedError struct{ left time.Duration }

func (e pausedError) seconds() int64 { return int64((e.left + time.Second - 1) / time.Second) }

func (e pausedError) Error() string {
	return fmt.Sprintf("too many messages, not sent: Telegram asked to wait %d s", e.seconds())
}

func (e pausedError) Unwrap() error {
	return &gotgbot.TelegramError{Code: 429, Description: e.Error(), ResponseParams: &gotgbot.ResponseParameters{RetryAfter: e.seconds()}}
}

// rateLimiter pre-throttles outbound Telegram calls to stay inside Telegram's
// published rate windows:
//
//   - global: 30 req/sec across the bot
//   - per group chat: 20 messages/minute
//   - per private chat: 1 message/second (burst 5)
//
// Waiting blocks the worker until a slot opens — same shape as the predecessor
// bot's `@grammyjs/transformer-throttler`. Each call waits on global AND per-chat
// in sequence; the per-chat limiter is created lazily by chat-id sign:
// negative→group, positive→private.
//
// A group's burst can pass 20 in its first minute. That is on purpose: all topics
// of a group and their typing signals share these slots, and a strict window
// would hold a reply for up to a minute. When Telegram does refuse (429), pause
// keeps the chat quiet for as long as it asked: a call waits for the end of a
// short pause and fails at once during a longer one.
type rateLimiter struct {
	global *rate.Limiter

	mu      sync.Mutex
	perChat map[int64]*rate.Limiter
	paused  map[int64]time.Time // chat -> end of the pause Telegram asked for

	lists     map[int64]*rate.Limiter // group -> what its lists of an agent's work can take of its slots
	listing   map[int64]int           // chat -> such calls under way
	noListsTo time.Time
}

const listPause = 10 * time.Minute // for all lists, after a 429

func newRateLimiter() *rateLimiter {
	return &rateLimiter{
		global:  rate.NewLimiter(rate.Every(time.Second/30), 30),
		perChat: map[int64]*rate.Limiter{},
		paused:  map[int64]time.Time{},
		lists:   map[int64]*rate.Limiter{},
		listing: map[int64]int{},
	}
}

// pause holds every call to chatID for d.
func (l *rateLimiter) pause(chatID int64, d time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if until := time.Now().Add(d); until.After(l.paused[chatID]) {
		l.paused[chatID] = until
	}
}

func (l *rateLimiter) pauseLeft(chatID int64) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	return time.Until(l.paused[chatID])
}

// isShort reports whether chatID has fewer than half of its slots left.
func (l *rateLimiter) isShort(chatID int64) bool {
	limiter := l.perChatLimiter(chatID)
	return limiter.Tokens() < float64(limiter.Burst())/2
}

func (l *rateLimiter) pauseLists() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.noListsTo = time.Now().Add(listPause)
}

// takeList lets a list of an agent's work make a call, which is over with done, or gives nil. Half of a chat's slots stay free
// for messages. All lists of a group have at most 15 of its 20 calls in any minute. Only an end may use the last of those and
// some of the free half, and in a group the time after a 429: there the message would go on saying that something runs, and in a
// private chat the list would be lost.
func (l *rateLimiter) takeList(chatID int64, isEnd bool) (done func()) {
	chat, now := l.perChatLimiter(chatID), time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	keep, last := float64(chat.Burst())/2, 1.0
	if isEnd {
		keep, last = 1, 0
	}
	if l.paused[chatID].After(now) || l.noListsTo.After(now) && (!isEnd || chatID > 0) || chat.TokensAt(now)-float64(l.listing[chatID])-1 < keep {
		return nil
	}
	if chatID < 0 {
		if l.lists[chatID] == nil {
			l.lists[chatID] = rate.NewLimiter(rate.Every(time.Minute/10), 5)
		}
		if lists := l.lists[chatID]; lists.TokensAt(now)-1 < last || !lists.AllowN(now, 1) {
			return nil
		}
	}
	l.listing[chatID]++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.listing[chatID]--
	}
}

// Wait blocks until a token is available globally and for the chat, and no pause
// holds it. It returns a pausedError when the pause lasts too long, and the
// context's error if it's canceled while waiting; the caller must then abort the
// outbound call.
func (l *rateLimiter) Wait(ctx context.Context, chatID int64) error {
	giveUp := time.Now().Add(maxPauseWait)
	if err := l.waitPause(ctx, chatID, giveUp); err != nil {
		return err
	}
	if err := l.global.Wait(ctx); err != nil {
		return err
	}
	if err := l.perChatLimiter(chatID).Wait(ctx); err != nil {
		return err
	}
	// Again, for a pause that began meanwhile.
	return l.waitPause(ctx, chatID, giveUp)
}

func (l *rateLimiter) waitPause(ctx context.Context, chatID int64, giveUp time.Time) error {
	for left := l.pauseLeft(chatID); left > 0; left = l.pauseLeft(chatID) {
		if time.Now().Add(left).After(giveUp) {
			return pausedError{left}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(left):
		}
	}
	return nil
}

func (l *rateLimiter) perChatLimiter(chatID int64) *rate.Limiter {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lim, ok := l.perChat[chatID]; ok {
		return lim
	}
	var lim *rate.Limiter
	if chatID < 0 {
		// Group/supergroup/channel — Telegram's documented 20/min ceiling.
		lim = rate.NewLimiter(rate.Every(time.Minute/20), 20)
	} else {
		// Private chat — 1/sec sustained, modest burst headroom for paste.
		lim = rate.NewLimiter(rate.Every(time.Second), 5)
	}
	l.perChat[chatID] = lim
	return lim
}
