package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/ipc"
)

// BrokerHost is the broker's concrete implementation of channel.Host.
// One Host is created per channel registration.
//
// Plan 4A scope: scaffold for Plan 4B (Telegram). Plan 5 adds plugin.Host
// concrete impl with hook chain + plugin tools.
type BrokerHost struct {
	broker  *Broker
	channel string // channel name (e.g. "telegram")
}

// NewBrokerHost binds a Host to a (broker, channel-name) pair.
func NewBrokerHost(b *Broker, chanName string) *BrokerHost {
	return &BrokerHost{broker: b, channel: chanName}
}

// Compile-time checks: BrokerHost implements channel.Host and channel.DurableEmitter.
var _ channel.Host = (*BrokerHost)(nil)
var _ channel.DurableEmitter = (*BrokerHost)(nil)

// Synthesize delegates browser-requested speech to the registered TTS plugin.
func (h *BrokerHost) Synthesize(ctx context.Context, request c3types.SpeechRequest) (c3types.SpeechResult, error) {
	if h == nil || h.broker == nil || h.broker.Plugins == nil {
		return c3types.SpeechResult{}, c3types.ErrNoSynthesizer
	}
	return h.broker.Plugins.Synthesize(ctx, request)
}

// Config marshals mappings.json:channels.<name> via JSON-roundtrip into target.
// Returns error if the channel section is missing.
func (h *BrokerHost) Config(name string, target any) error {
	if h.broker.Mappings() == nil || h.broker.Mappings().Channels == nil {
		return fmt.Errorf("broker host: no channels in mappings.json")
	}
	cc, ok := h.broker.Mappings().Channels[name]
	if !ok {
		return fmt.Errorf("broker host: channel %q not in mappings.json", name)
	}
	data, err := json.Marshal(cc)
	if err != nil {
		return fmt.Errorf("broker host: marshal channel config: %w", err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		return fmt.Errorf("broker host: unmarshal channel config: %w", err)
	}
	return nil
}

// ChannelRegistered lets a transport enforce a live dependency without
// importing the broker package. Web requires Telegram because Telegram is the
// login-link delivery path.
func (h *BrokerHost) ChannelRegistered(name string) bool {
	_, err := h.broker.Channel(name)
	return err == nil
}

// UserAllowed exposes only the yes/no fact web needs at startup; the channel
// never receives or mutates the allowlist itself.
func (h *BrokerHost) UserAllowed(userID int64) bool {
	for _, allowedID := range h.broker.Mappings().AllowlistOrEmpty().Users {
		if allowedID == userID {
			return true
		}
	}
	return false
}

// MaxQueuedMessageID returns the largest pending id for one route. Web seeds
// its lifetime counter above this value so a restart cannot collide with held
// input already on disk.
func (h *BrokerHost) MaxQueuedMessageID(channelName string, chatID int64, topicID *int64) (int64, error) {
	if h.broker.Queue == nil {
		return 0, nil
	}
	rows, err := h.broker.Queue.Peek(queueRouteKey(MakeRouteKey(channelName, chatID, topicID)), -1)
	if err != nil {
		return 0, err
	}
	var maxID int64
	for i := range rows {
		if rows[i].MessageID > maxID {
			maxID = rows[i].MessageID
		}
	}
	return maxID, nil
}

// SendWebLoginLink asks the broker to mint through the registered web channel
// and deliver through Telegram. Identity and destination remain broker-owned.
func (h *BrokerHost) SendWebLoginLink(requestedBy string) (bool, error) {
	delivery, err := h.broker.sendWebLoginLink(nil, requestedBy, false, true)
	return delivery == webLoginSent && err == nil, err
}

// Emit submits an inbound to the per-route worker pool. The worker drains
// the pipeline (STT, OnInbound chain, debounce, forward to claimed stub).
//
// Returns true when the inbound was accepted onto the worker queue. A false
// return means the route worker is saturated (cap 64) or stopped and this message
// has NOT been persisted anywhere.
//
// This used to be a capacity DROP: the caller marked the update done so the
// contiguous-prefix offset advanced past it (I4), trading one lost message for not
// wedging all inbound on a burst. That is silent, unrecoverable loss of a message
// the user sent — the exact thing the durable queue exists to prevent — and it was
// invisible outside broker.log.
//
// Now: SubmitWait absorbs a momentary burst (submitGraceWindow), and if the route
// is still saturated the caller HOLDS the Telegram offset so the message is
// redelivered instead of destroyed. Telegram retains unacknowledged updates, so
// the message survives.
//
// What paces the retry is submitGraceWindow itself, NOT pollIdleBackoff: a held
// dispatch still counts as progress in the poll loop, so the idle backoff never
// fires on this path. Each held update costs the poll goroutine up to 2s inside
// Emit before it refuses, and the whole batch issues one getUpdates — so K held
// updates pace at 2s×K. That is more pacing than the 1s idle backoff it skips,
// not less, which is why the hot-repoll failure mode does not arise here.
// (v0.1.0 release audit, 2026-07-25 — maintainer's call on the I4 trade-off.)
func (h *BrokerHost) Emit(in *c3types.Inbound, sources ...*intake.Source) bool {
	if in == nil {
		return false
	}
	cp := cloneVoiceInbound(*in)
	if cp.Kind == c3types.InboundSystem && cp.Timestamp.IsZero() {
		cp.Timestamp = time.Now().UTC()
	}
	key := MakeRouteKey(in.Channel, in.ChatID, in.TopicID)
	if !in.IsEvent() && !h.broker.isFromGuest(in) {
		h.broker.heardIn(key)
	}
	if !h.broker.Workers.SubmitWait(key, Job{Kind: JobInbound, Inbound: &cp, source: intake.Optional(sources)}) {
		log.Printf("emit SATURATED chan=%s chat=%d topic=%s msg=%d: worker queue full after %s — HOLDING the offset so Telegram redelivers (not dropped)",
			in.Channel, in.ChatID, TopicPtrStr(in.TopicID), in.MessageID, submitGraceWindow)
		return false
	}
	return true
}

// SubmitDurable submits an inbound to the per-route worker pool and returns a
// channel that receives the durable-storage outcome once the worker processes
// it. A non-nil returned error means the job was NOT enqueued (worker queue
// full, stopped, ctx expired before enqueue, or nil inbound).
//
// Once (storedCh, nil) is returned, the job is owned by the worker and will be
// stored even if the caller stops waiting. Callers waiting on storedCh should
// also select on h.Done() in case the broker shuts down while a worker is
// blocked.
func (h *BrokerHost) SubmitDurable(ctx context.Context, in *c3types.Inbound, sources ...*intake.Source) (<-chan error, error) {
	if in == nil {
		return nil, errors.New("submit durable: nil inbound")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("%w: %v", channel.ErrEmitBusy, err)
	}
	cp := cloneVoiceInbound(*in)
	if cp.Kind == c3types.InboundSystem && cp.Timestamp.IsZero() {
		cp.Timestamp = time.Now().UTC()
	}
	key := MakeRouteKey(in.Channel, in.ChatID, in.TopicID)
	if !in.IsEvent() && !h.broker.isFromGuest(in) {
		h.broker.heardIn(key)
	}
	storedCh := make(chan error, 1)
	job := Job{Kind: JobInbound, Inbound: &cp, source: intake.Optional(sources), StoredCh: storedCh}
	if !h.broker.Workers.SubmitWaitContext(ctx, key, job) {
		log.Printf("emit durable SATURATED chan=%s chat=%d topic=%s msg=%d: worker queue full or stopped",
			in.Channel, in.ChatID, TopicPtrStr(in.TopicID), in.MessageID)
		return nil, channel.ErrEmitBusy
	}
	return storedCh, nil
}

// EmitDurable submits an inbound via SubmitDurable and waits until durable
// storage finishes, ctx expires, or the broker shuts down.
func (h *BrokerHost) EmitDurable(ctx context.Context, in *c3types.Inbound, sources ...*intake.Source) error {
	if ctx == nil {
		ctx = context.Background()
	}
	storedCh, err := h.SubmitDurable(ctx, in, sources...)
	if err != nil {
		return err
	}
	select {
	case err := <-storedCh:
		return err
	case <-ctx.Done():
		return fmt.Errorf("%w: %v", channel.ErrEmitBusy, ctx.Err())
	case <-h.broker.ctx.Done():
		return fmt.Errorf("%w: %v", channel.ErrEmitBusy, h.broker.ctx.Err())
	}
}

// Logf writes to the broker's structured log (currently stdlib log).
func (h *BrokerHost) Logf(format string, args ...any) {
	log.Printf(format, args...)
}

// SetPersistedCallback delegates to the broker so a channel that holds a
// persisted-offset tracker (telegram) can be notified after each inbound is
// durably stored. The telegram channel discovers this via an interface
// type-assertion on its host at Start; it is not part of the channel.Host
// interface (only the telegram channel needs it).
func (h *BrokerHost) SetPersistedCallback(fn func(in *c3types.Inbound)) {
	h.broker.SetPersistedCallback(h.channel, fn)
}

// SetPersistFailedCallback delegates to the broker so the telegram channel can be
// notified when an inbound's durable Append FAILED (item 1: evict the poll-side
// dedup entry so the held offset's redelivery genuinely retries). Discovered via
// an interface type-assertion at Start, like SetPersistedCallback.
func (h *BrokerHost) SetPersistFailedCallback(fn func(in *c3types.Inbound)) {
	h.broker.SetPersistFailedCallback(h.channel, fn)
}

// SetPersistFrozenCallback registers completion for queue-disabled intake.
func (h *BrokerHost) SetPersistFrozenCallback(fn func(in *c3types.Inbound)) {
	h.broker.SetPersistFrozenCallback(h.channel, fn)
}

// Done returns the broker's shutdown channel.
func (h *BrokerHost) Done() <-chan struct{} {
	return h.broker.ctx.Done()
}

// GateInbound runs the inbound through the broker's allowlist + pairing
// gate. The channel layer calls this before Emit; only GateInboundAllow
// proceeds downstream. See internal/broker/pairing.go.
func (h *BrokerHost) GateInbound(in *c3types.Inbound) channel.GateInboundDecision {
	switch h.broker.Gate(in) {
	case GateAllow:
		return channel.GateInboundAllow
	case GatePairConsumed:
		return channel.GateInboundPairConsumed
	default:
		return channel.GateInboundDrop
	}
}

func (h *BrokerHost) NotifyHealth(ev c3types.HealthEvent) {
	// --- Ambient tier: always on, synchronous, never gated. ---
	// Health edges surface ONLY on the ambient status line — no desktop popup,
	// no CLI in-session broadcast (removed 2026-07-07 per maintainer).
	// (c) status cache for `c3-broker status`.
	h.broker.setLastHealth(ev)

	// (d) broker log — one loud edge line. Health only reports: it gates no
	// work. An UP edge pulls parked voice retries for this channel to now.
	if ev.State == c3types.HealthStateDown {
		log.Printf("HEALTH chan=%s state=DOWN since=%s consec=%d reason=%q — surfaced on the status line",
			ev.Channel, ev.Since.Format("15:04:05"), ev.Consec, ev.Reason)
	} else {
		log.Printf("HEALTH chan=%s state=UP (recovered, was down %s)",
			ev.Channel, ev.DownFor.Round(time.Second))
		h.broker.Voice.RetryNow(ev.Channel)
	}

	// (e) status file the Claude Code status line reads.
	h.broker.WriteHealthFile()
}

// broadcastSystemEvent writes a broker-originated system InboundEvent to EVERY
// live CLI session. Whichever CLI the user is looking at sees the advisory.
//
// SECURITY BOUNDARY (explicit): this BYPASSES the inbound allowlist gate
// (host.GateInbound / broker.Gate) and the per-route worker pool / debounce.
// That bypass is sound ONLY because the event is BROKER-ORIGINATED and TRUSTED
// — it carries no user content and is not user input, so the default-deny
// allowlist (which exists to keep STRANGERS' messages out) does not apply. This
// path must NEVER be used to deliver anything user-sourced; user inbound ALWAYS
// goes through host.Emit → GateInbound. The producers of these events are
// broker-internal advisories (currently the update-restart notice,
// notifyUpdateRestart in update.go); health edges no longer broadcast — they
// surface only on the ambient status line.
//
// Delivery is a direct write to each alive stub's conn (mirrors the worker's
// forwardOrFallback write), best-effort per conn: a failed write to one session
// is logged and skipped, never fatal.
func (b *Broker) broadcastSystemEvent(sysev *c3types.SystemEvent) {
	if sysev == nil {
		return
	}
	delivered := 0
	for _, s := range b.Stubs.Snapshot() {
		// Skip the transient CLI clients (status/topics/etc.) — they're not
		// long-lived agent sessions and close immediately.
		if s.CLI == "c3-broker-cli" {
			continue
		}
		if b.sendSystemEventTo(s, sysev) {
			delivered++
		}
	}
	log.Printf("health-broadcast: system advisory %q delivered to %d live CLI session(s)",
		sysev.Title, delivered)
}

// sendSystemEventTo directly writes one trusted broker-originated advisory to
// a live stub. It never routes through a channel or the durable queue and never
// carries user content. Callers on ownership paths must invoke it asynchronously
// so a slow or dead peer cannot block a claim.
func (b *Broker) sendSystemEventTo(stub *Stub, sysev *c3types.SystemEvent) bool {
	if stub == nil || sysev == nil || b.prompts.draining.Load() {
		return false
	}
	conn, ok := stub.ConnValue().(*ipc.Conn)
	if !ok || conn == nil {
		return false
	}
	in := c3types.Inbound{
		Channel:   sysev.Source,
		Kind:      c3types.InboundSystem,
		Timestamp: time.Now().UTC(),
		Event:     &c3types.InboundEvent{System: sysev},
	}
	if err := conn.WriteJSON(ipc.InboundMsg{Op: ipc.OpInbound, Inbound: in}); err != nil {
		log.Printf("system-event: write to cli=%s pid=%d conn=%d failed: %v", stub.CLI, stub.PID, stub.ConnID, err)
		return false
	}
	return true
}

// channelRegistration entries inside the broker.
type channelRegistration struct {
	Channel channel.Channel
	Host    *BrokerHost
}
