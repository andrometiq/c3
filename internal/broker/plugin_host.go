package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// PluginHost is the broker's concrete plugin.Host implementation. It's the
// place where plugin subscriptions accumulate and hooks fire.
//
// One PluginHost lives on the Broker. Plugins call Host methods to register
// their interest; the broker calls FireOn* methods at the right points in
// the message pipeline.
type PluginHost struct {
	broker *Broker

	mu          sync.RWMutex
	onInbound   []func(context.Context, *c3types.Inbound) (*c3types.Inbound, bool)
	onVoice     []func(context.Context, c3types.VoicePayload) (string, error)
	voiceReady  []func() bool
	synthesizer func(context.Context, c3types.SpeechRequest) (c3types.SpeechResult, error)
}

func newPluginHost(b *Broker) *PluginHost {
	return &PluginHost{
		broker: b,
	}
}

// ─── plugin.Host implementation ──────────────────────────────────────────────

func (h *PluginHost) OnInbound(fn func(context.Context, *c3types.Inbound) (*c3types.Inbound, bool)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.onInbound = append(h.onInbound, fn)
}

func (h *PluginHost) OnVoiceReceived(fn func(context.Context, c3types.VoicePayload) (string, error)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.onVoice = append(h.onVoice, fn)
}

func (h *PluginHost) OnVoiceReady(fn func() bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.voiceReady = append(h.voiceReady, fn)
}

func (h *PluginHost) RegisterSynthesizer(fn func(context.Context, c3types.SpeechRequest) (c3types.SpeechResult, error)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.synthesizer = fn
}

func (h *PluginHost) Config(name string, target any) error {
	if h.broker == nil || h.broker.Mappings() == nil {
		return fmt.Errorf("plugin host: no mappings")
	}
	cfg, ok := h.broker.Mappings().Plugins[name]
	if !ok {
		// Empty config is valid — plugin uses its defaults.
		return nil
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		return fmt.Errorf("plugin host: marshal config: %w", err)
	}
	if err := json.Unmarshal(data, target); err != nil {
		return fmt.Errorf("plugin host: unmarshal config into target: %w", err)
	}
	return nil
}

func (h *PluginHost) CacheDir(name string) string {
	return filepath.Join(cacheRoot(), name)
}

func (h *PluginHost) Channel(name string) (channel.Channel, error) {
	return h.broker.Channel(name)
}

func (h *PluginHost) Logf(format string, args ...any) {
	log.Printf("[plugin] "+format, args...)
}

func (h *PluginHost) Done() <-chan struct{} {
	return h.broker.ctx.Done()
}

// ─── Hook firing (called by the broker / worker pipeline) ────────────────────

// FireOnVoiceReceived runs registered OnVoiceReceived callbacks in registration
// order. Returns the first non-empty transcript, or "" if no plugin had one.
// The bounded voice scheduler calls this off the route worker. Resolved voice
// rows take the scheduler's durable delivery path; they do not re-enter the
// ordinary OnInbound transform chain.
func (h *PluginHost) FireOnVoiceReceived(ctx context.Context, p c3types.VoicePayload) string {
	h.mu.RLock()
	cbs := append([]func(context.Context, c3types.VoicePayload) (string, error){}, h.onVoice...)
	h.mu.RUnlock()
	for _, fn := range cbs {
		if t, err := fn(ctx, p); err == nil && t != "" {
			return t
		}
	}
	return ""
}

// VoiceReady reports whether any voice callback is registered (enabled) and
// whether every registered readiness check passes (ready).
func (h *PluginHost) VoiceReady() (enabled, ready bool) {
	if h == nil {
		return false, false
	}
	h.mu.RLock()
	enabled = len(h.onVoice) > 0
	checks := append([]func() bool{}, h.voiceReady...)
	h.mu.RUnlock()
	for _, check := range checks {
		if !check() {
			return enabled, false
		}
	}
	return enabled, true
}

// Synthesize calls the registered TTS plugin without holding the host mutex
// across provider work.
func (h *PluginHost) Synthesize(ctx context.Context, req c3types.SpeechRequest) (c3types.SpeechResult, error) {
	h.mu.RLock()
	fn := h.synthesizer
	h.mu.RUnlock()
	if fn == nil {
		return c3types.SpeechResult{}, c3types.ErrNoSynthesizer
	}
	return fn(ctx, req)
}

// FireOnInbound runs registered OnInbound callbacks in registration order
// (chained). First plugin to set drop=true short-circuits with nil.
func (h *PluginHost) FireOnInbound(ctx context.Context, in *c3types.Inbound) *c3types.Inbound {
	h.mu.RLock()
	cbs := append([]func(context.Context, *c3types.Inbound) (*c3types.Inbound, bool){}, h.onInbound...)
	h.mu.RUnlock()
	for _, fn := range cbs {
		next, drop := fn(ctx, in)
		if drop {
			return nil
		}
		if next != nil {
			in = next
		}
	}
	return in
}

// ─── XDG cache dir ──────────────────────────────────────────────────────────

func cacheRoot() string {
	if x := os.Getenv("XDG_CACHE_HOME"); x != "" {
		return filepath.Join(x, "c3")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".cache", "c3")
}
