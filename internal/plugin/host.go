// Package plugin defines the broker-side plugin extension API.
// Spec §4.5.1.
package plugin

import (
	"context"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// Host is the broker-supplied interface that plugins receive at Register
// time. Plugins subscribe to hooks via the On* / RegisterSynthesizer methods,
// read config from mappings.json via Config, and use CacheDir for disposable
// storage. The Done channel closes when the broker is shutting down so plugin
// goroutines can exit cleanly.
type Host interface {
	OnInbound(fn func(ctx context.Context, msg *c3types.Inbound) (*c3types.Inbound, bool /*drop*/))
	OnVoiceReceived(fn func(ctx context.Context, payload c3types.VoicePayload) (string, error))
	// OnVoiceReady registers a readiness check for the voice callbacks. While
	// any check reports false the broker fetches no audio and retries later.
	OnVoiceReady(fn func() bool)

	RegisterSynthesizer(fn func(ctx context.Context, req c3types.SpeechRequest) (c3types.SpeechResult, error))

	Config(name string, target any) error // mappings.json:plugins.<name>
	CacheDir(name string) string

	Channel(name string) (channel.Channel, error)

	Logf(format string, args ...any)
	Done() <-chan struct{}
}
