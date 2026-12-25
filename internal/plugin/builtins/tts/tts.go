// Package tts is C3's text-to-speech plugin. It subprocesses the bundled
// Python provider chain and exposes it through plugin.Host's synthesizer hook.
package tts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/plugin"
	"github.com/Andrometiq/c3/internal/plugin/builtins/pyhandler"
	"github.com/Andrometiq/c3/internal/updater"
)

// Name is the plugin identifier and mappings.json:plugins key.
const Name = "tts"

const (
	defaultTimeoutSeconds = 120
	maxTimeoutSeconds     = 600
	maxAudioBytes         = 25 << 20
	deadlineEnvVar        = "C3_TTS_DEADLINE_SECONDS"
	chainEnvVar           = "C3_TTS_CHAIN"
)

// Config is mappings.json:plugins.tts.
type Config struct {
	Enabled     bool   `json:"enabled"`
	HandlerPath string `json:"handler_path"`
	Timeout     int    `json:"timeout_seconds"`
	Python      string `json:"python"`
	Chain       string `json:"chain"`
	Language    string `json:"language"`
}

var ttsExecutablePath = os.Executable

// Health is the effective state of the TTS plugin derived from config.
type Health struct {
	Enabled     bool
	HandlerPath string
	Detail      string
}

// Inspect reports Health for a raw plugins.tts config bag from mappings.json,
// applying the same defaults as LoadConfig without repeating broker-process
// handler discovery.
func Inspect(raw map[string]any) Health {
	cfg := Config{Enabled: true, Timeout: defaultTimeoutSeconds}
	if len(raw) > 0 {
		if data, err := json.Marshal(raw); err == nil {
			_ = json.Unmarshal(data, &cfg)
		}
	}
	h := Health{Enabled: cfg.Enabled, HandlerPath: cfg.HandlerPath}
	switch {
	case !cfg.Enabled:
		h.Detail = "off — plugins.tts.enabled=false; spoken replies are disabled"
	case cfg.HandlerPath == "":
		h.Detail = "handler path not configured — the broker resolves Claude's plugin root, C3_SRC_DIR, " +
			"the release bundle beside its executable, user-data fallback, and documented source checkouts in order. " +
			"broker.log records the resolved path at startup; set plugins.tts.handler_path to remove the ambiguity"
	}
	return h
}

// LoadConfig reads the plugin stanza and applies all runtime defaults and caps.
func LoadConfig(host plugin.Host) (Config, error) {
	cfg := Config{Enabled: true, Timeout: defaultTimeoutSeconds}
	if err := host.Config(Name, &cfg); err != nil {
		return Config{}, fmt.Errorf("tts: read config: %w", err)
	}
	return normalizeConfig(cfg), nil
}

func clampTimeout(timeout int) int {
	if timeout <= 0 {
		return defaultTimeoutSeconds
	}
	if timeout > maxTimeoutSeconds {
		return maxTimeoutSeconds
	}
	return timeout
}

func normalizeConfig(cfg Config) Config {
	if cfg.HandlerPath == "" {
		cfg.HandlerPath = defaultHandlerPath()
	}
	cfg.Timeout = clampTimeout(cfg.Timeout)
	return cfg
}

// Register installs exactly one synthesizer unless the plugin is disabled.
func Register(host plugin.Host) error {
	cfg := Config{Enabled: true, Timeout: defaultTimeoutSeconds}
	if err := host.Config(Name, &cfg); err != nil {
		return fmt.Errorf("tts: read config: %w", err)
	}
	if !cfg.Enabled {
		host.Logf("tts: plugin disabled via mappings.json:plugins.tts.enabled=false")
		return nil
	}
	cfg.Timeout = clampTimeout(cfg.Timeout)
	configuredPath := cfg.HandlerPath
	handlerPath := pyhandler.Resolver(configuredPath, handlerSpec())
	if initial := handlerPath(); initial == "" {
		_, err := os.Stat(configuredPath)
		if err == nil {
			err = fmt.Errorf("is a directory")
		}
		host.Logf("tts: handler %s missing at startup (%v); synthesis will fail until it is restored", configuredPath, err)
	} else {
		host.Logf("tts: registered with handler=%s timeout=%ds", initial, cfg.Timeout)
	}
	host.Logf("tts: python=%s", pythonExe(cfg))
	host.RegisterSynthesizer(func(ctx context.Context, req c3types.SpeechRequest) (c3types.SpeechResult, error) {
		c := cfg
		c.HandlerPath = handlerPath()
		if c.HandlerPath == "" {
			c.HandlerPath = configuredPath
		}
		return synthesize(ctx, c, req, host.Logf)
	})
	return nil
}

// Synthesize runs the configured handler. Stdout is capped at 25 MiB and is
// reserved for raw MP3 bytes; handler stderr is emitted as one broker-log line
// per record.
func Synthesize(ctx context.Context, cfg Config, req c3types.SpeechRequest) (c3types.SpeechResult, error) {
	return synthesize(ctx, normalizeConfig(cfg), req, func(format string, args ...any) {
		log.Printf("[plugin] "+format, args...)
	})
}

func synthesize(ctx context.Context, cfg Config, req c3types.SpeechRequest, logf func(string, ...any)) (c3types.SpeechResult, error) {
	if !cfg.Enabled {
		return c3types.SpeechResult{}, c3types.ErrNoSynthesizer
	}
	if cfg.HandlerPath == "" {
		return c3types.SpeechResult{}, fmt.Errorf("tts: no handler found")
	}
	if info, err := os.Stat(cfg.HandlerPath); err != nil || info.IsDir() {
		if err == nil {
			err = fmt.Errorf("is a directory")
		}
		return c3types.SpeechResult{}, fmt.Errorf("tts: handler %s: %w", cfg.HandlerPath, err)
	}

	timeout := timeoutForText(cfg.Timeout, req.Text)
	var args []string
	if language := strings.TrimSpace(req.Language); language != "" {
		args = append(args, "--language", language)
	} else if language := strings.TrimSpace(cfg.Language); language != "" {
		args = append(args, "--language", language)
	}

	stdout := &limitedBuffer{limit: maxAudioBytes}
	stderr := &lineRecorder{logf: func(line string) { logf("tts: %s", line) }}
	started := time.Now()
	err, ctxErr := pyhandler.Run(ctx, pyhandler.Options{
		Python:  cfg.Python,
		Handler: cfg.HandlerPath,
		Args:    args,
		Env:     handlerEnv(cfg, int(timeout.Seconds())),
		Stdin:   strings.NewReader(req.Text),
		Stdout:  stdout,
		Stderr:  stderr,
		Timeout: timeout,
	})
	stderr.flush()
	elapsed := time.Since(started).Round(time.Millisecond)

	if errors.Is(err, errAudioLimit) || stdout.exceeded || stdout.Len() >= maxAudioBytes {
		return c3types.SpeechResult{}, fmt.Errorf("tts: handler stdout exceeds %d bytes", maxAudioBytes)
	}
	if ctxErr != nil {
		return c3types.SpeechResult{}, fmt.Errorf("tts: handler timed out after %s: %w", elapsed, ctxErr)
	}
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) && exitErr.ExitCode() == 3 {
			return c3types.SpeechResult{}, fmt.Errorf("tts: %w", c3types.ErrNothingToSay)
		}
		return c3types.SpeechResult{}, handlerError(err, stderr.lastLine())
	}
	if stdout.Len() == 0 {
		return c3types.SpeechResult{}, handlerError(errors.New("empty stdout"), stderr.lastLine())
	}
	return c3types.SpeechResult{
		Audio:    append([]byte(nil), stdout.Bytes()...),
		MIME:     "audio/mpeg",
		Provider: providerFromLine(stderr.lastLine()),
	}, nil
}

// Check runs the handler's non-synthesizing diagnostics mode.
func Check(ctx context.Context, cfg Config) ([]byte, error) {
	cfg = normalizeConfig(cfg)
	if cfg.HandlerPath == "" {
		return nil, fmt.Errorf("tts: no handler found")
	}
	stdout := &limitedBuffer{limit: 1 << 20}
	var stderr bytes.Buffer
	err, ctxErr := pyhandler.Run(ctx, pyhandler.Options{
		Python:  cfg.Python,
		Handler: cfg.HandlerPath,
		Args:    []string{"--check"},
		Env:     handlerEnv(cfg, cfg.Timeout),
		Stdout:  stdout,
		Stderr:  &stderr,
		Timeout: time.Duration(cfg.Timeout) * time.Second,
	})
	if err != nil {
		if ctxErr != nil {
			return nil, fmt.Errorf("tts check: %w", ctxErr)
		}
		return nil, handlerError(err, lastLine(stderr.String()))
	}
	return append([]byte(nil), stdout.Bytes()...), nil
}

func timeoutForText(base int, text string) time.Duration {
	if base <= 0 {
		base = defaultTimeoutSeconds
	}
	seconds := base + utf8.RuneCountInString(text)/100
	if seconds > maxTimeoutSeconds {
		seconds = maxTimeoutSeconds
	}
	return time.Duration(seconds) * time.Second
}

func pythonExe(cfg Config) string { return pyhandler.Python(cfg.Python) }

func handlerEnv(cfg Config, deadlineSeconds int) []string {
	env := withoutEnv(os.Environ(), deadlineEnvVar)
	env = append(env, deadlineEnvVar+"="+strconv.Itoa(deadlineSeconds))
	if chain := strings.TrimSpace(cfg.Chain); chain != "" {
		env = withoutEnv(env, chainEnvVar)
		env = append(env, chainEnvVar+"="+chain)
	}
	return env
}

func withoutEnv(env []string, name string) []string {
	prefix := name + "="
	kept := env[:0]
	for _, value := range env {
		if !strings.HasPrefix(value, prefix) {
			kept = append(kept, value)
		}
	}
	return kept
}

func handlerError(err error, stderr string) error {
	if stderr != "" {
		return fmt.Errorf("tts: handler: %w: %s", err, stderr)
	}
	return fmt.Errorf("tts: handler: %w", err)
}

func providerFromLine(line string) string {
	for _, field := range strings.Fields(line) {
		if value, ok := strings.CutPrefix(field, "provider="); ok {
			return value
		}
	}
	return ""
}

func lastLine(value string) string {
	lines := strings.Split(strings.TrimSpace(value), "\n")
	if len(lines) == 0 {
		return ""
	}
	return strings.TrimSuffix(lines[len(lines)-1], "\r")
}

var errAudioLimit = errors.New("TTS audio limit exceeded")

type limitedBuffer struct {
	bytes.Buffer
	limit    int
	exceeded bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	remaining := b.limit - b.Len()
	if remaining <= 0 {
		b.exceeded = true
		return 0, errAudioLimit
	}
	if len(p) > remaining {
		b.exceeded = true
		n, _ := b.Buffer.Write(p[:remaining])
		return n, errAudioLimit
	}
	return b.Buffer.Write(p)
}

type lineRecorder struct {
	logf      func(string)
	partial   []byte
	last      string
	truncated bool
}

const maxStderrLineBytes = 64 << 10

func (w *lineRecorder) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		newline := bytes.IndexByte(p, '\n')
		if newline < 0 {
			w.append(p)
			break
		}
		w.append(p[:newline])
		w.emit()
		p = p[newline+1:]
	}
	return written, nil
}

func (w *lineRecorder) append(p []byte) {
	remaining := maxStderrLineBytes - len(w.partial)
	if remaining > 0 {
		if len(p) < remaining {
			remaining = len(p)
		}
		w.partial = append(w.partial, p[:remaining]...)
	}
	if remaining < len(p) {
		w.truncated = true
	}
}

func (w *lineRecorder) emit() {
	line := strings.TrimSuffix(string(w.partial), "\r")
	if w.truncated {
		line += "…[truncated]"
	}
	w.partial = w.partial[:0]
	w.truncated = false
	if line == "" {
		return
	}
	w.last = line
	w.logf(line)
}

func (w *lineRecorder) flush() {
	if len(w.partial) > 0 || w.truncated {
		w.emit()
	}
}

func (w *lineRecorder) lastLine() string { return w.last }

func handlerSpec() pyhandler.Spec {
	return pyhandler.Spec{
		Name:           Name,
		Script:         "tts-handler.py",
		ValidateBundle: updater.ValidateTTSBundle,
		Executable:     func() (string, error) { return ttsExecutablePath() },
	}
}

func defaultHandlerPath() string { return pyhandler.Find(handlerSpec()) }
