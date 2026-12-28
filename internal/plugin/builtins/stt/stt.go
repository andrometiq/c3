// Package stt is the v1 STT plugin for C3. It's a thin Go shim that
// subprocesses an external Python handler when a voice attachment arrives.
//
// Spec §6.2 (revised): the existing Python POC's stt-handler.py is mature
// (multi-provider chain with vocabulary support) and lives at the path the
// Python broker installs symlink to. The Go shim defaults to that same path
// and lets the user override via mappings.json:plugins.stt.handler_path.
//
// The handler's contract:
//
//	argv:  python3 stt-handler.py <chat_id> <reply_msg_id> <file_id> [<message_thread_id>]
//	env:   C3_STT_LOCAL_FILE=<path>, STT_AUDIO_RETENTION=<n>, C3_STT_DEADLINE_SECONDS=<n>
//
// The broker fetches remote audio itself (FetchVoice) or the shim copies
// channel-retained local audio (LocalAudioProvider) into an attempt-owned temp
// file before invoking the handler. The argv layout is kept so older and newer
// brokers and handlers interoperate.
//
// On success: prints transcript to stdout. On failure: empty stdout and
// non-zero exit. The Go shim returns the trimmed stdout as the transcript.
package stt

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/plugin"
	"github.com/Andrometiq/c3/internal/plugin/builtins/pyhandler"
	"github.com/Andrometiq/c3/internal/updater"
)

// Name is the plugin identifier and the mappings.json:plugins key.
const Name = "stt"

// Config is the plugin's slice of mappings.json:plugins.stt.
type Config struct {
	Enabled     bool   `json:"enabled"`
	HandlerPath string `json:"handler_path"`    // path to Python script
	Timeout     int    `json:"timeout_seconds"` // subprocess budget (default 300s — long voice notes
	//                                              need download + Gemini + Sarvam fallback time)
	// Python is the interpreter the handler runs under. Empty ⇒ bare "python3"
	// (PATH). STT needs only the standard library now (the Sarvam batch path was
	// ported to native urllib), so no venv is required — system python3 works.
	Python string `json:"python"`
	// AudioRetention is how many of the most-recent downloaded .oga voice files the
	// handler keeps in its inbox (a rolling window); older ones are pruned after
	// each transcription. Retains recent audio for retranscribe/testing while
	// bounding disk. 0/unset ⇒ defaultAudioRetention (500); negative ⇒ keep all.
	AudioRetention int `json:"audio_retention"`
}

// defaultTimeoutSeconds is the broker's hard deadline for the STT subprocess.
// 60s was too short — 2026-05-09: a 6m25s voice note (7.9 MB) ate
// 45s on download alone, leaving only 15s for the gemini/sarvam chain →
// SIGKILL'd before either provider returned. 300s gives room for slow
// downloads + a long-audio transcription cycle without surprising the user.
const defaultTimeoutSeconds = 300

// STT budget scaling (P1-3, 2026-08-08 cascade). A fixed 300s budget with the
// download charged against it starved long voice notes: an 18 MB / 15-min note
// spent ~100s downloading over a recovering network, leaving too little for two
// provider attempts, and the retry was SIGKILLed mid-flight. The subprocess budget
// now scales with the stated audio size.
//
// Deadline hierarchy that MUST hold (or the tree is killed mid-provider):
//
//	Python subprocess.run budget  <  Go SIGKILL (sttTimeoutForSize)  <  broker
//	outer ctx (worker.sttFlushTimeout / queue_dispatch.retranscribeTimeout).
//
// The Go SIGKILL is this function's value (the plugin's own ctx deadline); the
// broker's outer timeouts sit ABOVE sttMaxTimeoutSeconds so the plugin deadline
// always fires first. The Python handler reads the same value via
// C3_STT_DEADLINE_SECONDS and budgets its provider subprocess UNDER it (minus the
// download already spent, minus a margin) — see stt-handler.py.
const (
	// sttMaxTimeoutSeconds caps the scaled budget (a ~15-min note needs download +
	// two full engine attempts, ~600s; the cap bounds a pathological file).
	sttMaxTimeoutSeconds = 720
	// sttPerMiBSeconds is added to the base budget per MiB of stated audio size.
	sttPerMiBSeconds = 18
)

// sttTimeoutForSize scales the STT subprocess budget: base + sttPerMiBSeconds per
// MiB of stated size, capped at sttMaxTimeoutSeconds. A 0/unknown size yields the
// base. The cap is ABSOLUTE — even a configured base above it is clamped — because
// the broker's outer ctx (worker.sttFlushTimeout / queue_dispatch.retranscribeTimeout
// = 750s) must always sit ABOVE this value; a budget above the cap would let the
// outer context SIGKILL the tree mid-provider, the exact failure this scaling exists
// to prevent (Codex review 1, F7). A misconfigured base above the cap is warned at
// Register.
func sttTimeoutForSize(base int, sizeBytes int64) time.Duration {
	secs := base
	if secs <= 0 {
		secs = defaultTimeoutSeconds
	}
	if sizeBytes > 0 {
		secs += int(sizeBytes>>20) * sttPerMiBSeconds
	}
	if secs > sttMaxTimeoutSeconds {
		secs = sttMaxTimeoutSeconds
	}
	return time.Duration(secs) * time.Second
}

// sttDeadlineEnvVar carries the Go SIGKILL budget (seconds) to the Python handler
// so it budgets its provider subprocess UNDER the real deadline, not a hardcoded one.
const sttDeadlineEnvVar = "C3_STT_DEADLINE_SECONDS"

// defaultAudioRetention is how many recent .oga voice files the handler keeps in
// its inbox when plugins.stt.audio_retention is unset (0). Recent audio stays
// available for retranscribe/testing; older files are pruned after each
// transcription. A negative config value keeps everything.
const defaultAudioRetention = 500

// Health is the EFFECTIVE state of the plugin, as opposed to the switch in
// config. Enabled only says the operator did not turn it off; a plugin can be
// enabled and still be unable to transcribe a single voice note, which is the
// state `c3-broker status` used to report as a plain "enabled=true".
type Health struct {
	// Enabled is the effective value of plugins.stt.enabled, WITH the default
	// applied. An absent key means true — matching Register.
	Enabled bool
	// HandlerPath is the configured plugins.stt.handler_path. Empty means the
	// broker runs the automatic plugin/source/release-bundle resolution chain,
	// whose process environment a separate status process cannot fully see.
	HandlerPath string
	// Detail is a one-line plain-language reading of the two fields above, or
	// "" when there is nothing a reader needs to know.
	Detail string
}

// Inspect reports Health for a raw plugins.stt config bag as read from
// mappings.json. It decodes exactly the way PluginHost.Config does — a JSON
// round-trip over defaults — so an absent or partial entry yields the same
// answer the broker itself computed at startup.
//
// It deliberately does NOT stat the handler or repeat automatic resolution.
// The relevant environment and executable path belong to the broker process,
// while `c3-broker status` is a different process: a status run from a plain
// shell could otherwise report "no handler" for a healthy broker.
// Replacing one wrong answer with another is not an improvement. The broker
// logs the authoritative resolved path once at startup, so the honest thing for
// status to do is say where the answer lives.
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
		h.Detail = "off — plugins.stt.enabled=false; voice notes arrive untranscribed"
	case cfg.HandlerPath == "":
		h.Detail = "handler path not configured — the broker resolves Claude's plugin root, C3_SRC_DIR, " +
			"the release bundle beside its executable, and documented source checkouts in order. " +
			"broker.log records the resolved path at startup; set plugins.stt.handler_path to remove the ambiguity"
	}
	return h
}

// Register subscribes the plugin's OnVoiceReceived callback. Called once at
// broker startup if mappings.json:plugins.stt.enabled (default true).
func Register(host plugin.Host) error {
	cfg := Config{Enabled: true, Timeout: defaultTimeoutSeconds}
	if err := host.Config(Name, &cfg); err != nil {
		return fmt.Errorf("stt: read config: %w", err)
	}
	if !cfg.Enabled {
		host.Logf("stt: plugin disabled via mappings.json:plugins.stt.enabled=false")
		return nil
	}
	configuredPath := cfg.HandlerPath
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultTimeoutSeconds
	}
	if cfg.Timeout > sttMaxTimeoutSeconds {
		host.Logf("stt: configured timeout_seconds=%d exceeds the %ds cap — the broker's outer STT context sits just above the cap, so a larger budget would let it SIGKILL the tree mid-provider. Clamping to %ds per call.",
			cfg.Timeout, sttMaxTimeoutSeconds, sttMaxTimeoutSeconds)
	}
	if cfg.AudioRetention == 0 {
		cfg.AudioRetention = defaultAudioRetention
	}
	// Handler existence is checked PER-CALL (pyhandler.Resolver) rather than
	// once at startup. Two reasons:
	//   1. A missing handler at startup used to silently disable transcription,
	//      so voice messages reached the agent as a bare "(voice message)"
	//      placeholder with no indication anything had gone wrong.
	//   2. With the per-call check, if the user restores the script, the very
	//      next voice attempt transcribes — no broker restart required.
	// The same check is the readiness hook: while it fails, the broker fetches
	// nothing and retries the note later. We still log once at startup.
	handlerPath := pyhandler.Resolver(configuredPath, handlerSpec())
	if initial := handlerPath(); initial == "" {
		_, err := os.Stat(configuredPath)
		if err == nil {
			err = fmt.Errorf("is a directory")
		}
		host.Logf("stt: handler %q missing at startup (%v); voice notes wait and retry until a handler is available",
			configuredPath, err)
	} else {
		host.Logf("stt: registered with handler=%s timeout=%ds", initial, cfg.Timeout)
	}

	// Log which interpreter we'll run the handler under. STT needs only the
	// standard library + ffmpeg/ffprobe — no Python packages, no venv.
	host.Logf("stt: python=%s", pythonExe(cfg))

	// Belt-and-suspenders for the fresh-install STT
	// crash. The Python handler also mkdir's these on its own at import
	// time (see plugins/c3/stt/stt-handler.py), but doing it here too means
	// even if the user is running an older bundled handler, the broker
	// has already created the default dirs before the first voice arrives.
	// We only know the *default* paths; if the operator overrides via
	// STT_INBOX_DIR / STT_LOG_FILE in the handler's env, only the Python
	// side's mkdir covers those — that's fine, the Python side is
	// authoritative for handler-side paths.
	ensureSTTDefaultDirs(host)

	host.OnVoiceReady(func() bool { return handlerPath() != "" })
	host.OnVoiceReceived(func(ctx context.Context, p c3types.VoicePayload) (string, error) {
		c := cfg // per call: the registration config stays immutable
		c.HandlerPath = handlerPath()
		if c.HandlerPath == "" {
			host.Logf("stt: msg=%d handler missing at %q", p.MessageID, configuredPath)
			return sttFailureMarker("handler_missing"), nil
		}
		// The broker fetched the audio into an attempt-owned file it removes
		// after this call. Channels without FetchVoice (web, boards) supply
		// their retained local file via LocalAudioProvider.
		if p.LocalPath != "" {
			return runHandler(ctx, host, c, p.LocalPath, p)
		}
		return runLocalAudio(ctx, host, c, p)
	})
	return nil
}

// runLocalAudio transcribes audio a channel retains on local disk
// (channel.LocalAudioProvider). That retained file can be pruned at any time,
// so the handler gets its own copy in the plugin cache dir, removed when the
// run ends.
func runLocalAudio(ctx context.Context, host plugin.Host, cfg Config, p c3types.VoicePayload) (string, error) {
	registered, err := host.Channel(p.Channel)
	provider, ok := registered.(channel.LocalAudioProvider)
	if err != nil || !ok {
		host.Logf("stt: local audio unavailable for channel=%s msg=%d", p.Channel, p.MessageID)
		return sttFailureMarker("local_audio_unavailable"), nil
	}
	path, err := provider.LocalAudioPath(p.FileID)
	if err != nil || path == "" {
		host.Logf("stt: local audio unavailable for channel=%s msg=%d file_id=%s: %v", p.Channel, p.MessageID, p.FileID, err)
		return sttFailureMarker("local_audio_unavailable"), nil
	}
	owned, _, err := channel.CopyToTemp(path, host.CacheDir(Name), "voice-*.oga")
	if err != nil {
		host.Logf("stt: local audio copy failed for channel=%s msg=%d: %v", p.Channel, p.MessageID, err)
		return sttFailureMarker("local_audio_unavailable"), nil
	}
	defer os.Remove(owned)
	return runHandler(ctx, host, cfg, owned, p)
}

// sttFailureMarker is the stand-in transcript text the broker forwards when
// the STT chain fails. It replaces the previous silent (voice message)
// fallback so the receiver knows transcription didn't run and can resend.
// 2026-05-09: "if it's not delivered, you can log it"; equivalent
// principle for STT failure — surface, don't swallow.
//
// 2026-05-18 (#13): include a pointer to the broker log so a fresh-install
// user knows where the actual traceback lives. The marker keeps the
// machine-parseable "[STT FAILED: <reason>]" shape and appends a
// "(see <path>)" hint in human-readable form.
func sttFailureMarker(reason string) string {
	return "[STT FAILED: " + reason + " — see " + sttLogHintPath() + "]"
}

// sttLogHintPath returns the broker log path to surface in the failure
// marker. Mirrors broker.LogPath() but lives here to avoid the
// plugin->broker import cycle. Falls back to the documented default if
// $HOME isn't readable (unlikely; if it happens we'd rather show *a*
// path than an empty string).
func sttLogHintPath() string {
	if env := os.Getenv("C3_LOG_FILE"); env != "" {
		return env
	}
	state, err := c3dir.State()
	if err != nil {
		return "~/.local/state/c3/broker.log"
	}
	return filepath.Join(state, "broker.log")
}

func runHandler(ctx context.Context, host plugin.Host, cfg Config, localAudioPath string, p c3types.VoicePayload) (string, error) {
	// argv: <chat_id> <msg_id> <file_id> <thread_id|""> (kept for contract
	// compatibility between older and newer brokers and handlers).
	args := []string{
		strconv.FormatInt(p.ChatID, 10),
		strconv.FormatInt(p.MessageID, 10),
		p.FileID,
	}
	if p.TopicID != nil {
		args = append(args, strconv.FormatInt(*p.TopicID, 10))
	} else {
		args = append(args, "")
	}

	timeout := sttTimeoutForSize(cfg.Timeout, p.Size)
	start := time.Now()
	var stdout, stderr bytes.Buffer
	var stderrWriter io.Writer = &stderr
	if p.Report != nil {
		stderrWriter = &engineLineWriter{dst: &stderr, report: p.Report}
	}
	err, ctxErr := pyhandler.Run(ctx, pyhandler.Options{
		Python:  cfg.Python,
		Handler: cfg.HandlerPath,
		Args:    args,
		Env:     handlerEnv(localAudioPath, cfg.AudioRetention, int(timeout.Seconds())),
		Stdout:  &stdout,
		Stderr:  stderrWriter,
		Timeout: timeout,
	})
	elapsed := time.Since(start)

	if err != nil {
		// Distinguish timeout from other errors — the caller (and the user)
		// benefit from knowing which.
		reason := "error"
		if ctxErr == context.DeadlineExceeded {
			reason = "timeout"
		} else if strings.Contains(err.Error(), "signal: killed") {
			reason = "killed"
		}
		// stderr tail (last 240 chars) helps diagnose without dumping the
		// full provider output. Audio bytes etc. never appear here.
		serr := bytes.TrimSpace(stderr.Bytes())
		if len(serr) > 240 {
			serr = serr[len(serr)-240:]
		}
		host.Logf("stt: msg=%d %s after %v (timeout=%v, file_size=%d): %v | stderr-tail=%q",
			p.MessageID, reason, elapsed.Round(time.Millisecond), timeout,
			p.Size, err, string(serr))
		return sttFailureMarker(reason), nil
	}

	transcript := string(bytes.TrimSpace(stdout.Bytes()))
	if transcript == "" {
		host.Logf("stt: msg=%d empty transcript after %v (no provider returned text)",
			p.MessageID, elapsed.Round(time.Millisecond))
		return sttFailureMarker("empty"), nil
	}
	host.Logf("stt: msg=%d transcribed in %v (chars=%d)",
		p.MessageID, elapsed.Round(time.Millisecond), len(transcript))
	return transcript, nil
}

func pythonExe(cfg Config) string { return pyhandler.Python(cfg.Python) }

// handlerEnv builds the subprocess environment. Any inherited C3_STT_LOCAL_FILE
// or C3_STT_STATUS_FD is stripped so the process environment cannot substitute
// an arbitrary file or fd.
func handlerEnv(localAudioPath string, retention int, deadlineSecs int) []string {
	env := os.Environ()
	kept := env[:0]
	for _, kv := range env {
		if !strings.HasPrefix(kv, localAudioEnvVar+"=") && !strings.HasPrefix(kv, statusFDEnvVar+"=") {
			kept = append(kept, kv)
		}
	}
	env = append(kept,
		"STT_AUDIO_RETENTION="+strconv.Itoa(retention),
		sttDeadlineEnvVar+"="+strconv.Itoa(deadlineSecs))
	if localAudioPath != "" {
		env = append(env, localAudioEnvVar+"="+localAudioPath)
	}
	return env
}

const (
	// localAudioEnvVar tells the handler which attempt-owned local audio file to
	// transcribe.
	localAudioEnvVar = "C3_STT_LOCAL_FILE"
	statusFDEnvVar   = "C3_STT_STATUS_FD"

	maxSTTEngineLineBytes = 256
)

var (
	sttEngineLineRe   = regexp.MustCompile(`^\[stt-engine\] ([A-Za-z0-9 ]{1,24}) \| ([A-Za-z0-9._:/-]{0,64})$`)
	sttEngineKeyRunRe = regexp.MustCompile(`[A-Za-z0-9]{24}`)
)

// parseSTTEngineLine validates the one allow-listed status line the Python STT
// chain prints when it switches service or model. Anything else is dropped.
func parseSTTEngineLine(line string) (service, model string, ok bool) {
	line = strings.TrimSuffix(line, "\r")
	m := sttEngineLineRe.FindStringSubmatch(line)
	if m == nil {
		return "", "", false
	}
	service = strings.TrimSpace(m[1])
	model = m[2]
	if service == "" || strings.Contains(model, "://") || sttEngineKeyRunRe.MatchString(service) || sttEngineKeyRunRe.MatchString(model) {
		return "", "", false
	}
	return service, model, true
}

// engineLineWriter forwards every byte to dst unchanged while scanning whole
// lines for allow-listed [stt-engine] status reports.
type engineLineWriter struct {
	dst      io.Writer
	report   func(service, model string)
	buf      []byte
	overflow bool
}

func (w *engineLineWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	rem := p[:n]
	for len(rem) > 0 {
		if i := bytes.IndexByte(rem, '\n'); i >= 0 {
			chunk := rem[:i]
			if !w.overflow && len(w.buf)+len(chunk) <= maxSTTEngineLineBytes {
				w.buf = append(w.buf, chunk...)
				if service, model, ok := parseSTTEngineLine(string(w.buf)); ok {
					w.report(service, model)
				}
			}
			w.buf = w.buf[:0]
			w.overflow = false
			rem = rem[i+1:]
			continue
		}
		if !w.overflow {
			if len(w.buf)+len(rem) > maxSTTEngineLineBytes {
				w.overflow = true
				w.buf = w.buf[:0]
			} else {
				w.buf = append(w.buf, rem...)
			}
		}
		break
	}
	return n, err
}

// ensureSTTDefaultDirs creates the default handler-side log and inbox
// directories at broker startup. The Python handler also mkdir's these
// at import time; this is belt-and-suspenders so a fresh install can't
// surface the cryptic FileNotFoundError->[STT FAILED: error] failure
// mode if the user is somehow running an older handler bundle.
//
// Failures are logged and swallowed — broker startup must never be
// blocked by an inability to pre-create a plugin scratch dir.
func ensureSTTDefaultDirs(host plugin.Host) {
	home, err := os.UserHomeDir()
	if err != nil || home == "" {
		host.Logf("stt: skipping default-dir precreate (no home dir): %v", err)
		return
	}
	for _, d := range []string{
		filepath.Join(home, ".claude", "channels", "telegram", "inbox"),
		filepath.Join(home, ".claude", "channels", "telegram"), // for stt-handler.log
	} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			host.Logf("stt: failed to pre-create %s: %v (handler will retry at import)", d, err)
		}
	}
	// The recordings are for the owner only, also where the home folder is open.
	if err := os.Chmod(filepath.Join(home, ".claude", "channels", "telegram", "inbox"), 0o700); err != nil {
		host.Logf("stt: other users of this computer may read the voice inbox: %v", err)
	}
}

const sttHandlerRelativePath = "plugins/c3/stt/stt-handler.py"

var sttExecutablePath = os.Executable

func handlerSpec() pyhandler.Spec {
	return pyhandler.Spec{
		Name:           Name,
		Script:         "stt-handler.py",
		ValidateBundle: updater.ValidateSTTBundle,
		Executable:     func() (string, error) { return sttExecutablePath() },
	}
}

// defaultHandlerPath finds the bundled handler when mappings.json did not
// explicitly name one.
func defaultHandlerPath() string { return pyhandler.Find(handlerSpec()) }
