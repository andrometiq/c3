package tts

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/plugin"
)

type fakeHost struct {
	cfg         *Config
	synthesizer func(context.Context, c3types.SpeechRequest) (c3types.SpeechResult, error)
	registered  int
	logs        []string
}

func (h *fakeHost) OnInbound(func(context.Context, *c3types.Inbound) (*c3types.Inbound, bool)) {
}
func (h *fakeHost) OnVoiceReceived(func(context.Context, c3types.VoicePayload) (string, error)) {
}
func (h *fakeHost) OnVoiceReady(func() bool) {}
func (h *fakeHost) OnOutbound(func(context.Context, *c3types.Outbound) (*c3types.Outbound, bool)) {
}
func (h *fakeHost) OnAttach(func(*plugin.Stub, *plugin.Mapping)) {}
func (h *fakeHost) RegisterSynthesizer(fn func(context.Context, c3types.SpeechRequest) (c3types.SpeechResult, error)) {
	h.registered++
	h.synthesizer = fn
}
func (h *fakeHost) RegisterTools(func(*plugin.ToolRegistry)) {}
func (h *fakeHost) Config(name string, target any) error {
	if name == Name && h.cfg != nil {
		*(target.(*Config)) = *h.cfg
	}
	return nil
}
func (h *fakeHost) State(string) plugin.StateDir            { return nil }
func (h *fakeHost) CacheDir(string) string                  { return "" }
func (h *fakeHost) Channel(string) (channel.Channel, error) { return nil, errors.New("none") }
func (h *fakeHost) Done() <-chan struct{}                   { return make(chan struct{}) }
func (h *fakeHost) Logf(format string, args ...any) {
	h.logs = append(h.logs, fmt.Sprintf(format, args...))
}

func writeHandler(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "tts-handler.py")
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func synthesizeForTest(ctx context.Context, cfg Config, req c3types.SpeechRequest) (c3types.SpeechResult, error) {
	return synthesize(ctx, normalizeConfig(cfg), req, func(string, ...any) {})
}

func TestSynthesizePassesTextArgsAndEnvironmentAndReturnsMP3(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	handler := writeHandler(t, `
import os, sys
assert sys.argv[1:] == ['--language', 'ta'], sys.argv
assert os.environ['C3_TTS_CHAIN'] == 'fake,backup'
assert os.environ['C3_TTS_DEADLINE_SECONDS'] == '5'
assert sys.stdin.read() == 'hello from stdin'
sys.stderr.write('provider=fake chunks=1 bytes=7 ms=1\n')
sys.stdout.buffer.write(b'ID3fake')
`)
	result, err := synthesizeForTest(context.Background(), Config{
		Enabled: true, HandlerPath: handler, Timeout: 5, Chain: "fake,backup",
	}, c3types.SpeechRequest{Text: "hello from stdin", Language: "ta"})
	if err != nil {
		t.Fatalf("synthesize: %v", err)
	}
	if string(result.Audio) != "ID3fake" || result.MIME != "audio/mpeg" || result.Provider != "fake" {
		t.Fatalf("result = %#v", result)
	}
}

func TestSynthesizeExitThreeIsNothingToSay(t *testing.T) {
	handler := writeHandler(t, "import sys\nsys.exit(3)\n")
	_, err := synthesizeForTest(context.Background(), Config{Enabled: true, HandlerPath: handler, Timeout: 5}, c3types.SpeechRequest{Text: "---"})
	if !errors.Is(err, c3types.ErrNothingToSay) {
		t.Fatalf("error = %v, want ErrNothingToSay", err)
	}
}

func TestSynthesizeEmptyStdoutIncludesLastStderrLine(t *testing.T) {
	handler := writeHandler(t, "import sys\nprint('first', file=sys.stderr)\nprint('last reason', file=sys.stderr)\n")
	_, err := synthesizeForTest(context.Background(), Config{Enabled: true, HandlerPath: handler, Timeout: 5}, c3types.SpeechRequest{Text: "hello"})
	if err == nil || !strings.Contains(err.Error(), "empty stdout") || !strings.Contains(err.Error(), "last reason") {
		t.Fatalf("error = %v", err)
	}
}

func TestSynthesizeRejectsStdoutOverAudioLimit(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	handler := writeHandler(t, `
import sys
sys.stdout.buffer.write(b'x' * ((25 << 20) + 1))
`)
	result, err := synthesizeForTest(
		context.Background(),
		Config{Enabled: true, HandlerPath: handler, Timeout: 5},
		c3types.SpeechRequest{Text: "hello"},
	)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("error = %v, want exceeds error", err)
	}
	if strings.Contains(err.Error(), "timed out") {
		t.Fatalf("error = %v, must not be a timeout", err)
	}
	if len(result.Audio) != 0 || result.MIME != "" || result.Provider != "" {
		t.Fatalf("result = %#v, want no SpeechResult", result)
	}
}

func TestSynthesizeDeadlineKillsProcessTree(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows tree kill is best-effort direct-child kill")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	tmp := t.TempDir()
	started := filepath.Join(tmp, "started")
	sentinel := filepath.Join(tmp, "sentinel")
	handler := writeHandler(t, `
import os, subprocess, time
open(os.environ['C3_TEST_STARTED'], 'w').close()
subprocess.Popen(['sh', '-c', 'sleep "$C3_TEST_SLEEP"; touch "$C3_TEST_SENTINEL"'])
time.sleep(30)
`)
	t.Setenv("C3_TEST_STARTED", started)
	t.Setenv("C3_TEST_SENTINEL", sentinel)
	// On a busy machine the handler may not even start before its deadline, and
	// then there is no process tree to kill: give it longer.
	for timeout := 1; ; timeout *= 2 {
		t.Setenv("C3_TEST_SLEEP", strconv.Itoa(timeout+1))
		begin := time.Now()
		_, err := synthesizeForTest(context.Background(), Config{Enabled: true, HandlerPath: handler, Timeout: timeout}, c3types.SpeechRequest{Text: "x"})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("error = %v, want deadline exceeded", err)
		}
		if _, err := os.Stat(started); err == nil {
			time.Sleep(time.Until(begin.Add(time.Duration(2*timeout+1) * time.Second)))
			break
		} else if timeout >= 8 {
			t.Fatalf("handler did not start: %v", err)
		}
	}
	if _, err := os.Stat(sentinel); err == nil {
		t.Fatal("handler grandchild survived the deadline")
	}
}

func TestConfigDefaultsAndCaps(t *testing.T) {
	defaults, err := LoadConfig(&fakeHost{})
	if err != nil {
		t.Fatal(err)
	}
	if !defaults.Enabled || defaults.Timeout != defaultTimeoutSeconds || pythonExe(defaults) != "python3" {
		t.Fatalf("defaults = %#v", defaults)
	}
	capped, err := LoadConfig(&fakeHost{cfg: &Config{Enabled: true, Timeout: 999}})
	if err != nil {
		t.Fatal(err)
	}
	if capped.Timeout != maxTimeoutSeconds {
		t.Fatalf("timeout = %d, want %d", capped.Timeout, maxTimeoutSeconds)
	}
	if got := timeoutForText(120, strings.Repeat("x", 250)); got != 122*time.Second {
		t.Fatalf("scaled timeout = %v", got)
	}
	if got := timeoutForText(599, strings.Repeat("x", 1000)); got != 600*time.Second {
		t.Fatalf("capped scaled timeout = %v", got)
	}
}

func TestRegisterRegistersExactlyOneSynthesizer(t *testing.T) {
	handler := writeHandler(t, "import sys\nsys.stdout.buffer.write(b'ID3ok')\n")
	host := &fakeHost{cfg: &Config{Enabled: true, HandlerPath: handler, Timeout: 5}}
	if err := Register(host); err != nil {
		t.Fatal(err)
	}
	if host.registered != 1 || host.synthesizer == nil {
		t.Fatalf("registered = %d, callback nil=%v", host.registered, host.synthesizer == nil)
	}
}

func TestRegisterDisabledDoesNotRegister(t *testing.T) {
	host := &fakeHost{cfg: &Config{Enabled: false}}
	if err := Register(host); err != nil {
		t.Fatal(err)
	}
	if host.registered != 0 {
		t.Fatalf("registered = %d", host.registered)
	}
}

func TestInspectDefaultsAndOverrides(t *testing.T) {
	h := Inspect(nil)
	if !h.Enabled || h.HandlerPath != "" || h.Detail == "" {
		t.Fatalf("Inspect(nil) = %+v, want enabled=true and discovery detail", h)
	}

	disabled := Inspect(map[string]any{"enabled": false})
	if disabled.Enabled || !strings.Contains(disabled.Detail, "enabled=false") {
		t.Fatalf("Inspect(disabled) = %+v", disabled)
	}

	explicit := Inspect(map[string]any{"handler_path": "/opt/tts-handler.py"})
	if !explicit.Enabled || explicit.HandlerPath != "/opt/tts-handler.py" || explicit.Detail != "" {
		t.Fatalf("Inspect(explicit) = %+v", explicit)
	}
}

func TestRegisterRediscoversUnconfiguredHandlerAfterStartup(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	src := t.TempDir()
	t.Setenv("CLAUDE_PLUGIN_ROOT", "")
	t.Setenv("C3_SRC_DIR", src)
	t.Setenv("HOME", t.TempDir())
	previous := ttsExecutablePath
	ttsExecutablePath = func() (string, error) { return filepath.Join(t.TempDir(), "c3-broker"), nil }
	t.Cleanup(func() { ttsExecutablePath = previous })

	host := &fakeHost{cfg: &Config{Enabled: true, Timeout: 5}}
	if err := Register(host); err != nil {
		t.Fatal(err)
	}
	if _, err := host.synthesizer(context.Background(), c3types.SpeechRequest{Text: "hi"}); err == nil || !strings.Contains(err.Error(), "no handler found") {
		t.Fatalf("before install: err=%v, want no handler found", err)
	}

	handler := filepath.Join(src, "plugins", "c3", "tts", "tts-handler.py")
	if err := os.MkdirAll(filepath.Dir(handler), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(handler, []byte("import sys\nsys.stdout.buffer.write(b'ID3found')\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := host.synthesizer(context.Background(), c3types.SpeechRequest{Text: "hi"})
	if err != nil || string(res.Audio) != "ID3found" {
		t.Fatalf("after install: res=%#v err=%v", res, err)
	}
}
