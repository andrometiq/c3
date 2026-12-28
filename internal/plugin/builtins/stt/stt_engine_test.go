package stt

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
)

func TestParseSTTEngineLine(t *testing.T) {
	good := []struct {
		line    string
		service string
		model   string
	}{
		{"[stt-engine] OpenRouter | google/gemini-3.7-flash", "OpenRouter", "google/gemini-3.7-flash"},
		{"[stt-engine] OpenRouter | google/gemini-4-hydrogen\r", "OpenRouter", "google/gemini-4-hydrogen"},
		{"[stt-engine] Soniox | stt-async-v5", "Soniox", "stt-async-v5"},
		{"[stt-engine] ElevenLabs | scribe_v2", "ElevenLabs", "scribe_v2"},
		{"[stt-engine] Sarvam | saaras:v3", "Sarvam", "saaras:v3"},
		{"[stt-engine] whisper | ", "whisper", ""},
		{"[stt-engine] Custom STT | v1.2-beta_3", "Custom STT", "v1.2-beta_3"},
	}
	for _, tc := range good {
		svc, mdl, ok := parseSTTEngineLine(tc.line)
		if !ok || svc != tc.service || mdl != tc.model {
			t.Errorf("parseSTTEngineLine(%q) = (%q, %q, %v); want (%q, %q, true)",
				tc.line, svc, mdl, ok, tc.service, tc.model)
		}
	}

	bad := []struct {
		name string
		line string
	}{
		{"plain log", "[stt] loudness ok"},
		{"provider error", "[stt-provider] [stt-engine] OpenRouter | google/gemini-3.7-flash"},
		{"url in model", "[stt-engine] OpenRouter | https://evil.example/model"},
		{"key in model", "[stt-engine] OpenRouter | sk-ABCDEFGHIJKLMNOPQRSTUVWX"},
		{"key in service", "[stt-engine] ABCDEFGHIJKLMNOPQRSTUVWX | model"},
		{"newline inside", "[stt-engine] OpenRouter | model\n[stt-engine] Soniox | v5"},
		{"carriage return inside", "[stt-engine] OpenRouter | model\rextra"},
		{"service too long", "[stt-engine] " + strings.Repeat("A", 25) + " | model"},
		{"model too long", "[stt-engine] OpenRouter | " + strings.Repeat("a", 65)},
		{"blank service", "[stt-engine]    | model"},
		{"bad char in service", "[stt-engine] Open-Router | model"},
		{"bad char in model", "[stt-engine] OpenRouter | model with space"},
		{"html in model", "[stt-engine] OpenRouter | <b>bad</b>"},
	}
	for _, tc := range bad {
		if svc, mdl, ok := parseSTTEngineLine(tc.line); ok {
			t.Errorf("%s: parseSTTEngineLine(%q) unexpectedly accepted (%q, %q)", tc.name, tc.line, svc, mdl)
		}
	}
}

func TestEngineLineWriterSplitsAndPreservesBuffer(t *testing.T) {
	var buf bytes.Buffer
	var got [][2]string
	w := &engineLineWriter{
		dst: &buf,
		report: func(service, model string) {
			got = append(got, [2]string{service, model})
		},
	}

	chunks := []string{
		"[stt-eng",
		"ine] OpenRouter | google/gemini-3.7-flash\n",
		strings.Repeat("x", 400) + "\n", // overflows line scanner, still kept in buf
		"[stt-engine] OpenRouter | https://bad.example/x\n",
		"[stt-engine] Son",
		"iox | stt-async-v5\r\n",
		"trailing without newline",
	}
	var all strings.Builder
	for _, chunk := range chunks {
		all.WriteString(chunk)
		n, err := w.Write([]byte(chunk))
		if err != nil || n != len(chunk) {
			t.Fatalf("Write(%q) = (%d, %v)", chunk, n, err)
		}
	}

	if buf.String() != all.String() {
		t.Fatalf("underlying stderr buffer altered: got %q, want %q", buf.String(), all.String())
	}
	want := [][2]string{
		{"OpenRouter", "google/gemini-3.7-flash"},
		{"Soniox", "stt-async-v5"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reported = %v; want %v", got, want)
	}
}

func TestRunHandlerReportsEngineLive(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	tmp := t.TempDir()
	handler := filepath.Join(tmp, "stt-handler.py")
	audio := filepath.Join(tmp, "voice.oga")
	if err := os.WriteFile(audio, []byte("OggS"), 0o600); err != nil {
		t.Fatal(err)
	}
	const script = `import sys
sys.stderr.write("[stt-engine] OpenRouter | google/gemini-3.7-flash\n")
sys.stderr.write("[stt-engine] OpenRouter | https://should-drop.invalid/x\n")
sys.stderr.write("[stt-engine] Soniox | stt-async-v5\n")
sys.stderr.flush()
print("hello from audio")
`
	if err := os.WriteFile(handler, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	h := &fakeHost{cfg: Config{Enabled: true, HandlerPath: handler, Timeout: 10}}
	if err := Register(h); err != nil {
		t.Fatalf("Register: %v", err)
	}

	var mu sync.Mutex
	var got [][2]string
	transcript, err := h.voiceCallback(context.Background(), c3types.VoicePayload{
		Channel:   "telegram",
		ChatID:    42,
		MessageID: 7,
		FileID:    "fid",
		LocalPath: audio,
		Report: func(service, model string) {
			mu.Lock()
			got = append(got, [2]string{service, model})
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("voiceCallback: %v", err)
	}
	if transcript != "hello from audio" {
		t.Fatalf("transcript = %q, want %q", transcript, "hello from audio")
	}
	want := [][2]string{
		{"OpenRouter", "google/gemini-3.7-flash"},
		{"Soniox", "stt-async-v5"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reported = %v, want %v", got, want)
	}
}
