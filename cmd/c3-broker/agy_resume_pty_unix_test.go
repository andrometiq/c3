//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"
)

func TestIsTerminalStartupNoise(t *testing.T) {
	noise := [][]byte{
		[]byte("\x1b[?62;22c"),
		[]byte("\x1b[>0;276;0c"),
		[]byte("\x1b]11;rgb:1e1e/1e1e/2e2e\x07"),
		[]byte("\x1bP>|xterm(390)\x1b\\"),
		[]byte("\x1b[24;1R"),
		[]byte("\x1b[I"),
		[]byte("\x1b[O"),
		[]byte("\x1b[O\x1b[I"),
		[]byte("\x1b[24;1R\x1b[?62;22c"),
		[]byte("\x1b[I\x1b[?62;22c"),
		[]byte("\x1b]11;rgb:1e1e/1e1e/2e2e\x1b\\\x1b[I"),
	}
	for _, b := range noise {
		if !isTerminalStartupNoise(b) {
			t.Fatalf("expected startup noise for %q", string(b))
		}
	}
	realInput := [][]byte{
		[]byte("a"),
		[]byte("attach"),
		[]byte("\r"),
		[]byte("\n"),
		[]byte(" "),
		[]byte("\x03"),
		[]byte("\x1b[?62;22ca"),
		[]byte("\x1b[Ia"),
		[]byte("\x1b[A"),
	}
	for _, b := range realInput {
		if isTerminalStartupNoise(b) {
			t.Fatalf("real user input %q misclassified as startup noise", string(b))
		}
	}
}

func TestExecAgyInteractiveDeferredIO_RealPTY(t *testing.T) {
	prevEnter := agyResumeEnterDelay
	prevGrace := agyResumeUserInputGrace
	agyResumeEnterDelay = 20 * time.Millisecond
	agyResumeUserInputGrace = 20 * time.Millisecond
	t.Cleanup(func() {
		agyResumeEnterDelay = prevEnter
		agyResumeUserInputGrace = prevGrace
	})

	// 1. Prompt is injected into the child's PTY after waitFn signals MCP ready.
	var out bytes.Buffer
	pr, pw := io.Pipe()
	defer pw.Close()
	err := execAgyInteractiveDeferredIO(
		"",
		nil,
		"/bin/sh",
		[]string{"-c", `IFS= read -r line; printf "GOT:%s\n" "$line"`},
		"C3 startup: test-deferred-prompt",
		pr,
		&out,
		func(ctx context.Context, pid int) (bool, bool) {
			if pid <= 0 {
				t.Errorf("expected positive child pid, got %d", pid)
			}
			time.Sleep(40 * time.Millisecond)
			return true, false
		},
	)
	if err != nil {
		t.Fatalf("execAgyInteractiveDeferredIO err = %v (out=%q)", err, out.String())
	}
	if !strings.Contains(out.String(), "GOT:C3 startup: test-deferred-prompt") {
		t.Fatalf("PTY child did not receive deferred prompt; out = %q", out.String())
	}

	// 2. Deliberate user typing after grace aborts auto-prompt injection.
	out.Reset()
	pr2, pw2 := io.Pipe()
	go func() {
		time.Sleep(40 * time.Millisecond)
		_, _ = pw2.Write([]byte("manual-input\r"))
		_ = pw2.Close()
	}()
	err = execAgyInteractiveDeferredIO(
		"",
		nil,
		"/bin/sh",
		[]string{"-c", `IFS= read -r line; printf "GOT:%s\n" "$line"`},
		"C3 startup: should-not-send",
		pr2,
		&out,
		func(ctx context.Context, pid int) (bool, bool) {
			select {
			case <-ctx.Done():
				return false, false
			case <-time.After(150 * time.Millisecond):
				return true, false
			}
		},
	)
	if err != nil {
		t.Fatalf("user-abort PTY err = %v (out=%q)", err, out.String())
	}
	if !strings.Contains(out.String(), "GOT:manual-input") || strings.Contains(out.String(), "should-not-send") {
		t.Fatalf("unexpected PTY user-abort output: %q", out.String())
	}
}
