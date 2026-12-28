package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/autohook"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/testutil"
)

type pluginHooks struct {
	Hooks map[string][]struct {
		Hooks []struct {
			Command string `json:"command"`
		} `json:"hooks"`
	} `json:"hooks"`
}

// hookCommandsByEvent reads the c3 plugin's hooks.json.
func hookCommandsByEvent(t *testing.T) map[string][]string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", "plugins", "c3", "hooks", "hooks.json"))
	if err != nil {
		t.Fatal(err)
	}
	var file pluginHooks
	if err := json.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	commands := map[string][]string{}
	for event, groups := range file.Hooks {
		for _, group := range groups {
			for _, hook := range group.Hooks {
				commands[event] = append(commands[event], hook.Command)
			}
		}
	}
	return commands
}

// Every registered hook names a subcommand this binary handles, and every
// PreToolUse and PermissionRequest hook is guarded so a failing or older binary
// can't block a tool call (Claude Code treats exit 2 of these as a no).
func TestPluginHooksContract(t *testing.T) {
	commands := hookCommandsByEvent(t)
	if len(commands["PreToolUse"]) == 0 || len(commands["PermissionDenied"]) == 0 || len(commands["PermissionRequest"]) == 0 {
		t.Fatalf("approval hooks not registered: %v", commands)
	}
	for event, list := range commands {
		for _, command := range list {
			fields := strings.Fields(command)
			if len(fields) < 2 || fields[0] != "c3-broker" || hookCommands[fields[1]] == nil {
				t.Fatalf("%s hook %q does not name a handled subcommand", event, command)
			}
			if (event == "PreToolUse" || event == "PermissionRequest") && !strings.HasSuffix(command, " || exit 0") {
				t.Fatalf("%s hook %q lacks the '|| exit 0' guard", event, command)
			}
		}
	}
}

func buildBroker(t *testing.T, binDir string) {
	t.Helper()
	build := exec.Command("go", "build", "-o", filepath.Join(binDir, "c3-broker"), ".")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, output)
	}
}

// The real binary against a broker that closes as soon as it has allowed the
// call: the delivery confirmation fails, and the hook still prints the allow
// and exits 0.
func TestPreToolUseHookBinaryKeepsAllowWhenDeliveryFails(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hooks are silent on Windows: the broker peer can't be verified")
	}
	dir := testutil.ShortTempDir(t)
	buildBroker(t, dir)
	listener, err := net.Listen("unix", filepath.Join(dir, "c3.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		raw, err := listener.Accept()
		if err != nil {
			return
		}
		conn := ipc.NewConn(raw)
		defer conn.Close()
		if _, err := conn.ReadFrame(); err != nil { // hook_hello
			return
		}
		_ = conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck})
		if _, err := conn.ReadFrame(); err != nil { // grant_check
			return
		}
		_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true})
	}()
	cmd := exec.Command(filepath.Join(dir, "c3-broker"), "pretooluse-hook")
	cmd.Env = []string{"PATH=" + dir, "HOME=" + dir, "XDG_RUNTIME_DIR=" + dir, "XDG_CONFIG_HOME=" + dir}
	cmd.Stdin = strings.NewReader(`{"session_id":"s","cwd":"/w","tool_name":"Bash","tool_use_id":"toolu_1",` +
		`"tool_input":{"command":"ls"}}`)
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	if err := cmd.Run(); err != nil || !strings.Contains(stdout.String(), `"permissionDecision":"allow"`) {
		t.Fatalf("err=%v stdout=%q", err, stdout.String())
	}
}

// The real binary names a Read of a file in the Telegram attachment cache
// under XDG_CACHE_HOME to the broker, and prints the attachment allow the
// broker gives; a Read of a file beside the cache names nothing, so the same
// answer allows nothing.
func TestPreToolUseHookBinaryAsksTheBrokerAboutAttachmentReads(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("hooks are silent on Windows: the broker peer can't be verified")
	}
	dir := testutil.ShortTempDir(t)
	buildBroker(t, dir)
	cache := filepath.Join(dir, "cache")
	attachment := filepath.Join(cache, "c3", "telegram", "attachments", "AQADunique_photo.jpg")
	beside := filepath.Join(cache, "c3", "telegram", "photo.jpg")
	boardFile := filepath.Join(cache, "c3", "board", "attachments", "0123456789abcdef0123456789abcdef.png")
	for _, path := range []string{attachment, beside, boardFile} {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("jpeg"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	listener, err := net.Listen("unix", filepath.Join(dir, "c3.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	requests := make(chan ipc.GrantCheckReq, 3)
	go func() {
		for {
			raw, err := listener.Accept()
			if err != nil {
				return
			}
			conn := ipc.NewConn(raw)
			if _, err := conn.ReadFrame(); err == nil { // hook_hello
				_ = conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck})
				if frame, err := conn.ReadFrame(); err == nil {
					var request ipc.GrantCheckReq
					_ = json.Unmarshal(frame, &request)
					requests <- request
					_ = conn.WriteJSON(ipc.GrantCheckResp{Op: ipc.OpGrantCheckResult, Allow: true, Attachment: true})
				}
			}
			_ = conn.Close()
		}
	}()
	run := func(path string) (string, ipc.GrantCheckReq) {
		t.Helper()
		input, _ := json.Marshal(map[string]string{"file_path": path})
		cmd := exec.Command(filepath.Join(dir, "c3-broker"), "pretooluse-hook")
		cmd.Env = []string{"PATH=" + dir, "HOME=" + dir, "XDG_RUNTIME_DIR=" + dir, "XDG_CONFIG_HOME=" + dir,
			"XDG_CACHE_HOME=" + cache}
		cmd.Stdin = strings.NewReader(`{"session_id":"s","cwd":"/w","tool_name":"Read","tool_input":` + string(input) + `}`)
		var stdout bytes.Buffer
		cmd.Stdout = &stdout
		if err := cmd.Run(); err != nil {
			t.Fatalf("hook for %s: %v", path, err)
		}
		select {
		case request := <-requests:
			return stdout.String(), request
		case <-time.After(5 * time.Second):
			t.Fatalf("no grant check for %s", path)
			return "", ipc.GrantCheckReq{}
		}
	}
	for _, path := range []string{attachment, boardFile} { // Telegram's cache and the boards'
		resolved, err := filepath.EvalSymlinks(path)
		if err != nil {
			t.Fatal(err)
		}
		if output, request := run(path); request.AttachmentPath != resolved || !strings.Contains(output, "C3: attachment this session downloaded") {
			t.Fatalf("attachment read of %s: attachment_path %q, stdout %q", path, request.AttachmentPath, output)
		}
	}
	if output, request := run(beside); request.AttachmentPath != "" || output != "" {
		t.Fatalf("read beside the cache: attachment_path %q, stdout %q", request.AttachmentPath, output)
	}
}

// Run for real: each hook exits 0 with no output on an empty payload and no
// broker, an unknown future hook does too, and the guarded commands exit 0
// with no output when c3-broker fails with exit 2 or is missing.
func TestPluginHooksExitZeroSilently(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("exercises the POSIX shell form of the hook commands")
	}
	home := t.TempDir()
	binDir := filepath.Join(home, "bin")
	buildBroker(t, binDir)
	stubDir := filepath.Join(home, "stub")
	if err := os.MkdirAll(stubDir, 0o700); err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/sh\necho 'c3-broker: unknown subcommand' >&2\nexit 2\n"
	if err := os.WriteFile(filepath.Join(stubDir, "c3-broker"), []byte(stub), 0o700); err != nil {
		t.Fatal(err)
	}
	run := func(path string, name string, args ...string) {
		t.Helper()
		cmd := exec.Command(name, args...)
		cmd.Env = []string{"PATH=" + path, "HOME=" + home, "XDG_RUNTIME_DIR=" + home, "XDG_CONFIG_HOME=" + home}
		cmd.Stdin = strings.NewReader("{}")
		var stdout bytes.Buffer
		cmd.Stdout = &stdout
		if err := cmd.Run(); err != nil || stdout.Len() != 0 {
			t.Fatalf("%s %v with PATH=%s: err=%v stdout=%q", name, args, path, err, stdout.String())
		}
	}
	for _, list := range hookCommandsByEvent(t) {
		for _, command := range list {
			run(binDir, filepath.Join(binDir, "c3-broker"), strings.Fields(command)[1])
			if strings.Contains(command, "||") {
				run(binDir, "/bin/sh", "-c", command)
				run(stubDir, "/bin/sh", "-c", command)
				run(filepath.Join(home, "empty"), "/bin/sh", "-c", command)
			}
		}
	}
	run(binDir, filepath.Join(binDir, "c3-broker"), "some-future-hook")

	// Unknown agy-*-hook must emit Antigravity's explicit allow JSON (empty
	// stdout is an implicit deny in Antigravity).
	agyCmd := exec.Command(filepath.Join(binDir, "c3-broker"), "agy-future-hook")
	agyCmd.Env = []string{"PATH=" + binDir, "HOME=" + home, "XDG_RUNTIME_DIR=" + home, "XDG_CONFIG_HOME=" + home}
	agyCmd.Stdin = strings.NewReader("{}")
	var agyOut bytes.Buffer
	agyCmd.Stdout = &agyOut
	if err := agyCmd.Run(); err != nil || agyOut.String() != autohook.AgyPassThroughOutput {
		t.Fatalf("agy-future-hook: err=%v stdout=%q, want %q", err, agyOut.String(), autohook.AgyPassThroughOutput)
	}

	// Removed/unknown non-hook subcommands must report a clear error and exitUsage.
	for _, unknown := range []string{"release", "no-such-command"} {
		badCmd := exec.Command(filepath.Join(binDir, "c3-broker"), unknown)
		badCmd.Env = []string{"PATH=" + binDir, "HOME=" + home, "XDG_RUNTIME_DIR=" + home, "XDG_CONFIG_HOME=" + home}
		var stderr bytes.Buffer
		badCmd.Stderr = &stderr
		err := badCmd.Run()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != exitUsage {
			t.Fatalf("c3-broker %s: err=%v, want exit code %d", unknown, err, exitUsage)
		}
		if want := "c3-broker: unknown subcommand \"" + unknown + "\""; !strings.Contains(stderr.String(), want) {
			t.Fatalf("c3-broker %s stderr = %q, want %q", unknown, stderr.String(), want)
		}
	}
}

func TestHandleUnknownHookSubcommand(t *testing.T) {
	var agyBuf bytes.Buffer
	if !handleUnknownHookSubcommand("agy-future-hook", &agyBuf) {
		t.Fatal("expected agy-future-hook to be handled")
	}
	if agyBuf.String() != autohook.AgyPassThroughOutput {
		t.Fatalf("agy-future-hook stdout = %q, want %q", agyBuf.String(), autohook.AgyPassThroughOutput)
	}

	var otherBuf bytes.Buffer
	if !handleUnknownHookSubcommand("other-hook", &otherBuf) {
		t.Fatal("expected other-hook to be handled")
	}
	if otherBuf.Len() != 0 {
		t.Fatalf("other-hook stdout = %q, want empty", otherBuf.String())
	}

	var badBuf bytes.Buffer
	if handleUnknownHookSubcommand("unknown-cmd", &badBuf) {
		t.Fatal("expected unknown-cmd not to be handled as a hook")
	}
	if badBuf.Len() != 0 {
		t.Fatalf("unknown-cmd stdout = %q, want empty", badBuf.String())
	}
}
