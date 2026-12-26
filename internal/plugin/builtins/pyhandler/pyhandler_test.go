package pyhandler

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

func TestPython(t *testing.T) {
	if got := Python(" /opt/py/bin/python "); got != "/opt/py/bin/python" {
		t.Fatalf("Python explicit = %q, want /opt/py/bin/python", got)
	}
	if got := Python("   "); got != "python3" {
		t.Fatalf("Python blank = %q, want python3", got)
	}
}

func TestFindOrderAndBundleValidation(t *testing.T) {
	pluginRoot := t.TempDir()
	srcDir := t.TempDir()
	exeDir := t.TempDir()
	homeDir := t.TempDir()

	pPlugin := filepath.Join(pluginRoot, "tts", "tts-handler.py")
	pSrc := filepath.Join(srcDir, "plugins", "c3", "tts", "tts-handler.py")
	pExe := filepath.Join(exeDir, "plugins", "c3", "tts", "tts-handler.py")
	pShare := filepath.Join(homeDir, ".local", "share", "c3", "plugins", "c3", "tts", "tts-handler.py")
	pHomeSrc := filepath.Join(homeDir, "src", "c3", "plugins", "c3", "tts", "tts-handler.py")

	for _, p := range []string{pPlugin, pSrc, pExe, pShare, pHomeSrc} {
		writeFile(t, p, "# handler\n")
	}

	validDirs := map[string]bool{
		filepath.Dir(pExe):   true,
		filepath.Dir(pShare): true,
	}
	spec := Spec{
		Name:   "tts",
		Script: "tts-handler.py",
		ValidateBundle: func(dir string) error {
			if validDirs[dir] {
				return nil
			}
			return errors.New("incomplete bundle")
		},
		Executable: func() (string, error) { return filepath.Join(exeDir, "c3-broker"), nil },
	}

	t.Setenv("CLAUDE_PLUGIN_ROOT", pluginRoot)
	t.Setenv("C3_SRC_DIR", srcDir)
	t.Setenv("HOME", homeDir)
	t.Setenv("USERPROFILE", homeDir)

	if got := Find(spec); got != pPlugin {
		t.Fatalf("step 1 = %q, want %q", got, pPlugin)
	}
	_ = os.Remove(pPlugin)
	if got := Find(spec); got != pSrc {
		t.Fatalf("step 2 = %q, want %q", got, pSrc)
	}
	_ = os.Remove(pSrc)
	if got := Find(spec); got != pExe {
		t.Fatalf("step 3 = %q, want %q", got, pExe)
	}
	validDirs[filepath.Dir(pExe)] = false // incomplete release bundle skipped
	if got := Find(spec); got != pShare {
		t.Fatalf("step 4 = %q, want %q", got, pShare)
	}
	validDirs[filepath.Dir(pShare)] = false
	if got := Find(spec); got != pHomeSrc {
		t.Fatalf("step 5 = %q, want %q", got, pHomeSrc)
	}
	_ = os.Remove(pHomeSrc)
	if got := Find(spec); got != "" {
		t.Fatalf("missing everywhere = %q, want empty", got)
	}
}

func TestResolverRediscoversUnconfiguredAndRespectsConfigured(t *testing.T) {
	srcDir := t.TempDir()
	homeDir := t.TempDir()
	t.Setenv("CLAUDE_PLUGIN_ROOT", "")
	t.Setenv("C3_SRC_DIR", srcDir)
	t.Setenv("HOME", homeDir)
	t.Setenv("USERPROFILE", homeDir)
	spec := Spec{
		Name:       "tts",
		Script:     "tts-handler.py",
		Executable: func() (string, error) { return filepath.Join(t.TempDir(), "c3-broker"), nil },
	}

	resolve := Resolver("", spec)
	if got := resolve(); got != "" {
		t.Fatalf("before install = %q, want empty", got)
	}
	installed := filepath.Join(srcDir, "plugins", "c3", "tts", "tts-handler.py")
	writeFile(t, installed, "# handler\n")
	if got := resolve(); got != installed {
		t.Fatalf("after install = %q, want %q", got, installed)
	}

	configured := filepath.Join(t.TempDir(), "custom.py")
	fixed := Resolver(configured, spec)
	if got := fixed(); got != "" {
		t.Fatalf("missing configured = %q, want empty", got)
	}
	writeFile(t, configured, "# custom\n")
	if got := fixed(); got != configured {
		t.Fatalf("restored configured = %q, want %q", got, configured)
	}
}

func TestRunOutputAndDeadlineKillsProcessTree(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	script := filepath.Join(t.TempDir(), "echo.py")
	writeFile(t, script, "import sys\nsys.stdout.write(sys.argv[1] + ':' + sys.stdin.read())\n")

	var stdout, stderr bytes.Buffer
	cmdErr, ctxErr := Run(context.Background(), Options{
		Handler: script,
		Args:    []string{"ok"},
		Stdin:   bytes.NewBufferString("hi"),
		Stdout:  &stdout,
		Stderr:  &stderr,
		Timeout: 5 * time.Second,
	})
	if cmdErr != nil || ctxErr != nil || stdout.String() != "ok:hi" {
		t.Fatalf("Run = (%v, %v), stdout=%q stderr=%q", cmdErr, ctxErr, stdout.String(), stderr.String())
	}

	if runtime.GOOS == "windows" {
		t.Skip("Windows tree kill is best-effort direct-child kill")
	}
	tmp := t.TempDir()
	started := filepath.Join(tmp, "started")
	sentinel := filepath.Join(tmp, "sentinel")
	hang := filepath.Join(tmp, "hang.py")
	writeFile(t, hang, `
import os, subprocess, time
open(os.environ['C3_TEST_STARTED'], 'w').close()
subprocess.Popen(['sh', '-c', 'sleep "$C3_TEST_SLEEP"; touch "$C3_TEST_SENTINEL"'])
time.sleep(30)
`)
	t.Setenv("C3_TEST_STARTED", started)
	t.Setenv("C3_TEST_SENTINEL", sentinel)

	for secs := 1; ; secs *= 2 {
		t.Setenv("C3_TEST_SLEEP", strconv.Itoa(secs+1))
		begin := time.Now()
		_, ctxErr := Run(context.Background(), Options{
			Handler: hang,
			Env:     os.Environ(),
			Timeout: time.Duration(secs) * time.Second,
		})
		if !errors.Is(ctxErr, context.DeadlineExceeded) {
			t.Fatalf("ctxErr = %v, want DeadlineExceeded", ctxErr)
		}
		if _, err := os.Stat(started); err == nil {
			time.Sleep(time.Until(begin.Add(time.Duration(2*secs+1) * time.Second)))
			break
		} else if secs >= 8 {
			t.Fatalf("handler did not start: %v", err)
		}
	}
	if _, err := os.Stat(sentinel); err == nil {
		t.Fatal("grandchild survived deadline")
	}
}
