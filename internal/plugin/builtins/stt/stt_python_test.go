package stt

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Register makes the voice inbox in the home folder and closes it to others, and
// the handler logs there: no test may do that to the user's own.
func TestMain(m *testing.M) {
	home, err := os.MkdirTemp("", "c3-stt-home-")
	if err != nil {
		panic(err)
	}
	os.Setenv("HOME", home)
	code := m.Run()
	os.RemoveAll(home)
	os.Exit(code)
}

// The real handler's log says how long a transcript is and never what it says,
// is the owner's alone, also when it was there already, and stays small.
func TestHandlerLogHoldsNoTranscript(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	source, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "plugins", "c3", "stt", "stt-handler.py"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	handler, audio, logPath := filepath.Join(dir, "stt-handler.py"), filepath.Join(dir, "a.oga"), filepath.Join(dir, "stt.log")
	write := func(path, text string, mode os.FileMode) {
		t.Helper()
		if err := os.WriteFile(path, []byte(text), mode); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, mode); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "stt-pkg"), 0o700); err != nil {
		t.Fatal(err)
	}
	write(handler, string(source), 0o600)
	write(filepath.Join(dir, "stt-pkg", "stt.py"), "print('the secret words')\n", 0o600)
	write(audio, "OggS", 0o600)
	run := func() string {
		t.Helper()
		cmd := exec.Command("python3", handler, "-100", "7", "FID")
		cmd.Env = append(os.Environ(), "STT_LOG_FILE="+logPath, "STT_INBOX_DIR="+filepath.Join(dir, "inbox"),
			"STT_ENV_FILE="+filepath.Join(dir, "none"), localAudioEnvVar+"="+audio)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		if err != nil || strings.TrimSpace(string(out)) != "the secret words" {
			t.Fatalf("handler said %q, %v: %s", out, err, stderr.String())
		}
		text, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatal(err)
		}
		if info, err := os.Stat(logPath); err != nil || info.Mode().Perm() != 0o600 {
			t.Errorf("log: %v, mode %v; want 0600", err, info.Mode())
		}
		return string(text)
	}

	write(logPath, "old line\n", 0o644)
	text := run()
	if strings.Contains(text, "secret") || !strings.Contains(text, "Transcript (16 chars)") {
		t.Errorf("log = %q, want the transcript's length and none of its words", text)
	}
	if !strings.HasPrefix(text, "old line\n") {
		t.Errorf("a small log was not kept: %q", text)
	}

	write(logPath, strings.Repeat("x", 1<<20+1), 0o644)
	if text := run(); len(text) > 4096 {
		t.Errorf("log is %d bytes after passing its limit, want a new one", len(text))
	}
	if info, err := os.Stat(logPath + ".1"); err != nil || info.Mode().Perm() != 0o600 || info.Size() != 1<<20+1 {
		t.Errorf("the full log: %v, %v; want it kept once, mode 0600", info, err)
	}
}

// Two voice notes at once: the other handler starts a new log just when this one
// has seen that the log is full.
func TestHandlersThatRotateAtOnceKeepTheFullLog(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}
	handler := filepath.Join("..", "..", "..", "..", "plugins", "c3", "stt", "stt-handler.py")
	dir := t.TempDir()
	logPath := filepath.Join(dir, "stt.log")
	cmd := exec.Command("python3", "-B", "-c", `
import importlib.util, os, sys
spec = importlib.util.spec_from_file_location('handler', sys.argv[1])
handler = importlib.util.module_from_spec(spec)
spec.loader.exec_module(handler)
path = os.path.realpath(sys.argv[2])
with open(path, 'w') as f:
    f.write('x' * (handler.LOG_MAX_BYTES + 1))
replace, other_ran = os.replace, False
def replace_after_the_other(src, dst):
    global other_ran
    if not other_ran:
        other_ran = True
        handler._prepare_log(path)
        with open(path, 'a') as f:
            f.write('new line')
    replace(src, dst)
os.replace = replace_after_the_other
handler._prepare_log(path)
`, handler, logPath)
	cmd.Env = append(os.Environ(), "STT_LOG_FILE="+logPath, "STT_INBOX_DIR="+filepath.Join(dir, "inbox"), "STT_ENV_FILE="+filepath.Join(dir, "none"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if info, err := os.Stat(logPath + ".1"); err != nil || info.Size() != 1<<20+1 {
		t.Errorf("the full log: %v, %v; want it kept", info, err)
	}
	if text, err := os.ReadFile(logPath); err != nil || string(text) != "new line" {
		t.Errorf("the new log = %.40q, %v; want it kept", text, err)
	}
}

func TestPythonExe_ExplicitConfigWins(t *testing.T) {
	if got := pythonExe(Config{Python: "/opt/py/bin/python"}); got != "/opt/py/bin/python" {
		t.Fatalf("pythonExe with explicit Python = %q; want /opt/py/bin/python", got)
	}
}

func TestPythonExe_FallsBackToPython3(t *testing.T) {
	// No explicit interpreter → bare python3. STT needs only the standard
	// library now, so there's no venv to auto-detect.
	if got := pythonExe(Config{}); got != "python3" {
		t.Fatalf("pythonExe with no override = %q; want python3", got)
	}
}
