// Package pyhandler locates and runs bundled Python plugin handlers (STT and TTS)
// with a deadline and process-group kill.
package pyhandler

import (
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Spec names a bundled Python handler and its release-bundle validator.
type Spec struct {
	Name           string
	Script         string
	ValidateBundle func(dir string) error
	Executable     func() (string, error) // nil defaults to os.Executable
}

// Options configures one Python handler invocation.
type Options struct {
	Python  string
	Handler string
	Args    []string
	Env     []string
	Stdin   io.Reader
	Stdout  io.Writer
	Stderr  io.Writer
	Timeout time.Duration
}

// Python returns the configured Python interpreter, or bare "python3" when unset.
func Python(configured string) string {
	if value := strings.TrimSpace(configured); value != "" {
		return value
	}
	return "python3"
}

// Find locates the bundled handler in the documented resolution order:
// CLAUDE_PLUGIN_ROOT, C3_SRC_DIR, beside the resolved broker executable
// (validated release bundle), ~/.local/share/c3 (validated release bundle),
// and ~/src/c3.
func Find(spec Spec) string {
	rel := filepath.Join("plugins", "c3", spec.Name, spec.Script)
	if root := strings.TrimSpace(os.Getenv("CLAUDE_PLUGIN_ROOT")); root != "" {
		if path := existingFile(filepath.Join(root, spec.Name, spec.Script)); path != "" {
			return path
		}
	}
	if root := strings.TrimSpace(os.Getenv("C3_SRC_DIR")); root != "" {
		if path := existingFile(filepath.Join(root, rel)); path != "" {
			return path
		}
	}
	exeFn := spec.Executable
	if exeFn == nil {
		exeFn = os.Executable
	}
	if exe, err := exeFn(); err == nil {
		if resolved, rerr := filepath.EvalSymlinks(exe); rerr == nil {
			exe = resolved
		}
		if path := existingReleaseFile(filepath.Join(filepath.Dir(exe), rel), spec.ValidateBundle); path != "" {
			return path
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		if path := existingReleaseFile(filepath.Join(home, ".local", "share", "c3", rel), spec.ValidateBundle); path != "" {
			return path
		}
		return existingFile(filepath.Join(home, "src", "c3", rel))
	}
	return ""
}

// Resolver returns the handler path to run now, or "" when none is available.
// A configured path counts only while it exists as a regular file. An
// unconfigured path is re-discovered with Find whenever the last answer is
// gone, so a handler installed after startup is picked up without a restart.
func Resolver(configured string, spec Spec) func() string {
	var mu sync.Mutex
	isConfigured := configured != ""
	current := configured
	if !isConfigured {
		current = Find(spec)
	}
	return func() string {
		mu.Lock()
		defer mu.Unlock()
		if current != "" {
			if path := existingFile(current); path != "" {
				return path
			}
		}
		if isConfigured {
			return ""
		}
		current = Find(spec)
		return current
	}
}

// Run executes opts.Handler under Python(opts.Python) with a deadline, killing
// the handler's entire process group if ctx is cancelled or opts.Timeout
// expires. It returns the command error and the deadline context's error.
func Run(ctx context.Context, opts Options) (cmdErr, ctxErr error) {
	tctx, cancel := context.WithTimeout(ctx, opts.Timeout)
	defer cancel()

	args := make([]string, 0, 1+len(opts.Args))
	args = append(args, opts.Handler)
	args = append(args, opts.Args...)

	cmd := exec.CommandContext(tctx, Python(opts.Python), args...)
	cmd.Stdin = opts.Stdin
	cmd.Env = opts.Env
	cmd.Stdout = opts.Stdout
	cmd.Stderr = opts.Stderr
	cmd.SysProcAttr = sysProcAttr()
	cmd.Cancel = func() error { return killTree(cmd) }
	cmd.WaitDelay = 5 * time.Second

	err := cmd.Run()
	return err, tctx.Err()
}

func existingReleaseFile(path string, validate func(string) error) string {
	if validate != nil {
		if err := validate(filepath.Dir(path)); err != nil {
			return ""
		}
	}
	return existingFile(path)
}

func existingFile(path string) string {
	if info, err := os.Stat(path); err == nil && !info.IsDir() {
		return path
	}
	return ""
}
