//go:build linux || darwin

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
	"golang.org/x/term"
)

func supportsPTYDeferredPrompt() bool { return true }

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// execAgyInteractiveDeferred runs agy inside a transparent raw-mode PTY so
// `c3-broker agy-resume` can omit `-i` (avoiding Antigravity's 3s experiment
// timeout racing MCP server startup) and instead inject the startup prompt
// once `c3-agy-adapter` confirms MCP initialization is complete.
func execAgyInteractiveDeferred(dir string, env []string, name string, args []string, prompt string) error {
	return execAgyInteractiveDeferredIO(dir, env, name, args, prompt, os.Stdin, os.Stdout, waitForAgyMCPReady)
}

func execAgyInteractiveDeferredIO(
	dir string,
	env []string,
	name string,
	args []string,
	prompt string,
	stdin io.Reader,
	stdout io.Writer,
	waitFn func(ctx context.Context, pid int) (ready bool, alreadyArmed bool),
) error {
	master, slave, err := openPTYPlatform()
	if err != nil {
		return fmt.Errorf("allocate pty: %w", err)
	}
	defer master.Close()

	var stdinFD int
	var stdinIsTTY bool
	if f, ok := stdin.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		stdinFD = int(f.Fd())
		stdinIsTTY = true
		if ws, err := unix.IoctlGetWinsize(stdinFD, unix.TIOCGWINSZ); err == nil {
			_ = unix.IoctlSetWinsize(int(master.Fd()), unix.TIOCSWINSZ, ws)
		}
	}

	cmd := exec.Command(name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = env
	cmd.Stdin = slave
	cmd.Stdout = slave
	cmd.Stderr = slave
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:  true,
		Setctty: true,
		Ctty:    0,
	}

	var oldTermState *term.State
	if stdinIsTTY {
		oldTermState, err = term.MakeRaw(stdinFD)
		if err != nil {
			_ = slave.Close()
			return fmt.Errorf("enter raw terminal mode: %w", err)
		}
		defer func() { _ = term.Restore(stdinFD, oldTermState) }()
	}

	if err := cmd.Start(); err != nil {
		_ = slave.Close()
		return err
	}
	// Close the slave descriptor in the parent so master reads see EOF/EIO as
	// soon as the child exits.
	_ = slave.Close()

	// Propagate terminal resizes and external termination signals to the child.
	// Catching SIGINT too ensures an external SIGINT restores terminal raw mode
	// instead of terminating the wrapper abruptly.
	sigCh := make(chan os.Signal, 4)
	signal.Notify(sigCh, syscall.SIGWINCH, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	sigDone := make(chan struct{})
	var sigWG sync.WaitGroup
	var stopSignalsOnce sync.Once
	stopSignals := func() {
		stopSignalsOnce.Do(func() {
			signal.Stop(sigCh)
			close(sigDone)
			sigWG.Wait()
		})
	}
	defer stopSignals()
	sigWG.Add(1)
	go func() {
		defer sigWG.Done()
		for {
			select {
			case <-sigDone:
				return
			case sig := <-sigCh:
				select {
				case <-sigDone:
					return
				default:
				}
				switch sig {
				case syscall.SIGWINCH:
					if stdinIsTTY {
						if ws, err := unix.IoctlGetWinsize(stdinFD, unix.TIOCGWINSZ); err == nil {
							_ = unix.IoctlSetWinsize(int(master.Fd()), unix.TIOCSWINSZ, ws)
						}
					}
				case syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP:
					if s, ok := sig.(syscall.Signal); ok && cmd.Process != nil {
						_ = syscall.Kill(-cmd.Process.Pid, s)
					}
				}
			}
		}
	}()

	var masterWriteMu sync.Mutex
	writeMaster := func(b []byte) error {
		masterWriteMu.Lock()
		defer masterWriteMu.Unlock()
		for len(b) > 0 {
			n, err := master.Write(b)
			if err != nil {
				return err
			}
			b = b[n:]
		}
		return nil
	}

	// Copy PTY output to stdout until child closes the slave side.
	outDone := make(chan struct{})
	go func() {
		defer close(outDone)
		_, _ = io.Copy(stdout, master)
	}()

	startedAt := time.Now()
	var userTyped atomic.Bool
	if stdin != nil {
		go func() {
			var buf [4 * 1024]byte
			for {
				n, rerr := stdin.Read(buf[:])
				if n > 0 {
					chunk := buf[:n]
					if time.Since(startedAt) >= agyResumeUserInputGrace && !isTerminalStartupNoise(chunk) {
						userTyped.Store(true)
					}
					if writeMaster(chunk) != nil {
						return
					}
				}
				if rerr != nil {
					return
				}
			}
		}()
	}

	waitCtx, cancelWait := context.WithCancel(context.Background())
	defer cancelWait()

	if prompt != "" && waitFn != nil && cmd.Process != nil {
		pid := cmd.Process.Pid
		go func() {
			ready, alreadyArmed := waitFn(waitCtx, pid)
			if !ready || alreadyArmed || userTyped.Load() || waitCtx.Err() != nil {
				return
			}
			if writeMaster([]byte(prompt)) != nil {
				return
			}
			if agyResumeEnterDelay > 0 {
				t := time.NewTimer(agyResumeEnterDelay)
				select {
				case <-waitCtx.Done():
					t.Stop()
					return
				case <-t.C:
				}
			}
			if userTyped.Load() || waitCtx.Err() != nil {
				return
			}
			_ = writeMaster([]byte{'\r'})
		}()
	}

	waitErr := cmd.Wait()
	// Stop signal forwarding immediately after reaping the child so a late
	// SIGTERM/SIGHUP cannot signal a recycled PID and a late SIGWINCH cannot
	// race master.Close().
	stopSignals()
	cancelWait()
	// Give the output pump a brief moment to flush final alt-screen teardown
	// bytes before closing the master fd and restoring terminal state.
	select {
	case <-outDone:
	case <-time.After(500 * time.Millisecond):
	}
	return waitErr
}

// isTerminalStartupNoise reports whether a stdin chunk consists solely of one
// or more complete automatic terminal emulator responses (DA1/DA2, OSC color
// replies, DCS version replies, cursor position reports, or focus in/out
// events) rather than deliberate user typing.
func isTerminalStartupNoise(b []byte) bool {
	if len(b) == 0 {
		return true
	}
	for i := 0; i < len(b); {
		n := consumeTerminalStartupNoiseSeq(b[i:])
		if n <= 0 {
			return false
		}
		i += n
	}
	return true
}

func consumeTerminalStartupNoiseSeq(b []byte) int {
	if len(b) < 3 || b[0] != 0x1b {
		return 0
	}
	switch b[1] {
	case '[':
		// Focus in/out: \x1b[I or \x1b[O
		if b[2] == 'I' || b[2] == 'O' {
			return 3
		}
		// Private CSI replies (DA1/DA2/Kitty keyboard/etc.): \x1b[?..., \x1b[>..., \x1b[=...
		if b[2] == '?' || b[2] == '>' || b[2] == '=' {
			for j := 3; j < len(b); j++ {
				if b[j] >= 0x40 && b[j] <= 0x7e {
					return j + 1
				}
				if b[j] < 0x20 || b[j] > 0x3f {
					return 0
				}
			}
			return 0
		}
		// Cursor Position Report: \x1b[<digits>;<digits>R
		hasSemi := false
		digitsBefore := 0
		digitsAfter := 0
		for j := 2; j < len(b); j++ {
			c := b[j]
			if c >= '0' && c <= '9' {
				if hasSemi {
					digitsAfter++
				} else {
					digitsBefore++
				}
				continue
			}
			if c == ';' && !hasSemi && digitsBefore > 0 {
				hasSemi = true
				continue
			}
			if c == 'R' && hasSemi && digitsAfter > 0 {
				return j + 1
			}
			return 0
		}
		return 0
	case ']':
		// OSC reply: \x1b]...(\x07 | \x1b\\)
		for j := 2; j < len(b); j++ {
			if b[j] == 0x07 {
				return j + 1
			}
			if b[j] == 0x1b && j+1 < len(b) && b[j+1] == '\\' {
				return j + 2
			}
		}
		return 0
	case 'P':
		// DCS reply: \x1bP...\x1b\\
		for j := 2; j+1 < len(b); j++ {
			if b[j] == 0x1b && b[j+1] == '\\' {
				return j + 2
			}
		}
		return 0
	default:
		return 0
	}
}
