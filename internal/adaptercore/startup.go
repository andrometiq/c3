package adaptercore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/osutil"
)

// The steps here are the start and the end of an adapter with one session, which its
// host starts as an MCP server over stdio. Each adapter's run puts them in its order.

// OpenLog has the log go to file in C3's state folder as well as to stderr, which
// the host keeps to itself or throws away. The rules are the broker's (DEBUGGING.md):
// what was sent is logged only when it failed. mark tells the adapters that share a
// file apart.
func OpenLog(adapter, file, mark string) {
	dir, _ := c3dir.State()
	if err := os.MkdirAll(dir, 0700); err != nil {
		return
	}
	path := filepath.Join(dir, file)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return
	}
	log.SetOutput(io.MultiWriter(f, os.Stderr))
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Printf("adapter: started pid=%d%s", os.Getpid(), mark)
	fmt.Fprintf(os.Stderr, "%s: log file %s\n", adapter, path)
}

// CancelOnSignal calls cancel when the process is told to end, so that the log says
// why it did. It releases no route: the end of a process is not a detach, and a
// later session of the same conversation gets its topics back.
func CancelOnSignal(cancel context.CancelFunc) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, append([]os.Signal{syscall.SIGTERM, syscall.SIGINT}, osutil.ReloadSignals()...)...)
	go func() {
		sig := <-ch
		log.Printf("adapter: received signal=%v pid=%d", sig, os.Getpid())
		cancel()
	}()
}

// Greet connects to the broker and says hello.
func (s *Session) Greet(hello func() error) error {
	if err := s.Connect(); err != nil {
		log.Printf("adapter: exit pid=%d reason=connect-broker err=%v", os.Getpid(), err)
		return fmt.Errorf("connect broker: %w", err)
	}
	if err := hello(); err != nil {
		log.Printf("adapter: exit pid=%d reason=hello err=%v", os.Getpid(), err)
		return fmt.Errorf("hello: %w", err)
	}
	return nil
}

// HostHeard is set once the host has sent anything over MCP.
type HostHeard struct{ atomic.Bool }

// Middleware sets it.
func (h *HostHeard) Middleware(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		h.Store(true)
		return next(ctx, method, req)
	}
}

const silentStartLimit = 60 * time.Second

// CancelIfSilent calls cancel if the host sends nothing in the first minute. Some
// start an adapter and forget it, Claude Code on `--resume` for one; it would live on
// and hold its connection to the broker. host is who starts a new one.
func (h *HostHeard) CancelIfSilent(ctx context.Context, cancel context.CancelFunc, host string) {
	timer := time.NewTimer(silentStartLimit)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
		if !h.Load() {
			log.Printf("adapter: idle-startup timeout pid=%d (no MCP frame in %v) — exiting so %s can respawn",
				os.Getpid(), silentStartLimit, host)
			cancel()
		}
	}
}

// Ended logs why the MCP server ended with err, and returns what is an error of it.
func Ended(err error) error {
	switch {
	case err == nil:
		log.Printf("adapter: exit pid=%d reason=stdin-eof (clean)", os.Getpid())
		return nil
	case errors.Is(err, context.Canceled) || errors.Is(err, io.EOF):
		log.Printf("adapter: exit pid=%d reason=context-canceled-or-eof (signal or idle-startup) (clean)", os.Getpid())
		return nil
	default:
		log.Printf("adapter: exit pid=%d reason=mcp-error err=%v", os.Getpid(), err)
		return err
	}
}

// NotSetUp opens the instructions of a host whose C3 has no configuration.
func NotSetUp(host string) string {
	return "C3 not yet configured. Run `c3-broker setup` from a shell to provide your Telegram bot token, DM chat id, and at least one group chat id, then restart this " + host + " session."
}

// NoSavedTopic opens the instructions of a session in the folder cwd that has no
// topic to take again.
func NoSavedTopic(cwd string) string {
	return fmt.Sprintf("No saved C3 topic for this session (cwd %q). Call `attach` with no argument for a picker: list it for the user (never guess), then `attach` with the chosen `topic_id` or `name`. Or `attach(name=\"<name>\")`.", cwd)
}
