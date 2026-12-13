package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type blockingMCPConn struct {
	entered   chan struct{}
	release   chan struct{}
	blockOnce atomic.Bool
	writes    atomic.Int32
	active    atomic.Int32
	maxActive atomic.Int32
}

func (c *blockingMCPConn) Read(context.Context) (jsonrpc.Message, error) {
	return nil, context.Canceled
}
func (c *blockingMCPConn) Close() error      { return nil }
func (c *blockingMCPConn) SessionID() string { return "" }

func (c *blockingMCPConn) Write(_ context.Context, _ jsonrpc.Message) error {
	c.writes.Add(1)
	cur := c.active.Add(1)
	defer c.active.Add(-1)
	for {
		prev := c.maxActive.Load()
		if cur <= prev || c.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	if c.blockOnce.CompareAndSwap(true, false) {
		close(c.entered)
		<-c.release
	}
	return nil
}

type staticMCPTransport struct {
	conn mcp.Connection
}

func (t *staticMCPTransport) Connect(context.Context) (mcp.Connection, error) {
	return t.conn, nil
}

func TestLogNotifyTransport_BlockedWriteTimesOutAndBoundsConcurrency(t *testing.T) {
	prevTimeout := notifyWriteTimeout
	notifyWriteTimeout = 60 * time.Millisecond
	t.Cleanup(func() { notifyWriteTimeout = prevTimeout })

	conn := &blockingMCPConn{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	conn.blockOnce.Store(true)
	released := false
	t.Cleanup(func() {
		if !released {
			close(conn.release)
		}
	})

	tx := newLogNotifyTransport(&staticMCPTransport{conn: conn})
	if _, err := tx.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}

	// First Notify enters the blocked Write and times out cleanly without hanging.
	start := time.Now()
	err := tx.Notify(context.Background(), "notifications/message", map[string]any{"data": "first"})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first Notify err = %v, want DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("first Notify took %v, expected bounded timeout near %v", elapsed, notifyWriteTimeout)
	}
	select {
	case <-conn.entered:
	case <-time.After(time.Second):
		t.Fatal("first Notify never reached underlying Write")
	}

	// While the first write still occupies the write slot, a second Notify must
	// also time out without spawning a concurrent Write call.
	err2 := tx.Notify(context.Background(), "notifications/message", map[string]any{"data": "second"})
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("second Notify err = %v, want DeadlineExceeded", err2)
	}
	if got := conn.writes.Load(); got != 1 {
		t.Fatalf("second Notify bypassed writeSlot: underlying writes = %d, want 1", got)
	}
	if got := conn.maxActive.Load(); got != 1 {
		t.Fatalf("max concurrent writes = %d, want 1", got)
	}

	// Once the blocked write unblocks, the write slot is released and a new
	// Notify succeeds normally.
	released = true
	close(conn.release)

	deadline := time.Now().Add(time.Second)
	for {
		if err := tx.Notify(context.Background(), "notifications/message", map[string]any{"data": "third"}); err == nil {
			break
		} else if !time.Now().Before(deadline) {
			t.Fatalf("Notify did not recover after blocked Write unblocked: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := conn.writes.Load(); got != 2 {
		t.Fatalf("underlying writes after recovery = %d, want 2", got)
	}
}

func TestLogNotifyTransport_PreCanceledContextReleasesSlotWithoutWrite(t *testing.T) {
	conn := &blockingMCPConn{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	tx := newLogNotifyTransport(&staticMCPTransport{conn: conn})
	if _, err := tx.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 20 {
		if err := tx.Notify(ctx, "notifications/message", map[string]any{"data": "canceled"}); !errors.Is(err, context.Canceled) {
			t.Fatalf("pre-canceled Notify err = %v, want context.Canceled", err)
		}
	}
	if got := conn.writes.Load(); got != 0 {
		t.Fatalf("pre-canceled Notify invoked underlying Write %d times, want 0", got)
	}
	// Slot must still be free for a live call.
	if err := tx.Notify(context.Background(), "notifications/message", map[string]any{"data": "ok"}); err != nil {
		t.Fatalf("subsequent live Notify failed: %v", err)
	}
	if got := conn.writes.Load(); got != 1 {
		t.Fatalf("live Notify writes = %d, want 1", got)
	}
}
