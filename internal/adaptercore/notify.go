package adaptercore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/c3types"
)

// NotifyTransport is the transport to the host, and sends it notifications of any
// method. The SDK's session sends only those of the protocol, and its log messages
// only at the level that the host asked for.
type NotifyTransport struct {
	inner      mcp.Transport
	writeLimit time.Duration
	writing    chan struct{} // holds one while a limited write goes on

	mu   sync.Mutex
	conn mcp.Connection
}

// NewNotifyTransport wraps inner. writeLimit is how long Notify may take, 0 for as
// long as the host doesn't read.
func NewNotifyTransport(inner mcp.Transport, writeLimit time.Duration) *NotifyTransport {
	return &NotifyTransport{inner: inner, writeLimit: writeLimit, writing: make(chan struct{}, 1)}
}

// Connect implements mcp.Transport.
func (t *NotifyTransport) Connect(ctx context.Context) (mcp.Connection, error) {
	c, err := t.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.conn = c
	t.mu.Unlock()
	return c, nil
}

// Notify sends the host a notification.
func (t *NotifyTransport) Notify(ctx context.Context, method string, params any) error {
	t.mu.Lock()
	c := t.conn
	t.mu.Unlock()
	if c == nil {
		return errors.New("notifyTransport: connection not yet established")
	}
	var raw json.RawMessage
	if params != nil {
		data, err := json.Marshal(params)
		if err != nil {
			return err
		}
		raw = data
	}
	msg := &jsonrpc.Request{Method: method, Params: raw} // without an id it is a notification
	if t.writeLimit == 0 {
		return c.Write(ctx, msg)
	}
	ctx, cancel := context.WithTimeout(ctx, t.writeLimit)
	defer cancel()
	// The SDK looks at ctx only before it writes, so a write that the host doesn't read
	// can't be stopped. One at a time goes on, and its caller and the next ones give up.
	select {
	case t.writing <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		<-t.writing
		return err
	}
	done := make(chan error, 1)
	go func() {
		defer func() { <-t.writing }()
		done <- c.Write(ctx, msg)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Show has the host show a notice of our own as a log line. Our log only gets the
// kind of one that can't be shown: a recovery's text quotes waiting messages. Without
// a transport (t is nil) there is nobody to show it to.
func (t *NotifyTransport) Show(kind, level, text string) {
	if t == nil || text == "" {
		return
	}
	if err := t.Notify(context.Background(), "notifications/message", map[string]any{
		"level":  level,
		"logger": "c3",
		"data":   text,
	}); err != nil {
		log.Printf("%s notice could not be shown: %v", kind, err)
	}
}

// ShowBrokerDown shows text about a broker that doesn't answer.
func (t *NotifyTransport) ShowBrokerDown(text string) {
	t.Show("broker-down", "warning", "⚠️ SYSTEM: "+text)
}

// ShowSystem shows and logs an event of C3's own, and returns its text.
func (t *NotifyTransport) ShowSystem(in *c3types.Inbound) string {
	if in.Event == nil || in.Event.System == nil {
		return ""
	}
	sys := in.Event.System
	body := fmt.Sprintf("⚠️ [%s] %s: %s", sys.Level, sys.Title, sys.Message)
	t.Show("system", "warning", body)
	log.Printf("system inbound: %s", body)
	return body
}
