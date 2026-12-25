package adaptercore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/ipc"
)

// host is a transport to a host that takes every message with take.
type host struct {
	mcp.Connection
	take func(*jsonrpc.Request) error
}

func (h host) Connect(context.Context) (mcp.Connection, error) { return h, nil }

func (h host) Write(_ context.Context, message jsonrpc.Message) error {
	return h.take(message.(*jsonrpc.Request))
}

func connected(t *testing.T, writeLimit time.Duration, take func(*jsonrpc.Request) error) *NotifyTransport {
	t.Helper()
	transport := NewNotifyTransport(host{take: take}, writeLimit)
	if err := transport.Notify(t.Context(), "early", nil); err == nil {
		t.Error("a notification went out before there was a connection")
	}
	if _, err := transport.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	return transport
}

func TestNotifyStopsWaitingForAHostThatDoesNotRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var came []string
		reads := make(chan struct{})
		transport := connected(t, 15*time.Second, func(request *jsonrpc.Request) error {
			came = append(came, request.Method)
			if request.Method == "first" {
				<-reads
			}
			return nil
		})
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		for range 20 {
			if err := transport.Notify(canceled, "canceled", nil); !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled: %v", err)
			}
		}
		for _, method := range []string{"first", "second"} {
			start := time.Now()
			if err := transport.Notify(t.Context(), method, nil); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 15*time.Second {
				t.Errorf("%s: %v after %v, want the limit of 15 s", method, err, time.Since(start))
			}
		}
		close(reads)
		synctest.Wait()
		if err := transport.Notify(t.Context(), "third", nil); err != nil {
			t.Errorf("third: %v", err)
		}
		if want := []string{"first", "third"}; !slices.Equal(came, want) {
			t.Errorf("the host got %q, want %q: one write at a time", came, want)
		}
	})
}

func TestNotifyWithoutALimitWaitsForTheHost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		transport := connected(t, 0, func(*jsonrpc.Request) error { time.Sleep(time.Hour); return nil })
		if err := transport.Notify(t.Context(), "slow", nil); err != nil || time.Since(start) != time.Hour {
			t.Errorf("%v after %v, want none after an hour", err, time.Since(start))
		}
	})
}

func TestNoticeThatCannotBeShownKeepsMessagesOutOfTheLog(t *testing.T) {
	notice := RenderRecoverNotice(ipc.RecoverSessionResp{Name: "c3", QueuedCount: 1, QueuedSummary: []ipc.QueuedItem{
		{MessageID: 1, Sender: "@a", Kind: "text", Preview: "a private word"},
	}}, "attached to %q.", "Read them.")
	var shown map[string]any
	transport := connected(t, 0, func(request *jsonrpc.Request) error {
		if err := json.Unmarshal(request.Params, &shown); err != nil {
			t.Error(err)
		}
		return errors.New("no host for " + request.Method)
	})
	out := logged(t, func() { transport.Show("recovery", "info", notice) })
	if shown["data"] != notice || shown["level"] != "info" || shown["logger"] != "c3" {
		t.Errorf("sent %v, want the notice", shown)
	}
	requireText(t, out, "recovery notice", "no host for notifications/message")
	if strings.Contains(out, "private") || strings.Contains(out, "@a") {
		t.Errorf("the log quotes a waiting message: %s", out)
	}
	var none *NotifyTransport
	none.Show("recovery", "info", notice) // before there is a host
}
