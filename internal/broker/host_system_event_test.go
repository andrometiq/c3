package broker

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

func liveInboundCapture(t *testing.T, b *Broker, key RouteKey) (*Stub, <-chan ipc.InboundMsg) {
	t.Helper()
	cliEnd, brokerEnd := net.Pipe()
	t.Cleanup(func() { _ = cliEnd.Close(); _ = brokerEnd.Close() })
	stub := b.Stubs.Register("claude", 1, "/work", ipc.NewConn(brokerEnd))
	if _, ok := b.Routes.Claim(key, stub); !ok {
		t.Fatalf("claim %v failed", key)
	}
	bindOutputRouteForTest(stub, &key)
	got := make(chan ipc.InboundMsg, 4)
	go func() {
		conn := ipc.NewConn(cliEnd)
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			var msg ipc.InboundMsg
			if json.Unmarshal(raw, &msg) == nil && msg.Op == ipc.OpInbound {
				got <- msg
			}
		}
	}()
	return stub, got
}

func TestSystemEventsCarryTimestamp(t *testing.T) {
	t.Run("sendSystemEventTo", func(t *testing.T) {
		b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
		defer b.Shutdown()

		stub, got := liveInboundCapture(t, b, drainDst())
		before := time.Now().UTC()
		if !b.sendSystemEventTo(stub, &c3types.SystemEvent{Source: "board", Level: "info", Title: "Board closed", Message: "closed"}) {
			t.Fatal("sendSystemEventTo returned false")
		}
		after := time.Now().UTC()

		select {
		case msg := <-got:
			ts := msg.Inbound.Timestamp
			if ts.IsZero() || ts.Before(before) || ts.After(after) {
				t.Fatalf("Timestamp = %v, want within [%v, %v]", ts, before, after)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for system event frame")
		}
	})

	t.Run("drainAdvisory", func(t *testing.T) {
		b, _ := drainTestBroker(t)
		_, got := liveInboundCapture(t, b, drainDst())
		before := time.Now().UTC()
		res := &DrainResult{Appended: 1, SourceName: "shop", TargetKey: routeKeyStr(drainDst()), TargetPending: 1}
		b.drainAdvisory(drainSpec(), res)
		after := time.Now().UTC()
		if !res.NudgeSent {
			t.Fatal("expected drainAdvisory to send system nudge")
		}
		select {
		case msg := <-got:
			ts := msg.Inbound.Timestamp
			if ts.IsZero() || ts.Before(before) || ts.After(after) {
				t.Fatalf("drain nudge Timestamp = %v, want within [%v, %v]", ts, before, after)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for drain nudge")
		}
	})

	t.Run("Emit fills missing timestamp on system event", func(t *testing.T) {
		b, _ := drainTestBroker(t)
		_, got := liveInboundCapture(t, b, drainDst())
		host := NewBrokerHost(b, "telegram")
		tid := int64(412)
		before := time.Now().UTC()
		ok := host.Emit(&c3types.Inbound{
			Channel: "telegram", ChatID: -200, TopicID: &tid, Kind: c3types.InboundSystem,
			Event: &c3types.InboundEvent{System: &c3types.SystemEvent{Source: "telegram", Level: "info", Title: "Voice", Message: "Spoken replies ON"}},
		})
		if !ok {
			t.Fatal("Emit returned false")
		}
		select {
		case msg := <-got:
			after := time.Now().UTC()
			ts := msg.Inbound.Timestamp
			if ts.IsZero() || ts.Before(before) || ts.After(after) {
				t.Fatalf("emitted system event Timestamp = %v, want within [%v, %v]", ts, before, after)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for emitted system event")
		}
	})
}
