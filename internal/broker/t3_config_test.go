package broker

import (
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// t3ThreadConn is a T3 thread's connection right after the hello ack, which must come before anything else.
func t3ThreadConn(t *testing.T, b *Broker, thread string, capabilities ...string) (<-chan []byte, ipc.HelloAckMsg) {
	t.Helper()
	ours, theirs := net.Pipe()
	t.Cleanup(func() { _ = ours.Close() })
	go b.HandleConn(theirs)
	conn := ipc.NewConn(ours)
	hello := struct {
		ipc.HelloMsg
		Thread string `json:"thread"`
	}{ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: "/work", ProtocolVersion: ipc.ProtocolVersion,
		Capabilities: append([]string{ipc.CapabilityThreads, ipc.CapabilityRoutes}, capabilities...)}, thread}
	if err := conn.WriteJSON(hello); err != nil {
		t.Fatal(err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack ipc.HelloAckMsg
	if ipc.DecodeStrict(raw, &ack) != nil || ack.Op != ipc.OpHelloAck {
		t.Fatalf("the first frame is %s", raw)
	}
	frames := make(chan []byte, 16)
	go func() {
		for {
			raw, err := conn.ReadFrame()
			if err != nil {
				return
			}
			frames <- raw
		}
	}()
	return frames, ack
}

func nextT3Config(t *testing.T, frames <-chan []byte) int {
	t.Helper()
	for {
		select {
		case raw := <-frames:
			var config ipc.T3ConfigMsg
			if ipc.DecodeStrict(raw, &config) == nil && config.Op == ipc.OpT3Config {
				return config.ApprovalTimeoutSec
			}
		case <-time.After(5 * time.Second):
			t.Fatal("no settings came")
		}
	}
}

func TestT3Config_OnlyADenyOnTimeoutTurnsItOn(t *testing.T) {
	for name, test := range map[string]struct {
		settings *mappings.AutoModeApprovalConfig
		want     int
	}{
		"no settings":           {nil, 0},
		"off":                   {&mappings.AutoModeApprovalConfig{OnTimeout: "deny", WaitSeconds: 60}, 0},
		"asks in the CLI":       {&mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "ask", WaitSeconds: 60}, 0},
		"denies":                {&mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "deny", WaitSeconds: 60}, 60},
		"denies, as by default": {&mappings.AutoModeApprovalConfig{Enabled: true}, 300},
		"too short":             {&mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "deny", WaitSeconds: 1}, 30},
		"too long":              {&mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "deny", WaitSeconds: 9000}, 300},
	} {
		if got := t3Config(&mappings.MappingsFile{AutoModeApproval: test.settings}); got.Op != ipc.OpT3Config || got.ApprovalTimeoutSec != test.want {
			t.Errorf("%s: %+v, want %d", name, got, test.want)
		}
	}
	if got := t3Config(nil); got.ApprovalTimeoutSec != 0 {
		t.Errorf("without a file: %+v", got)
	}
}

// Each thread has the settings right after its hello, and again after every reload of the file, as on SIGHUP.
func TestT3Config_ComesWithTheHelloAndEveryReload(t *testing.T) {
	clearFetchTestEnvironment(t)
	mf := mfWithTelegram()
	mf.AutoModeApproval = &mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "deny", WaitSeconds: 45}
	b := brokerWithChannel(t, mf, &fakeChannel{})
	t.Cleanup(b.Shutdown)

	one, ack := t3ThreadConn(t, b, "thread-1", ipc.CapabilityT3Config)
	if !acceptsT3Config(ack) {
		t.Fatalf("the broker doesn't offer it: %v", ack.AcceptedCapabilities)
	}
	two, _ := t3ThreadConn(t, b, "thread-2", ipc.CapabilityT3Config)
	old, ack := t3ThreadConn(t, b, "thread-3") // an adapter that doesn't know of it
	if acceptsT3Config(ack) {
		t.Fatalf("an old adapter was offered it: %v", ack.AcceptedCapabilities)
	}
	for _, frames := range []<-chan []byte{one, two} {
		if got := nextT3Config(t, frames); got != 45 {
			t.Fatalf("after the hello: %d", got)
		}
	}

	path := filepath.Join(t.TempDir(), "mappings.json")
	for _, test := range []struct {
		settings mappings.AutoModeApprovalConfig
		want     int
	}{
		{mappings.AutoModeApprovalConfig{Enabled: false, OnTimeout: "deny", WaitSeconds: 45}, 0},
		{mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "deny", WaitSeconds: 90}, 90},
		{mappings.AutoModeApprovalConfig{Enabled: true, OnTimeout: "ask", WaitSeconds: 90}, 0},
		{mappings.AutoModeApprovalConfig{Enabled: true, WaitSeconds: 120}, 120},
	} {
		fresh := mfWithTelegram()
		fresh.AutoModeApproval = &test.settings
		if err := os.WriteFile(path, mustMarshalJSON(t, fresh), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := b.ReloadMappings(path); err != nil {
			t.Fatal(err)
		}
		for _, frames := range []<-chan []byte{one, two} {
			if got := nextT3Config(t, frames); got != test.want {
				t.Fatalf("after a reload with %+v: %d, want %d", test.settings, got, test.want)
			}
		}
	}
	for {
		select {
		case raw := <-old:
			var config ipc.T3ConfigMsg
			if ipc.DecodeStrict(raw, &config) == nil && config.Op == ipc.OpT3Config {
				t.Fatalf("an old adapter got %s", raw)
			}
			continue
		case <-time.After(50 * time.Millisecond):
		}
		return
	}
}

// A thread that reads nothing holds up neither a reload nor the others.
func TestT3Config_AThreadThatDoesNotReadHoldsUpNobody(t *testing.T) {
	clearFetchTestEnvironment(t)
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	t.Cleanup(b.Shutdown)
	ours, theirs := net.Pipe() // nobody reads ours
	t.Cleanup(func() { _ = ours.Close() })
	stuck := b.Stubs.Register("t3", os.Getpid(), "/work", ipc.NewConn(theirs))
	stuck.canT3Config.Store(true)
	frames, _ := t3ThreadConn(t, b, "thread-1", ipc.CapabilityT3Config)
	if got := nextT3Config(t, frames); got != 0 {
		t.Fatalf("after the hello: %d", got)
	}
	for _, seconds := range []int{60, 90} {
		fresh := mfWithTelegram()
		fresh.AutoModeApproval = &mappings.AutoModeApprovalConfig{Enabled: true, WaitSeconds: seconds}
		b.SetMappings(fresh)
		if got := nextT3Config(t, frames); got != seconds {
			t.Fatalf("after a reload: %d, want %d", got, seconds)
		}
	}
}

func acceptsT3Config(ack ipc.HelloAckMsg) bool {
	for _, one := range ack.AcceptedCapabilities {
		if one == ipc.CapabilityT3Config {
			return true
		}
	}
	return false
}
