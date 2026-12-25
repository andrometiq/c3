package broker

import (
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/ipc"
)

func TestUpgradeHelloHint(t *testing.T) {
	for _, kind := range []string{"same", "different", "unreadable", "prefeature", "contract", "disabled"} {
		t.Run(kind, func(t *testing.T) {
			b := newUpgradeTestBroker(t)
			b.upgrades.installed = func() (buildidentity.Installed, error) {
				if kind == "unreadable" {
					return buildidentity.Installed{}, errors.New("unreadable")
				}
				return buildidentity.Installed{Path: "installed-adapter", Build: "new", Contract: "contract"}, nil
			}
			hello := ipc.HelloMsg{CLI: "claude", Build: "old", ResumeContract: "contract"}
			switch kind {
			case "same":
				hello.Build = "new"
			case "prefeature":
				hello.Build = ""
			case "contract":
				hello.ResumeContract = "other"
			case "disabled":
				hello.UpgradeDisabled = true
			}
			var ack ipc.HelloAckMsg
			fallback := b.prepareUpgrade(hello, &Stub{ConnID: 41}, &ack)
			if ack.Build != buildidentity.Current() {
				t.Fatal(ack)
			}
			if (ack.Upgrade != nil) != (kind == "different") {
				t.Fatal(ack)
			}
			if ack.Upgrade != nil && (ack.Upgrade.Path != "installed-adapter" || ack.Upgrade.Build != "new") {
				t.Fatal(ack)
			}
			if (fallback != "") != (kind == "prefeature" || kind == "contract" || kind == "disabled") {
				t.Fatal(fallback)
			}
		})
	}
}
func TestUpgradeFallbackNoticeOnceAcrossReconnect(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	b := newUpgradeTestBroker(t)
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()
	stub := &Stub{CLI: "claude", PID: 41, CWD: "/project", ConnID: 1, Conn: ipc.NewConn(left)}
	conn := ipc.NewConn(right)
	done := make(chan struct{})
	go func() { b.sendUpgradeNotice(stub, "new"); close(done) }()
	raw, err := conn.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var event ipc.InboundMsg
	if err = json.Unmarshal(raw, &event); err != nil {
		t.Fatal(err)
	}
	want := "C3 was updated to new. This session still runs the previous adapter: run /mcp and reconnect c3 (or restart the session) to switch."
	doc, err := os.ReadFile("../../docs/USAGE.md")
	if err != nil || !strings.Contains(string(doc), strings.Replace(want, "to new.", "to <build>.", 1)) {
		t.Fatal("usage no longer quotes the actual reconnect notice", err)
	}
	if event.Inbound.Event == nil || event.Inbound.Event.System.Message != want {
		t.Fatal(string(raw))
	}
	<-done
	b.sendUpgradeNotice(stub, "new") // would block if repeated
	stub.ConnID = 2
	b.sendUpgradeNotice(stub, "new") // same logical process, new connection
	restarted := newUpgradeTestBroker(t)
	restarted.sendUpgradeNotice(stub, "new") // persisted across the broker bounce too
	_ = right.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	if raw, err = conn.ReadFrame(); err == nil {
		t.Fatalf("duplicate: %s", raw)
	}
}
func TestUpgradeHelloWireIntegration(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	b.upgrades.installed = func() (buildidentity.Installed, error) {
		return buildidentity.Installed{Path: "adapter", Build: "next", Contract: "contract"}, nil
	}
	left, right := net.Pipe()
	defer right.Close()
	go b.HandleConn(left)
	conn := ipc.NewConn(right)
	if err := conn.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: "claude", PID: 41, CWD: "/project", Build: "old", ResumeContract: "contract"}); err != nil {
		t.Fatal(err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack ipc.HelloAckMsg
	if json.Unmarshal(raw, &ack) != nil || ack.Upgrade == nil || ack.Upgrade.Build != "next" || !strings.Contains(string(raw), `"build"`) {
		t.Fatal(string(raw))
	}
}

func TestUpgradePrefeatureUnreadableInstalledBuild(t *testing.T) {
	b := newUpgradeTestBroker(t)
	b.upgrades.installed = func() (buildidentity.Installed, error) { return buildidentity.Installed{}, errors.New("unreadable") }
	var ack ipc.HelloAckMsg
	if notice := b.prepareUpgrade(ipc.HelloMsg{CLI: "claude"}, &Stub{ConnID: 1}, &ack); notice != buildidentity.Current() || ack.Upgrade != nil {
		t.Fatalf("prefeature fallback=%q hint=%+v", notice, ack.Upgrade)
	}
}

func TestUpgradeUnreadableFallbackNotice(t *testing.T) {
	for _, inspection := range []string{"missing", "invalid"} {
		for _, kind := range []string{"prefeature", "disabled", "enabled"} {
			t.Run(inspection+"/"+kind, func(t *testing.T) {
				t.Setenv("XDG_STATE_HOME", t.TempDir())
				path := filepath.Join(t.TempDir(), "adapter")
				if inspection == "invalid" {
					if err := os.WriteFile(path, []byte("C3_BUILD_ID_V1 invalid executable"), 0600); err != nil {
						t.Fatal(err)
					}
				}
				b := newUpgradeTestBroker(t)
				b.upgrades.installed = func() (buildidentity.Installed, error) { return buildidentity.Read(path) }
				hello := ipc.HelloMsg{CLI: "claude", Build: "old", UpgradeDisabled: kind == "disabled"}
				if kind == "prefeature" {
					hello.Build = ""
				}
				left, right := net.Pipe()
				defer left.Close()
				defer right.Close()
				_ = right.SetReadDeadline(time.Now().Add(time.Second))
				stub := &Stub{CLI: "claude", PID: 41, CWD: "/project", ConnID: 1, Conn: ipc.NewConn(left)}
				var ack ipc.HelloAckMsg
				fallback := b.prepareUpgrade(hello, stub, &ack)
				if ack.Upgrade != nil {
					t.Fatal("inspection failure produced an exec hint")
				}
				if kind == "enabled" {
					if fallback != "" {
						t.Fatal("enabled adapter received a guessed stale notice")
					}
					return
				}
				if fallback != buildidentity.Current() {
					t.Fatalf("fallback=%q", fallback)
				}
				done := make(chan struct{})
				go func() {
					b.sendUpgradeNotice(stub, fallback)
					stub.ConnID++
					b.sendUpgradeNotice(stub, fallback)
					close(done)
				}()
				raw, err := ipc.NewConn(right).ReadFrame()
				if err != nil {
					t.Fatal(err)
				}
				var notice ipc.InboundMsg
				if err := json.Unmarshal(raw, &notice); err != nil {
					t.Fatal(err)
				}
				want := "C3 was updated to " + fallback + ". This session still runs the previous adapter: run /mcp and reconnect c3 (or restart the session) to switch."
				if notice.Inbound.Event == nil || notice.Inbound.Event.System == nil || notice.Inbound.Event.System.Message != want {
					t.Fatalf("notice=%s", raw)
				}
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Fatal("fallback repeated on reconnect")
				}
			})
		}
	}
}

func TestUpgradeHintAndStaleForAgy(t *testing.T) {
	b := newUpgradeTestBroker(t)
	b.upgrades.installed = func() (buildidentity.Installed, error) {
		return buildidentity.Installed{Path: "/usr/local/bin/c3-agy-adapter", Build: "next-agy", Contract: "agy-contract"}, nil
	}
	stub := &Stub{CLI: "agy", PID: 51, CWD: "/work", Build: "old-agy", ConnID: 1}
	if !b.upgradeStale(stub) {
		t.Fatal("expected agy stub with mismatched build to be reported stale")
	}
	var ack ipc.HelloAckMsg
	fallback := b.prepareUpgrade(ipc.HelloMsg{
		CLI:            "agy",
		Build:          "old-agy",
		ResumeContract: "agy-contract",
	}, stub, &ack)
	if fallback != "" || ack.Upgrade == nil || ack.Upgrade.Build != "next-agy" || ack.Upgrade.Path != "/usr/local/bin/c3-agy-adapter" {
		t.Fatalf("unexpected agy prepareUpgrade: fallback=%q upgrade=%+v", fallback, ack.Upgrade)
	}
	if got := stub.UpgradeTargetBuild(); got != "next-agy" {
		t.Fatalf("UpgradeTargetBuild() = %q, want %q", got, "next-agy")
	}
}

func TestUpgradeReconnect_TransfersClaimsAcrossChangedCWD(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	b.upgrades.installed = func() (buildidentity.Installed, error) {
		return buildidentity.Installed{
			Path:     "/usr/local/bin/c3-agy-adapter",
			Build:    "v0.5.1",
			Contract: "agy-contract",
		}, nil
	}

	pid := os.Getpid()
	oldCWD := "/home/dev/.gemini/config/plugins/c3"
	newCWD := "/home/dev/workspace"
	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)

	conn1, close1 := peerPair(t, b)
	if err := conn1.WriteJSON(ipc.HelloMsg{
		Op:             ipc.OpHello,
		CLI:            "agy",
		PID:            pid,
		CWD:            oldCWD,
		Build:          "v0.5.0",
		ResumeContract: "agy-contract",
	}); err != nil {
		t.Fatal(err)
	}
	raw, err := conn1.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack1 ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack1); err != nil {
		t.Fatal(err)
	}
	if ack1.Upgrade == nil || ack1.Upgrade.Build != "v0.5.1" {
		t.Fatalf("expected upgrade hint to v0.5.1, got %+v", ack1.Upgrade)
	}

	// Register stable session identity and claim topic 281 under oldCWD.
	if err := conn1.WriteJSON(ipc.RecoverSessionReq{
		Op:              ipc.OpRecoverSession,
		StableSessionID: "conv-upgrade-cwd",
		CWD:             oldCWD,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn1.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	if err := conn1.WriteJSON(ipc.AttachReq{
		Op:      ipc.OpAttach,
		CWD:     oldCWD,
		TopicID: &tid,
		Group:   "main",
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = conn1.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var attached1 ipc.AttachedMsg
	if err := json.Unmarshal(raw, &attached1); err != nil || !attached1.OK {
		t.Fatalf("initial attach failed: err=%v msg=%+v", err, attached1)
	}
	holder1, ok := b.Routes.Holder(key)
	if !ok || holder1 == nil || holder1.CWD != oldCWD {
		t.Fatalf("expected holder1 with oldCWD=%q, got %+v", oldCWD, holder1)
	}

	// Simulate self-exec: conn1 closes while PID stays alive, preserving the claim.
	close1()
	deadline := time.Now().Add(2 * time.Second)
	for holder1.IsConnected() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if holder1.IsConnected() {
		t.Fatal("expected holder1 to mark disconnected after close")
	}

	// Upgraded binary reconnects with the SAME (CLI, PID), NEW CWD, and target Build.
	conn2, close2 := peerPair(t, b)
	defer close2()
	if err := conn2.WriteJSON(ipc.HelloMsg{
		Op:             ipc.OpHello,
		CLI:            "agy",
		PID:            pid,
		CWD:            newCWD,
		Build:          "v0.5.1",
		ResumeContract: "agy-contract",
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = conn2.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var ack2 ipc.HelloAckMsg
	if err := json.Unmarshal(raw, &ack2); err != nil {
		t.Fatal(err)
	}
	if ack2.Upgrade != nil {
		t.Fatalf("expected no upgrade hint after reaching v0.5.1, got %+v", ack2.Upgrade)
	}

	holder2, ok := b.Routes.Holder(key)
	if !ok || holder2 == nil || holder2.ConnID == holder1.ConnID {
		t.Fatalf("expected claim transferred to new conn, got holder=%+v (old=%d)", holder2, holder1.ConnID)
	}
	if holder2.CWD != newCWD {
		t.Fatalf("holder2.CWD = %q, want %q", holder2.CWD, newCWD)
	}
	if !holder2.RouteConfirmed(key) {
		t.Fatal("expected route confirmation preserved across upgrade transfer")
	}
	if got := holder2.StableSessionIDValue(); got != "conv-upgrade-cwd" {
		t.Fatalf("StableSessionIDValue() = %q, want %q", got, "conv-upgrade-cwd")
	}

	// Replay attach and session recovery must both succeed with zero self-collision.
	if err := conn2.WriteJSON(ipc.AttachReq{
		Op:      ipc.OpAttach,
		CWD:     newCWD,
		TopicID: &tid,
		Group:   "main",
		Replay:  true,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = conn2.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var attached2 ipc.AttachedMsg
	if err := json.Unmarshal(raw, &attached2); err != nil || !attached2.OK || attached2.Err != "" {
		t.Fatalf("post-upgrade replay attach collided or failed: err=%v msg=%+v", err, attached2)
	}

	if err := conn2.WriteJSON(ipc.RecoverSessionReq{
		Op:              ipc.OpRecoverSession,
		StableSessionID: "conv-upgrade-cwd",
		CWD:             newCWD,
	}); err != nil {
		t.Fatal(err)
	}
	raw, err = conn2.ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	var rec2 ipc.RecoverSessionResp
	if err := json.Unmarshal(raw, &rec2); err != nil || rec2.Err != "" {
		t.Fatalf("post-upgrade recover_session failed: err=%v resp=%+v", err, rec2)
	}
	if sa, ok := b.lookupSessionAttachment("agy", "conv-upgrade-cwd"); !ok || sa.CWD != newCWD {
		t.Fatalf("expected session attachment CWD updated to %q, got ok=%v sa=%+v", newCWD, ok, sa)
	}
}

func TestUpgradeReconnect_NewHelloBeforeOldConnEOFTransfersCleanly(t *testing.T) {
	b := brokerWithChannel(t, mfWithTelegram(), &fakeChannel{})
	defer b.Shutdown()
	b.upgrades.installed = func() (buildidentity.Installed, error) {
		return buildidentity.Installed{
			Path:     "/usr/local/bin/c3-agy-adapter",
			Build:    "v0.5.1",
			Contract: "agy-contract",
		}, nil
	}

	pid := os.Getpid()
	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)

	conn1, close1 := peerPair(t, b)
	if err := conn1.WriteJSON(ipc.HelloMsg{
		Op:             ipc.OpHello,
		CLI:            "agy",
		PID:            pid,
		CWD:            "/home/dev/.gemini/config/plugins/c3",
		Build:          "v0.5.0",
		ResumeContract: "agy-contract",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn1.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	if err := conn1.WriteJSON(ipc.AttachReq{
		Op:      ipc.OpAttach,
		CWD:     "/home/dev/.gemini/config/plugins/c3",
		TopicID: &tid,
		Group:   "main",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn1.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	holder1, ok := b.Routes.Holder(key)
	if !ok || !holder1.IsConnected() {
		t.Fatalf("expected live connected holder1, got ok=%v holder=%+v", ok, holder1)
	}

	// Upgraded conn2 sends hello BEFORE conn1's EOF/defer runs in the broker.
	conn2, close2 := peerPair(t, b)
	defer close2()
	if err := conn2.WriteJSON(ipc.HelloMsg{
		Op:             ipc.OpHello,
		CLI:            "agy",
		PID:            pid,
		CWD:            "/home/dev/workspace",
		Build:          "v0.5.1",
		ResumeContract: "agy-contract",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := conn2.ReadFrame(); err != nil {
		t.Fatal(err)
	}

	// Now let conn1's EOF/defer run and verify conn2 still owns the claim intact.
	close1()
	deadline := time.Now().Add(2 * time.Second)
	for holder1.IsConnected() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	holder2, ok := b.Routes.Holder(key)
	if !ok || holder2 == nil || holder2.ConnID == holder1.ConnID || !holder2.IsConnected() {
		t.Fatalf("expected connected holder2 after conn1 EOF race, got ok=%v holder=%+v", ok, holder2)
	}
	if holder2.CWD != "/home/dev/workspace" || !holder2.RouteConfirmed(key) {
		t.Fatalf("holder2 state corrupted after conn1 EOF race: cwd=%q confirmed=%v", holder2.CWD, holder2.RouteConfirmed(key))
	}
}

func TestUpgradeReconnect_FailClosedGuards(t *testing.T) {
	pid := os.Getpid()
	tid := int64(281)
	key := MakeRouteKey("telegram", -100, &tid)

	makeHolder := func(build, target string) (*Routes, *Stub) {
		r := NewRoutes()
		holder := &Stub{ConnID: 1, CLI: "agy", PID: pid, CWD: "/old/plugin", Build: build}
		holder.SetUpgradeTargetBuild(target)
		if _, ok := r.Claim(key, holder); !ok {
			t.Fatal("setup: initial claim failed")
		}
		return r, holder
	}

	t.Run("no upgrade hint refuses changed-CWD transfer", func(t *testing.T) {
		r, _ := makeHolder("v0.5.0", "")
		if got := r.FindByUpgradeSession(&Stub{CLI: "agy", PID: pid, Build: "v0.5.1"}); got != nil {
			t.Fatalf("expected nil without upgrade hint, got %+v", got)
		}
		cand := &Stub{ConnID: 2, CLI: "agy", PID: pid, CWD: "/new/workspace", Build: "v0.5.1"}
		if _, ok := r.Claim(key, cand); ok {
			t.Fatal("expected collision when broker never authorized an upgrade")
		}
	})

	t.Run("wrong target build, same build, empty build, mismatched cli/pid fail closed", func(t *testing.T) {
		r, holder := makeHolder("v0.5.0", "v0.5.1")
		cases := []struct {
			name  string
			cli   string
			pid   int
			build string
		}{
			{"wrong target build", "agy", pid, "v0.5.2"},
			{"same build", "agy", pid, "v0.5.0"},
			{"empty build", "agy", pid, ""},
			{"different cli", "claude", pid, "v0.5.1"},
			{"different pid", "agy", pid + 99999, "v0.5.1"},
			{"missing cli", "", pid, "v0.5.1"},
			{"non-positive pid", "agy", 0, "v0.5.1"},
		}
		for _, tc := range cases {
			if got := r.FindByUpgradeSession(&Stub{CLI: tc.cli, PID: tc.pid, Build: tc.build}); got != nil {
				t.Fatalf("%s: expected nil, got %+v", tc.name, got)
			}
			cand := &Stub{ConnID: 2, CLI: tc.cli, PID: tc.pid, CWD: "/new/workspace", Build: tc.build}
			if sameUpgradeSession(holder, cand) {
				t.Fatalf("%s: sameUpgradeSession returned true", tc.name)
			}
		}
	})

	t.Run("authorized upgrade target transfers in Routes.Claim and is directional", func(t *testing.T) {
		r, holder := makeHolder("v0.5.0", "v0.5.1")
		upgraded := &Stub{ConnID: 2, CLI: "agy", PID: pid, CWD: "/new/workspace", Build: "v0.5.1"}
		if got := r.FindByUpgradeSession(&Stub{CLI: "agy", PID: pid, Build: "v0.5.1"}); got != holder {
			t.Fatalf("FindByUpgradeSession = %+v, want holder", got)
		}
		if sameUpgradeSession(upgraded, holder) {
			t.Fatal("sameUpgradeSession must be directional: old build must not displace upgraded stub")
		}
		got, ok := r.Claim(key, upgraded)
		if !ok || got != upgraded {
			t.Fatalf("Routes.Claim transfer failed: ok=%v got=%+v", ok, got)
		}
	})
}

// A session that doesn't read holds up its own notice only.
func TestAnUpgradeNoticeWaitsForNoOtherSession(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	b := newUpgradeTestBroker(t)
	stuckPeer, stuck := net.Pipe()
	defer stuckPeer.Close()
	stuckConn := &writeSignal{Conn: stuck, writing: make(chan struct{})}
	stuckDone := make(chan struct{})
	go func() {
		defer close(stuckDone)
		b.sendUpgradeNotice(&Stub{CLI: "claude", PID: 41, CWD: "/stuck", ConnID: 1, Conn: ipc.NewConn(stuckConn)}, "new")
	}()
	<-stuckConn.writing

	peer, side := net.Pipe()
	defer peer.Close()
	go b.sendUpgradeNotice(&Stub{CLI: "claude", PID: 42, CWD: "/other", ConnID: 2, Conn: ipc.NewConn(side)}, "new")
	_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := ipc.NewConn(peer).ReadFrame(); err != nil {
		t.Fatalf("the other session got no notice: %v", err)
	}
	_ = stuckPeer.Close()
	<-stuckDone
}

// Two connections of one session get one notice between them, and a notice that
// didn't go out is sent on the next occasion, after a broker restart too.
func TestTwoConnectionsOfASessionGetOneUpgradeNotice(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	b := newUpgradeTestBroker(t)
	stub := func(conn net.Conn, id uint64) *Stub {
		return &Stub{CLI: "claude", PID: 41, CWD: "/project", ConnID: id, Conn: ipc.NewConn(conn)}
	}
	firstPeer, first := net.Pipe()
	firstConn := &writeSignal{Conn: first, writing: make(chan struct{})}
	firstDone := make(chan struct{})
	go func() { defer close(firstDone); b.sendUpgradeNotice(stub(firstConn, 1), "new") }()
	<-firstConn.writing

	secondPeer, second := net.Pipe()
	defer secondPeer.Close()
	secondConn := &writeSignal{Conn: second, writing: make(chan struct{})}
	secondDone := make(chan struct{})
	go func() { defer close(secondDone); b.sendUpgradeNotice(stub(secondConn, 2), "new") }()
	select {
	case <-secondDone:
	case <-secondConn.writing:
		t.Error("the second connection gets the notice too")
	}
	_ = secondPeer.Close()
	<-secondDone
	b.upgrades.mu.Lock()
	err := b.upgrades.saveNotices() // as another session's notice does meanwhile
	b.upgrades.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	_ = firstPeer.Close() // the notice didn't arrive
	<-firstDone

	peer, side := net.Pipe()
	defer peer.Close()
	go newUpgradeTestBroker(t).sendUpgradeNotice(stub(side, 3), "new")
	_ = peer.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := ipc.NewConn(peer).ReadFrame(); err != nil {
		t.Fatalf("no notice after the failed one: %v", err)
	}
}

type writeSignal struct {
	net.Conn
	once    sync.Once
	writing chan struct{}
}

func (c *writeSignal) Write(p []byte) (int, error) {
	c.once.Do(func() { close(c.writing) })
	return c.Conn.Write(p)
}
