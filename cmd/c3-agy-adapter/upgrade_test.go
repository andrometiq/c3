package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net"
	"os"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestUpgradeToolContract(t *testing.T) {
	a := newAdapter()
	srv := a.buildMCPServer()
	ct, st := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = srv.Run(ctx, st) }()

	client := mcp.NewClient(&mcp.Implementation{Name: "test-client", Version: "0.0.0"}, nil)
	sess, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	list, err := sess.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(list.Tools)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	gotToolHash := hex.EncodeToString(sum[:])
	if gotToolHash != upgradeToolContract {
		contractSum := sha256.Sum256([]byte(upgradeContractEpoch + ":" + gotToolHash))
		t.Fatalf("agy tool contract changed: toolHash=%s contractMarker=C3_MCP_CONTRACT_V1:%s:",
			gotToolHash, hex.EncodeToString(contractSum[:]))
	}
	wantContractSum := sha256.Sum256([]byte(upgradeContractEpoch + ":" + upgradeToolContract))
	if got := upgradeContract(); got != hex.EncodeToString(wantContractSum[:]) {
		t.Fatalf("upgradeContract()=%s, want %s", got, hex.EncodeToString(wantContractSum[:]))
	}
}

func TestUpgradeResumeRoundTrip_PreservesPushEndpointAndRoutes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	a := newAdapter()
	a.upgrade.wire = &upgradeTransport{
		state: mcp.ServerSessionState{
			InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
			InitializedParams: &mcp.InitializedParams{},
		},
	}
	tid := int64(42)
	route := ipc.RouteRef{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "dev", Group: "main"}
	a.SetRouteState([]ipc.RouteRef{route}, &route)
	a.rememberAttach(ipc.AttachReq{Op: ipc.OpAttach, CWD: "/work", TopicID: &tid, Group: "main"})
	a.push = pushEndpoint{
		lsAddress:      "127.0.0.1:46323",
		csrfToken:      "csrf-secret-xyz",
		conversationID: "conv-upgrade-1",
		appDataDir:     "/tmp/agy-app",
		agentAPIExe:    "/tmp/agentapi",
	}
	a.convID = "conv-upgrade-1"
	a.transcriptPath = "/tmp/transcript.jsonl"
	a.preInvHookSeen.Store(true)

	a.upgrade.read = func(path string) (buildidentity.Installed, error) {
		return buildidentity.Installed{Path: path, Build: "next-build", Contract: upgradeContract()}, nil
	}

	var execPath string
	var execArgs, execEnv []string
	a.upgrade.exec = func(path string, args, env []string) error {
		execPath, execArgs, execEnv = path, args, env
		return nil
	}

	if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/usr/local/bin/c3-agy-adapter", Build: "next-build"}); reason != "" {
		t.Fatalf("tryUpgrade refused: %s", reason)
	}
	if execPath != "/usr/local/bin/c3-agy-adapter" || len(execArgs) == 0 || execArgs[len(execArgs)-1] != "--mcp-resume" {
		t.Fatalf("unexpected exec invocation: path=%q args=%v", execPath, execArgs)
	}

	var encoded string
	for _, kv := range execEnv {
		if v, ok := strings.CutPrefix(kv, upgradeResumeEnv+"="); ok {
			encoded = v
		}
	}
	if encoded == "" {
		t.Fatal("missing C3_MCP_RESUME_STATE in exec env")
	}

	// Restore into a fresh adapter and verify push endpoint + routes survived intact.
	t.Setenv(upgradeResumeEnv, encoded)
	resumed := newAdapter()
	opts, err := resumed.restoreUpgrade([]string{"--mcp-resume"})
	if err != nil {
		t.Fatalf("restoreUpgrade err = %v", err)
	}
	if opts == nil || opts.State == nil || opts.State.InitializeParams == nil {
		t.Fatalf("expected restored MCP state, got %+v", opts)
	}
	if !resumed.pushArmed() {
		t.Fatal("expected live push to remain armed across self-exec upgrade")
	}
	ep, ok := resumed.pushSnapshot()
	if !ok || ep.lsAddress != "127.0.0.1:46323" || ep.csrfToken != "csrf-secret-xyz" || ep.conversationID != "conv-upgrade-1" {
		t.Fatalf("unexpected restored push endpoint: %+v", ep)
	}
	if !resumed.preInvHookSeen.Load() {
		t.Fatal("expected preInvHookSeen preserved")
	}
	if resumed.CurrentTopicName() == "" {
		t.Fatal("expected attached topic preserved")
	}
}

func TestUpgradeResumeRoundTrip_RegisterNudgePendingAndGuidance(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	runRoundTrip := func(t *testing.T, armed bool, nudge bool, guidance string) *adapter {
		t.Helper()
		a := newAdapter()
		a.upgrade.wire = &upgradeTransport{
			state: mcp.ServerSessionState{
				InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
				InitializedParams: &mcp.InitializedParams{},
			},
		}
		a.convID = "conv-nudge-1"
		a.initGuidanceChannel = guidance
		if armed {
			a.push = pushEndpoint{
				lsAddress:      "127.0.0.1:46323",
				csrfToken:      "csrf-tok",
				conversationID: "conv-nudge-1",
				agentAPIExe:    "/tmp/agentapi",
			}
		}
		a.registerNudgePending.Store(nudge)
		a.upgrade.read = func(path string) (buildidentity.Installed, error) {
			return buildidentity.Installed{Path: path, Build: "next-build", Contract: upgradeContract()}, nil
		}
		var execEnv []string
		a.upgrade.exec = func(_ string, _ []string, env []string) error {
			execEnv = env
			return nil
		}
		if reason := a.tryUpgrade(&ipc.UpgradeHint{Path: "/usr/local/bin/c3-agy-adapter", Build: "next-build"}); reason != "" {
			t.Fatalf("tryUpgrade refused: %s", reason)
		}
		var encoded string
		for _, kv := range execEnv {
			if v, ok := strings.CutPrefix(kv, upgradeResumeEnv+"="); ok {
				encoded = v
			}
		}
		t.Setenv(upgradeResumeEnv, encoded)
		resumed := newAdapter()
		if _, err := resumed.restoreUpgrade([]string{"--mcp-resume"}); err != nil {
			t.Fatalf("restoreUpgrade err = %v", err)
		}
		return resumed
	}

	// Unarmed + nudge pending -> preserved across self-exec, along with Guidance
	// even after buildMCPServer() runs with empty helloAck.Capabilities.
	resumed := runRoundTrip(t, false, true, "telegram")
	if !resumed.registerNudgePending.Load() {
		t.Fatal("expected registerNudgePending preserved when unarmed")
	}
	_ = resumed.buildMCPServer()
	resumed.RouteMu.Lock()
	gotGuidance := resumed.initGuidanceChannel
	resumed.RouteMu.Unlock()
	if gotGuidance != "telegram" {
		t.Fatalf("initGuidanceChannel after buildMCPServer = %q, want telegram", gotGuidance)
	}

	// Armed + nudge pending -> cleared because live push is already armed.
	resumedArmed := runRoundTrip(t, true, true, "web")
	if resumedArmed.registerNudgePending.Load() {
		t.Fatal("expected registerNudgePending NOT restored when push is already armed")
	}

	// Foreign conversation -> registerNudgePending must NOT be restored.
	if runtime.GOOS == "linux" {
		prevRoot := procRoot
		procRoot = t.TempDir()
		t.Cleanup(func() { procRoot = prevRoot })
		fakeProc(t, procRoot, os.Getppid(), presenceDir+"conv-other-owner.lock")
		resumedForeign := runRoundTrip(t, false, true, "telegram")
		if resumedForeign.registerNudgePending.Load() {
			t.Fatal("expected registerNudgePending NOT restored when parent agy owns another conversation")
		}
	}
}

func TestUpgradeDefersWhileInFlightWorkActive(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("self-exec is Unix-only")
	}
	makeReady := func() *adapter {
		a := newAdapter()
		a.upgrade.wire = &upgradeTransport{
			state: mcp.ServerSessionState{
				InitializeParams:  &mcp.InitializeParams{ProtocolVersion: "2025-03-26"},
				InitializedParams: &mcp.InitializedParams{},
			},
		}
		a.upgrade.read = func(path string) (buildidentity.Installed, error) {
			return buildidentity.Installed{Path: path, Build: "next", Contract: upgradeContract()}, nil
		}
		a.upgrade.exec = func(string, []string, []string) error { return nil }
		return a
	}
	hint := &ipc.UpgradeHint{Path: "/bin/c3-agy-adapter", Build: "next"}

	t.Run("defers on active negotiated delivery", func(t *testing.T) {
		a := makeReady()
		a.activeDeliveries = map[string]struct{}{"tok-1": {}}
		if reason := a.tryUpgrade(hint); !strings.Contains(reason, "negotiated delivery") {
			t.Fatalf("reason=%q, want negotiated delivery deferral", reason)
		}
	})

	t.Run("defers on pending ask", func(t *testing.T) {
		a := makeReady()
		a.askPending["ask-1"] = make(chan ipc.AskResultMsg, 1)
		if reason := a.tryUpgrade(hint); !strings.Contains(reason, "blocking ask") {
			t.Fatalf("reason=%q, want blocking ask deferral", reason)
		}
	})

	t.Run("defers on pending PreInvocation item", func(t *testing.T) {
		a := makeReady()
		a.enqueueUIItem("c1", "hi")
		if reason := a.tryUpgrade(hint); !strings.Contains(reason, "PreInvocation") {
			t.Fatalf("reason=%q, want PreInvocation deferral", reason)
		}
	})
}

func TestReplayLastAttach_RefreshesStaleCWD(t *testing.T) {
	wantCWD := t.TempDir()
	t.Setenv("C3_AGY_CWD", wantCWD)

	clientSide, serverSide := net.Pipe()
	defer clientSide.Close()
	defer serverSide.Close()

	a := newAdapter()
	a.conn = ipc.NewConn(clientSide)
	tid := int64(281)
	a.rememberAttach(ipc.AttachReq{
		Op:      ipc.OpAttach,
		CWD:     "/old/.gemini/config/plugins/c3",
		TopicID: &tid,
		Group:   "main",
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		a.replayLastAttach()
	}()

	raw, err := ipc.NewConn(serverSide).ReadFrame()
	if err != nil {
		t.Fatalf("read replayed attach: %v", err)
	}
	<-done

	var got ipc.AttachReq
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal attach: %v", err)
	}
	if !got.Replay || got.CWD != wantCWD {
		t.Fatalf("replayed attach = {Replay:%v CWD:%q}, want {Replay:true CWD:%q}", got.Replay, got.CWD, wantCWD)
	}
	if got.TopicID == nil || *got.TopicID != tid {
		t.Fatalf("replayed TopicID = %v, want %d", got.TopicID, tid)
	}
}
