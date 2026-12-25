package broker

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/machine"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/sessionhandoff"
)

func ago(d time.Duration) time.Time { return time.Now().Add(-d - time.Second) }

var exampleReset = time.Now().Add(50 * time.Hour)

func exampleCard() statusCard {
	return statusCard{Topic: "shop", IsInT3: true, HeldSince: time.Now(), Queue: "2 queued (oldest <1m)", Delivery: "Live delivery available", Trouble: []string{"No trash"}, C3: "0.6.0", C3Build: "def", C3Since: ago(2 * time.Hour), AdapterBuild: "abc",
		Agent: &ipc.AgentStatus{Title: "Example <topic>", Version: "3.4.1", T3Version: "0.1.17", Agent: "Claude", Model: "claude-opus-5-6", Effort: "medium", Mode: "auto", State: "working", Since: ago(2 * time.Minute),
			Folder: "/work/shop", PullRequest: "#12 open", ContextUsed: 137_100, ContextSize: 400_000, CacheUntil: time.Now().Add(42*time.Minute - time.Second),
			Limits: []ipc.UsageLimit{{Label: "Weekly", Percent: 71, ResetsAt: exampleReset}, {Label: "5h", Percent: 93}}, LimitsAt: ago(3 * time.Hour), IsWorkKnown: true,
			Work: []ipc.AgentWork{{Title: "Run the tests", IsCommand: true, Since: ago(40 * time.Minute)}, {Title: "Review the splitter", Agent: "Antigravity", Model: "Neon", InT3: true, Since: ago(4 * time.Minute)}, {Title: "Deploy?", NeedsUser: true}}},
		Git: machine.Git{Branch: "main", Changed: 3, Ahead: 1},
		Machine: machine.State{Host: "box", Disks: []machine.Disk{{Path: "/work", Free: 120 << 30, UsedPercent: 74}, {Path: "/", Free: 5 << 29, UsedPercent: 95}},
			MemoryUsed: 9 << 30, MemoryTotal: 16 << 30, SwapUsed: 1 << 30, SwapTotal: 8 << 30, IsCPUKnown: true, CPU: 26, Load: []float64{2.1, 9, 12.4}, Cores: 8, IsOnBattery: true, Battery: 41}}
}

func TestStatusLayout(t *testing.T) {
	want := `### 🟢 Working · 2m

📁 shop · ` + "`main`" + ` · 3 changed

- 📨 2 queued (oldest ‹1m)
- ⚠️ No trash

CODE
Context ██░░░░  34%  137k/400k
Weekly  ████░░  71%  3h ago
5h      ██████  93%! 3h ago
Disk    ████░░  74%  120 GB free
Disk /  ██████  95%! 2.5 GB free
Memory  ███░░░  56%  7 GB free
CPU     ██░░░░  26%  2.1 9.0 12
CODE

🔔 **Needs you** · **Deploy?** · Claude

<details><summary>3 running</summary>

- **Review the splitter** · Antigravity in T3, Neon · 4m
- **Run the tests** · script · 40m

</details>

<details><summary>More · C3 0.6.0 · T3 0.1.17 · Claude 3.4.1</summary>

**Agent**
- Claude through T3 · Opus 5.6 · medium · asks first (Auto)
- Title: Example ‹topic›
- Cache: 42m left
- Weekly: resets RESET

**Chat**
- shop · since NOW
- 2 queued (oldest ‹1m)
- Live delivery available

**Project**
- ` + "`/work/shop`" + `
- Commits: 1 to push
- Pull request: #12 open

**Computer**
- box
- Memory: 9 of 16 GB
- Swap: 1 of 8 GB
- Load: 2.1 (1 min) · 9.0 (5 min) · 12.4 (15 min), on 8 cores
- Battery: 41%

**C3**
- Up 2h
- Build: def
- Build in the session: abc

</details>`
	want = strings.NewReplacer("NOW", time.Now().Format("15:04"), "CODE", "```", "RESET", exampleReset.Format("Mon 15:04")).Replace(want)
	if got := layoutStatus(exampleCard(), true); got != want {
		t.Errorf("the card is\n%s", got)
	}
	plain := layoutStatus(exampleCard(), false)
	if strings.ContainsAny(plain, "|<") || !strings.Contains(plain, "**3 running**\n- **Review the splitter** · Antigravity in T3") || !strings.Contains(plain, "Claude 3.4.1**\n**Agent**\n- Claude through T3 · Opus") {
		t.Errorf("without folds:\n%s", plain)
	}
}

func TestStatusLeavesOutWhatIsNotKnown(t *testing.T) {
	card := statusCard{Topic: "shop", Queue: "0 queued", C3: "dev", C3Since: ago(time.Minute), Agent: &ipc.AgentStatus{Agent: "Antigravity"}}
	if got := layoutStatus(card, false); got != "### ⚪ Attached\n\n**More · C3 dev**\n**Agent**\n- Antigravity\n\n**Chat**\n- shop\n- 0 queued\n\n**C3**\n- Up 1m" {
		t.Errorf("knowing nothing:\n%s", got)
	}
	card.Agent.ContextUsed, card.Agent.IsWorkKnown = 137_100, true
	if got := layoutStatus(card, false); !strings.Contains(got, "\n- Context: 137k used\n") || strings.ContainsAny(got, "█░%") || !strings.Contains(got, "\n- Nothing runs beside") {
		t.Errorf("without the window's size:\n%s", got)
	}
	card.Agent.Work = slices.Repeat([]ipc.AgentWork{{Title: "one more"}}, 13)
	if got := layoutStatus(card, false); strings.Count(got, "one more") != 10 || !strings.Contains(got, "\n- and 3 more\n") || !strings.Contains(got, "13 running") {
		t.Errorf("with 13 at work:\n%s", got)
	}
}

func TestStatusSaysWhenMessagesDoNotArrive(t *testing.T) {
	card := exampleCard()
	card.Delivery = "Live delivery unavailable; messages are held"
	if got := layoutStatus(card, true); !strings.Contains(got, "\n- ⚠️ Live delivery unavailable; messages are held\n") {
		t.Errorf("not at a glance:\n%s", got)
	}
}

func TestStatusKeepsWhatWasReadWhileAnotherPartWasSlow(t *testing.T) {
	over, stop := context.WithCancel(t.Context())
	stop()
	for range 100 {
		done := make(chan int, 1)
		done <- 1
		if inTime(over, done) != 1 {
			t.Fatal("dropped, though it was there")
		}
	}
	if inTime(over, make(chan int)) != 0 {
		t.Fatal("something out of nothing")
	}
}

func TestStatusWithoutAnAgentIsC3sOwnLines(t *testing.T) {
	card := statusCard{Line: "📊 Broker up (pid 1). Active queues:\n• a [b](c) — 1\n• d — 2\n0 attached · 0 idle"}
	if got, want := layoutStatus(card, false), "📊 Broker up (pid 1). Active queues:\n\n- a (b)(c) — 1\n- d — 2\n\n0 attached · 0 idle\n\n"; !strings.HasPrefix(got, want) {
		t.Errorf("got %q", got)
	}
}

func TestStatusHidesSecretsAndShortens(t *testing.T) {
	long := strings.Repeat("a", 20) + "7" + strings.Repeat("b", 20)
	for text, secret := range map[string]string{
		"DBPASS=hunter2 ./x": "hunter2", "my pass: hunter2": "hunter2",
		"deploy with API_KEY=hunter2 now": "hunter2", `run --token hunter2`: "hunter2", `{"password": "hunter2"}`: "hunter2", "curl https://me:hunter2@example.com/x": "hunter2",
		"Authorization: Bearer hunter2hunter2": "hunter2hunter2", "use ghp_" + "abcdefgh12345678": "abcdefgh", "bot 1234567:" + strings.Repeat("Ab-", 12): "Ab-Ab-",
		"a hash " + long: long, "C3's own key is plain words": "plain words",
		"DB_PASS=hunter2 make": "hunter2", "run with PGPASS=hunter2": "hunter2", "pwd=hunter2": "hunter2", `{"pass":"hunter2"}`: "hunter2", "mysql --pass hunter2": "hunter2", "gpg --passphrase hunter2": "hunter2", "passphrase: correct hunter2 battery": "hunter2",
		"curl -u me:hunter2 example.com": "hunter2", "curl -ume:hunter2 x": "hunter2", `curl --user "me:my hunter2" x`: "hunter2", "sshpass -p hunter2 ssh x": "hunter2",
		"open https://example.com/back?code=hunter2&x=1": "hunter2", "open https://example.com/back?x=1&state=hunter2": "hunter2", "SIGNING_KEY=hunter2": "hunter2"} {
		if got := clean(text, 200, []string{"plain words"}); strings.Contains(got, secret) || !strings.Contains(got, hiddenSecret) {
			t.Errorf("%q became %q", text, got)
		}
	}
	for _, text := range []string{"Fix the token refresh", "Review feature/ABC-1234-add-status-to-the-card", "Look at 01234567-89ab-4cde-8f01-23456789abcd", "~/projects/shop-2026-12-25",
		"All tests passed: 12 of 12", "Bypass: allow it", "Compass: north", "Follow-up: fix the bypass", "Fix the passphrase prompt", "Which key: left or right", "sort -u a b", "Read the exit code=1 case"} {
		if got := clean(text, 200, nil); got != text {
			t.Errorf("%q became %q", text, got)
		}
	}
	if got := clean("one\n two\u202e "+strings.Repeat("é", 50), 12, nil); got != "one two ééé…" {
		t.Errorf("cut to %q", got)
	}
	// The cut comes after the hiding, or it would leave the start of a key that is then no longer known as one.
	if got := clean("the key plain words", 12, []string{"plain words"}); strings.Contains(got, "plai") {
		t.Errorf("a cut key shows: %q", got)
	}
}

// Telegram makes a link of an address, a name and a command also without markdown.
func TestStatusTitlesLinkNothing(t *testing.T) {
	for text, want := range map[string]string{
		"See https://example.com/a": "See https://~example.~com/~a", "Ask @someone": "Ask @~someone", "Run /drain #now": "Run /~drain #~now", "PR #12": "PR #12", "me@example.com": "me@~example.~com", "Fix README.md": "Fix README.~md",
		"at 10.0.0.1": "at 10.0.0.~1", "3.4.1": "3.4.1", "1 / 2 at 3.5%. Then": "1 / 2 at 3.5%. Then",
	} {
		if got := strings.ReplaceAll(inText(text), "\u200b", "~"); got != want {
			t.Errorf("%q became %q, want %q", text, got, want)
		}
	}
}

func TestStatusCardIsCleaned(t *testing.T) {
	card := exampleCard()
	const bad = "x\npassword=hunter2"
	agent := card.Agent
	agent.Title, agent.Model, agent.Mode, agent.Effort, agent.PullRequest, agent.Folder, agent.Cost = bad, bad, bad, bad, bad, bad, bad
	agent.Limits = []ipc.UsageLimit{{Label: bad}, {Label: "Over", Percent: 88, ResetsAt: ago(time.Hour)}}
	agent.Work[0].Title, agent.Work[0].Model, card.Git.Branch = bad, bad, bad
	got := layoutStatus(card.cleaned(), true)
	if strings.Contains(got, "hunter2") || strings.Contains(got, "Over") {
		t.Errorf("a secret, or a limit from before its reset:\n%s", got)
	}
}

// claimFor attaches a session to the test topic.
func claimFor(t *testing.T, b *Broker, stub *Stub) {
	t.Helper()
	stub.PID, stub.ConnID, stub.Conn = os.Getpid(), 77, struct{}{}
	if _, isClaimed := b.Routes.Claim(t3TestTopic, stub); !isClaimed {
		t.Fatal("not claimed")
	}
}

func TestStatusOfAT3Topic(t *testing.T) {
	b, ch := t3Broker(t)
	claimFor(t, b, &Stub{CLI: "t3", Thread: "thread:1", CWD: t.TempDir()})
	answer := ipc.T3Answer{Status: exampleCard().Agent}
	answer.Status.Work[0].Title = "Deploy with TOKEN=hunter2"
	asked := make(chan ipc.T3Request, 9)
	standInRun(t, b, func(request ipc.T3Request) ipc.T3Answer { asked <- request; return answer })
	sent := saysT3(t, b, ch, "/status")
	if !strings.HasPrefix(sent.Text, "### 🟢 Working · 2m\n") || !strings.Contains(sent.Text, "**3 running**") || !strings.Contains(sent.Text, "- Claude through T3 · Opus 5.6 · medium") || sent.Markup != c3types.MarkupMarkdown || !sent.DisableLinkPreview {
		t.Errorf("sent %+v", sent)
	}
	if strings.Contains(sent.Text, "hunter2") || !strings.Contains(sent.Text, "Deploy with TOKEN="+hiddenSecret) {
		t.Errorf("a secret went out:\n%s", sent.Text)
	}
	plain := *ch.caps
	ch.caps.RichTables, ch.caps.MaxRichChars, ch.caps.MaxRichBlocks, ch.caps.MaxRichColumns = true, 32768, 500, 20
	if sent := saysT3(t, b, ch, "/status"); !strings.HasPrefix(sent.Text, "### 🟢 Working · 2m\n") || !strings.Contains(sent.Text, "</summary>\n\n**Agent**\n- Claude through T3") || !capability.FitsRich(*ch.caps, sent) {
		t.Errorf("where the channel folds: %+v", sent)
	}
	*ch.caps = plain
	<-asked
	if request := <-asked; request.Action != ipc.T3Status || request.ThreadID != "thread:1" || len(asked) != 0 {
		t.Errorf("asked T3 for %+v and %d more", request, len(asked))
	}
	answer = ipc.T3Answer{Err: "C3's adapter for T3 is older than its broker"}
	if sent := saysT3(t, b, ch, "/status"); !strings.HasPrefix(sent.Text, "📊 ") || !strings.Contains(sent.Text, "T3 Code attached") || !strings.Contains(sent.Text, "couldn't be read from T3") || strings.Contains(sent.Text, "older") {
		t.Errorf("T3 refused, and the card is\n%s", sent.Text)
	}
}

func TestStatusLetsGoOfADeadSession(t *testing.T) {
	b, _ := t3Broker(t)
	if _, isClaimed := b.Routes.Claim(t3TestTopic, &Stub{CLI: "claude", ConnID: 2}); !isClaimed {
		t.Fatal("not claimed")
	}
	card := b.statusCardFor(t3TestTopic)
	if _, isHeld := b.Routes.Holder(t3TestTopic); isHeld || card.Agent != nil || !strings.Contains(card.Line, "nothing attached") {
		t.Errorf("held %v: %q, %+v", isHeld, card.Line, card.Agent)
	}
}

// An upload, or a pause that Telegram asks for, holds the topic's worker, and the queue is read there.
func TestStatusDoesNotWaitForTheTopicsWorker(t *testing.T) {
	b, ch := t3Broker(t)
	claimFor(t, b, &Stub{CLI: "t3", Thread: "thread:1"})
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Status: exampleCard().Agent} })
	other := MakeRouteKey("telegram", guestTestGroup, ptrI64Val(282))
	for _, key := range []RouteKey{t3TestTopic, other} {
		if err := b.Queue.Append(queueRouteKey(key), inboundOn(key.ChatID, &key.TopicID, 1, "held")); err != nil {
			t.Fatal(err)
		}
	}
	held := &statusRewriteChannel{fakeChannel: ch, path: filepath.Join(t.TempDir(), "x"), entered: make(chan struct{}), release: make(chan struct{})}
	if err := os.WriteFile(held.path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	b.chMu.Lock()
	b.channels["telegram"] = &channelRegistration{Channel: held}
	b.chMu.Unlock()
	defer close(held.release)
	b.Workers.Submit(t3TestTopic, Job{Kind: JobOutbound, Outbound: &OutboundJob{Tool: "reply", Args: map[string]any{"text": "pause"}, ResultCh: make(chan OutboundResult, 1)}})
	<-held.entered

	began := time.Now()
	text := layoutStatus(b.statusCardFor(t3TestTopic), true)
	if took := time.Since(began); took > statusWithin+500*time.Millisecond {
		t.Errorf("it took %v", took)
	}
	for _, want := range []string{"### 🟢 Working · 2m\n", " · Opus 5.6 · ", "\n- Live delivery"} {
		if !strings.Contains(text, want) {
			t.Errorf("%q isn't in", want)
		}
	}
	if strings.Contains(text, "📨") || t.Failed() {
		t.Errorf("the card is\n%s", text)
	}
	began = time.Now()
	line := b.statusCardFor(RouteKey{Channel: "telegram", ChatID: guestTestOwner}).Line
	if took := time.Since(began); took > statusWithin+500*time.Millisecond || !strings.Contains(line, "topic-282 — 1") || !strings.Contains(line, "queue count unavailable") {
		t.Errorf("of all topics, after %v:\n%s", took, line)
	}
}

func TestStatusDoesNotWaitForT3(t *testing.T) {
	b, ch := t3Broker(t)
	claimFor(t, b, &Stub{CLI: "t3", Thread: "thread:1"})
	isOver := make(chan struct{})
	defer close(isOver)
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer { <-isOver; return ipc.T3Answer{} })
	began := time.Now()
	sent := saysT3(t, b, ch, "/status")
	if took := time.Since(began); took > statusWithin+500*time.Millisecond || !strings.HasPrefix(sent.Text, "📊 ") || !strings.Contains(sent.Text, "couldn't be read") {
		t.Errorf("after %v:\n%s", took, sent.Text)
	}
	if runtime.GOOS == "linux" && !strings.Contains(sent.Text, "CPU ") {
		t.Errorf("the computer is missing:\n%s", sent.Text)
	}
}

func TestStatusInAGuestChatGoesToTheOwner(t *testing.T) {
	b, ch := t3Broker(t)
	b.mutateMappings(func(mf *mappings.MappingsFile) {
		mf.AddGuestGroup(guestTestGroup)
		groups := mf.Channels["telegram"].Groups
		for name, group := range groups {
			if group.ChatID == guestTestGroup {
				delete(groups, name)
				groups["a [b](c) group"] = group
			}
		}
	})
	claimFor(t, b, &Stub{CLI: "t3", Thread: "thread:1"})
	standInRun(t, b, func(ipc.T3Request) ipc.T3Answer { return ipc.T3Answer{Status: exampleCard().Agent} })
	sent := saysT3(t, b, ch, "/status")
	if sent.ChatID != guestTestOwner || sent.TopicID != nil || !strings.HasPrefix(sent.Text, "About guest group a (b)(c) group") || !strings.Contains(sent.Text, "3 running") {
		t.Errorf("sent %+v", sent)
	}
	settleNotice(t, b, t3TestTopic)
	for _, reply := range ch.sendRepliesSnapshot() {
		if reply.ChatID == guestTestGroup {
			t.Errorf("the guests read %q", reply.Text)
		}
	}
}

// The way from the topic to the record: the session's id, the hook's note, then the card.
func TestStatusOfADirectSession(t *testing.T) {
	b, ch := t3Broker(t)
	stub := &Stub{CLI: "claude", CWD: t.TempDir()}
	stub.SetStableSessionID("session-1")
	claimFor(t, b, stub)
	if sent := saysT3(t, b, ch, "/status"); !strings.Contains(sent.Text, "\n- Claude Code") || !strings.Contains(sent.Text, "\n- 0 queued") {
		t.Errorf("without a record:\n%s", sent.Text)
	}
	path := filepath.Join(t.TempDir(), "record.jsonl")
	if err := os.WriteFile(path, []byte(`{"type":"ai-title","aiTitle":"Fix the invoices"}
{"type":"permission-mode","permissionMode":"auto"}
{"type":"assistant","timestamp":"2026-03-01T10:00:00Z","cwd":"/work/shop","effort":"high","message":{"model":"claude-x","stop_reason":"end_turn","usage":{"input_tokens":137100}}}
`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := sessionhandoff.Write("session-1", sessionhandoff.Entry{StableSessionID: "session-1", TranscriptPath: path, UnixNano: 1}); err != nil {
		t.Fatal(err)
	}
	id := buildidentity.ID
	t.Cleanup(func() { buildidentity.ID = id })
	buildidentity.ID = "v0.5.2-163-gabcdef12"
	sent := saysT3(t, b, ch, "/status")
	for _, want := range []string{"More · C3 v0.5.2-163", "\n- Build: v0.5.2-163-gabcdef12\n", "\n- Title: Fix the invoices\n", " · claude-x · high · asks first (Auto)\n", "`/work/shop`", "\n- Context: 137k used\n"} {
		if !strings.Contains(sent.Text, want) {
			t.Errorf("%q isn't in\n%s", want, sent.Text)
		}
	}
	b.Perms.mu.Lock()
	b.Perms.m["p1"] = &pendingPerm{owner: stub, createdAt: ago(3 * time.Minute)}
	b.Perms.m["p2"] = &pendingPerm{owner: &Stub{CLI: "claude", PID: 1}, createdAt: time.Now()}
	b.Perms.m["p3"] = &pendingPerm{owner: stub, createdAt: time.Now(), settled: true}
	b.Perms.mu.Unlock()
	if sent := saysT3(t, b, ch, "/status"); !strings.Contains(sent.Text, "### 🔔 Waiting for your approval · 3m\n") {
		t.Errorf("with a prompt:\n%s", sent.Text)
	}
	if what, _ := b.openPrompt(stub, time.Now()); what != "" {
		t.Errorf("answered at the computer, and still %q", what)
	}
}

func TestStatusOfAnAutoModeApproval(t *testing.T) {
	f := newAutoFixture(t)
	t.Cleanup(f.b.Shutdown)
	f.owner.CWD = t.TempDir()
	received := ago(2 * time.Minute)
	hash, err := ipc.ToolInputHash(f.req.ToolInput)
	if err != nil {
		t.Fatal(err)
	}
	r, isNew, refusal := f.b.openAutoRequest(f.req, hash, &autoWaiter{}, received)
	if r == nil || !isNew {
		t.Fatalf("request not opened: %s", refusal)
	}
	// Another session's, already-answered, or expired requests do not count.
	dummy := func(owner *Stub, state autoState, deadline time.Time) *autoRequest {
		return &autoRequest{owner: owner, state: state, createdAt: time.Now(), deadline: deadline, changed: make(chan struct{}), cancel: func() {}}
	}
	f.b.auto.mu.Lock()
	f.b.auto.byKey[autoKey{inputHash: "other"}] = dummy(&Stub{CLI: "claude", PID: 1}, autoPending, time.Now().Add(time.Minute))
	f.b.auto.byKey[autoKey{inputHash: "approved"}] = dummy(f.owner, autoApproved, time.Now().Add(time.Minute))
	f.b.auto.byKey[autoKey{inputHash: "armed"}] = dummy(f.owner, autoArmed, time.Now().Add(time.Minute))
	f.b.auto.byKey[autoKey{inputHash: "expired"}] = dummy(f.owner, autoPending, ago(time.Second))
	f.b.auto.mu.Unlock()

	if text := layoutStatus(f.b.statusCardFor(f.route), false); !strings.Contains(text, "### 🔔 Waiting for your approval · 2m\n") {
		t.Errorf("with an open auto card:\n%s", text)
	}
	if what, _ := f.b.openPrompt(f.owner, time.Now()); what != "" {
		t.Errorf("answered at the computer, and still %q", what)
	}
	f.b.auto.mu.Lock()
	r.state = autoApproved
	f.b.auto.mu.Unlock()
	if what, _ := f.b.openPrompt(f.owner, time.Time{}); what != "" {
		t.Errorf("after approval tapped, still %q", what)
	}
}

func TestStatusBarsAtTheirEdges(t *testing.T) {
	want := "```\n…Code Weekly █████░  90%!\n…ude Code 5h █████░  89%\nBelow        ░░░░░░   0%\nAbove        ██████ 130%!\n```"
	if got := drawGauges([]gauge{{Name: "Claude Code Weekly", Percent: 89.6}, {Name: "Claude Code 5h", Percent: 89.4}, {Name: "Below", Percent: -5}, {Name: "Above", Percent: 130}}); got != want {
		t.Errorf("the bars are\n%s", got)
	}
}

func TestATagInABranchLeavesTheFoldsAlone(t *testing.T) {
	card := exampleCard()
	card.Git.Branch, card.Agent.Folder = "fix/</details>", "/work/<details>"
	card.Agent.Limits = append(card.Agent.Limits, ipc.UsageLimit{Label: "</details>", Percent: 5})
	if got := layoutStatus(card, true); !capability.FoldsClose(got) || strings.Count(got, "<details") != 2 {
		t.Errorf("the card is\n%s", got)
	}
}
