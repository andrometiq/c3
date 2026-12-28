package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/testutil"
)

// sandboxSetupEnv isolates a setup-flow test from the real machine: fresh
// HOME + XDG_CONFIG_HOME (mappings.json, stt.env) and a fresh
// XDG_RUNTIME_DIR (broker socket, pid file, flock) — the same isolation
// discipline the other setup tests use — plus fake broker-lifecycle seams so
// no real broker is ever stopped or spawned. Returns a counter of
// ensureBrokerUpFn calls.
func sandboxSetupEnv(t *testing.T) *int {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", home+"/.config")
	t.Setenv("XDG_RUNTIME_DIR", testutil.ShortTempDir(t))
	t.Setenv("C3_HOST_CLI", "claude")

	prevStop, prevEnsure := stopBrokerFn, ensureBrokerUpFn
	ensureCalls := 0
	stopBrokerFn = func() (bool, string) { return false, "" }
	ensureBrokerUpFn = func() { ensureCalls++ }
	t.Cleanup(func() { stopBrokerFn, ensureBrokerUpFn = prevStop, prevEnsure })

	prevShim := installClaudeShimFn
	installClaudeShimFn = func(args []string) error { return nil }
	t.Cleanup(func() { installClaudeShimFn = prevShim })

	return &ensureCalls
}

// writeTestMappings writes mf at the sandboxed default path and returns it.
func writeTestMappings(t *testing.T, mf *mappings.MappingsFile) string {
	t.Helper()
	mfPath, err := mappings.DefaultPath()
	if err != nil {
		t.Fatalf("mappings.DefaultPath: %v", err)
	}
	if err := writeMappingsFile(mfPath, mf); err != nil {
		t.Fatalf("writeMappingsFile: %v", err)
	}
	return mfPath
}

// TestRunSetupPair_HoldsSingletonLockDuringWindow — the F1 regression: the
// pairing "pause" only holds if setup owns the broker singleton flock for
// the whole window; otherwise an adapter-respawned broker re-reads the token
// and steals getUpdates (gate-dropping the code). While the poller is
// waiting, a simulated broker start (AcquireSingleton, the exact call
// runDaemon makes) must FAIL; after setup returns it must succeed again.
func TestRunSetupPair_HoldsSingletonLockDuringWindow(t *testing.T) {
	sandboxSetupEnv(t)

	// Config with a token so `setup pair` proceeds to the window.
	mf := skeletonMappings()
	applyBotToken(mf, "123:TESTTOKEN")
	writeTestMappings(t, mf)

	// Fake Bot API: first getUpdates returns nothing and signals the test;
	// later calls block until the test has asserted on the lock.
	firstPoll := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			close(firstPoll)
			fmt.Fprint(w, `{"ok":true,"result":[]}`)
			return
		}
		<-release
		fmt.Fprint(w, `{"ok":true,"result":[{"update_id":1,"message":{"text":"4242","from":{"id":777},"chat":{"id":777}}}]}`)
	}))
	defer srv.Close()
	t.Setenv("C3_TELEGRAM_API_URL", srv.URL)

	errCh := make(chan error, 1)
	go func() {
		errCh <- runSetupPair([]string{"dm", "--code", "4242", "--timeout-sec", "60"})
	}()

	select {
	case <-firstPoll:
	case <-time.After(10 * time.Second):
		t.Fatal("pairing window never polled the fake Bot API")
	}

	// The window is open — a broker must NOT be able to take the singleton
	// lock now (flock is per open-file-description, so this in-process probe
	// conflicts with setup's held lock exactly like a spawned broker would).
	pidFile, err := c3dir.PidFilePath()
	if err != nil {
		t.Fatalf("resolve broker pid file: %v", err)
	}
	if lock, err := c3dir.AcquireSingleton(pidFile); err == nil {
		lock.Release()
		t.Error("broker singleton lock was acquirable DURING the pairing window — a respawned broker would steal getUpdates")
	}

	close(release)
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("runSetupPair: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runSetupPair did not finish after the code arrived")
	}

	// After setup returns, the lock must be free for the restarted broker.
	lock, err := c3dir.AcquireSingleton(pidFile)
	if err != nil {
		t.Fatalf("singleton lock still held after setup returned: %v", err)
	}
	lock.Release()

	// And the pairing must have landed on disk.
	mfPath, _ := mappings.DefaultPath()
	got, err := mappings.Read(mfPath)
	if err != nil {
		t.Fatalf("re-read mappings: %v", err)
	}
	if !got.IsUserAllowed(777) {
		t.Error("paired user 777 not allowlisted after setup pair dm")
	}
}

// TestRunSetupInteractive_ErrorPathRestoresBroker — the F3 regression: an
// error return between the pre-pairing broker stop and the final restart
// (here: DM pairing failing all three attempts on a fatal token error) must
// still restore the broker via the deferred ensureBrokerUp, and must release
// the singleton flock.
func TestRunSetupInteractive_ErrorPathRestoresBroker(t *testing.T) {
	ensureCalls := sandboxSetupEnv(t)
	t.Setenv("C3_NO_PROMPT", "1")

	// Report a running broker so the flow takes the stop path.
	stopBrokerFn = func() (bool, string) { return true, "(fake broker stopped)" }

	// Fake Bot API: getMe succeeds (the existing token validates), but
	// getUpdates rejects the token — a FATAL pairing error, so each of the
	// three DM attempts fails immediately and the flow errors out mid-way.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			fmt.Fprint(w, `{"ok":true,"result":{"username":"my_test_bot"}}`)
			return
		}
		fmt.Fprint(w, `{"ok":false,"error_code":401,"description":"Unauthorized"}`)
	}))
	defer srv.Close()
	t.Setenv("C3_TELEGRAM_API_URL", srv.URL)

	mf := skeletonMappings()
	applyBotToken(mf, "123:TESTTOKEN")
	writeTestMappings(t, mf)

	// All interactive reads hit EOF (empty line → defaults): Continue? →
	// yes, keep existing token → yes, pairing arm prompt → start waiting.
	devnull, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatalf("open %s: %v", os.DevNull, err)
	}
	prevStdin := os.Stdin
	os.Stdin = devnull
	t.Cleanup(func() { os.Stdin = prevStdin; devnull.Close() })

	if err := runSetupInteractive(); err == nil {
		t.Fatal("runSetupInteractive = nil, want the DM-pairing failure error")
	}

	if *ensureCalls != 1 {
		t.Errorf("ensureBrokerUp called %d times after the error return, want 1 (broker must be restored)", *ensureCalls)
	}
	pidFile, err := c3dir.PidFilePath()
	if err != nil {
		t.Fatalf("resolve broker pid file: %v", err)
	}
	lock, lockErr := c3dir.AcquireSingleton(pidFile)
	if lockErr != nil {
		t.Fatalf("singleton lock still held after the error return: %v", lockErr)
	}
	lock.Release()
}

// legacyNoAllowlistMappings builds the F4 fixture: a pre-allowlist-schema
// config — dm_chat_id + a group recorded, NO allowlist key at all.
func legacyNoAllowlistMappings() *mappings.MappingsFile {
	mf := skeletonMappings()
	mf.Channels[telegramChannelName] = mappings.ChannelConfig{
		BotToken:     "123:TESTTOKEN",
		DMChatID:     777,
		DefaultGroup: "main",
		Groups:       map[string]mappings.GroupConfig{"main": {ChatID: -100200, Title: "Ops"}},
	}
	return mf
}

// TestRepairAllowlist_LegacyConfig — the F4 unit: a legacy config without
// allowlist entries gets them re-applied idempotently; an intact config is
// left alone.
func TestRepairAllowlist_LegacyConfig(t *testing.T) {
	mf := legacyNoAllowlistMappings()
	if !repairAllowlist(mf) {
		t.Fatal("repairAllowlist(legacy) = false, want true (entries were missing)")
	}
	if !mf.IsUserAllowed(777) {
		t.Error("dm user 777 not allowlisted after repair")
	}
	if !mf.IsGroupAllowed(-100200) {
		t.Error("group -100200 not allowlisted after repair")
	}
	if mf.Channels[telegramChannelName].MasterUserID != 777 {
		t.Error("master_user_id not backfilled by the DM repair")
	}
	if repairAllowlist(mf) {
		t.Error("second repairAllowlist = true, want false (idempotent)")
	}
	if got := len(mf.AllowlistOrEmpty().Users); got != 1 {
		t.Errorf("allowlist.users has %d entries after double repair, want 1", got)
	}
}

// The owner's own chat can stand among the groups, but it is none: setup never lets its id in as one, and still asks for a group.
func TestTheOwnersChatIsNoGroupForSetup(t *testing.T) {
	mf := legacyNoAllowlistMappings()
	telegram := mf.Channels[telegramChannelName]
	telegram.DefaultGroup, telegram.Groups = "private", map[string]mappings.GroupConfig{"private": {ChatID: 777}}
	mf.Channels[telegramChannelName] = telegram
	repairAllowlist(mf)
	if groups := mf.AllowlistOrEmpty().Groups; len(groups) != 0 || repairAllowlist(mf) {
		t.Errorf("allowlist.groups = %v", groups)
	}
	if got := deriveProgress(mf, ""); got.GroupChatID != 0 {
		t.Errorf("counts as the paired group: %+v", got)
	}
}

// TestRunSetupFinish_RepairsLegacyAllowlist — the F4 flow: `setup finish`
// (which BOTH setup paths run) must persist the repaired allowlist for a
// legacy config, so a config previously reported "already paired" stops
// being default-deny dead.
func TestRunSetupFinish_RepairsLegacyAllowlist(t *testing.T) {
	sandboxSetupEnv(t)
	mfPath := writeTestMappings(t, legacyNoAllowlistMappings())

	if err := runSetupFinish(nil); err != nil {
		t.Fatalf("runSetupFinish: %v", err)
	}

	got, err := mappings.Read(mfPath)
	if err != nil {
		t.Fatalf("re-read mappings: %v", err)
	}
	if !got.IsUserAllowed(777) {
		t.Error("legacy config: dm user 777 still not allowlisted after setup finish")
	}
	if !got.IsGroupAllowed(-100200) {
		t.Error("legacy config: group -100200 still not allowlisted after setup finish")
	}
}

// TestSetupHTTPErrors_RedactToken — the F6 regression: a transport-level
// error string embeds the full token-bearing request URL (*url.Error), and
// setup prints these errors. Every setup HTTP path must redact the token.
func TestSetupHTTPErrors_RedactToken(t *testing.T) {
	// Grab a URL, then close the server so every request fails at the
	// transport level with the URL embedded in the error.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	base := srv.URL
	srv.Close()

	const token = "123456:SECRETTOKENVALUE"

	if _, err := validateBotTokenAt(base, token); err == nil {
		t.Fatal("validateBotTokenAt(closed server) = nil, want transport error")
	} else {
		if strings.Contains(err.Error(), token) {
			t.Errorf("validateBotTokenAt error leaks the bot token: %v", err)
		}
		if !strings.Contains(err.Error(), "<redacted>") {
			t.Errorf("validateBotTokenAt error does not show the redaction marker (did the URL go missing entirely?): %v", err)
		}
	}

	p := newTestPoller(base, "1234", pairTargetDM)
	p.token = token
	if _, fatal, err := p.fetchPairUpdates(0); err == nil {
		t.Fatal("fetchPairUpdates(closed server) = nil, want transport error")
	} else {
		if fatal {
			t.Errorf("transport error reported as fatal; want transient")
		}
		if strings.Contains(err.Error(), token) {
			t.Errorf("fetchPairUpdates error leaks the bot token: %v", err)
		}
		if !strings.Contains(err.Error(), "<redacted>") {
			t.Errorf("fetchPairUpdates error does not show the redaction marker: %v", err)
		}
	}
}

// TestRedactToken — unit coverage for the helper itself.
func TestRedactToken(t *testing.T) {
	if got := redactToken(`Get "https://api.example.org/bot12:SECRET/getMe": dial refused`, "12:SECRET"); strings.Contains(got, "SECRET") {
		t.Errorf("redactToken left the token in place: %q", got)
	} else if !strings.Contains(got, "/bot<redacted>/") {
		t.Errorf("redactToken did not substitute the marker in the path segment: %q", got)
	}
	if got := redactToken("plain message", ""); got != "plain message" {
		t.Errorf("redactToken with empty token mutated the message: %q", got)
	}
}

// pairedWithOwner is a config that knows its owner, 42.
func pairedWithOwner(t *testing.T) *mappings.MappingsFile {
	t.Helper()
	mf := skeletonMappings()
	applyBotToken(mf, "123:TESTTOKEN")
	if err := applyDMPair(mf, 42); err != nil {
		t.Fatal(err)
	}
	return mf
}

func readTestMappings(t *testing.T) *mappings.MappingsFile {
	t.Helper()
	path, err := mappings.DefaultPath()
	if err != nil {
		t.Fatal(err)
	}
	mf, err := mappings.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	return mf
}

// serveCode is a bot whose inbox holds code, sent by a person in private.
func serveCode(t *testing.T, code string, from int64) {
	t.Helper()
	serveCodeIn(t, from, code, from)
}

func serveCodeIn(t *testing.T, chat int64, code string, from int64) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getMe") {
			fmt.Fprint(w, `{"ok":true,"result":{"id":1,"is_bot":true,"username":"test_bot"}}`)
			return
		}
		fmt.Fprintf(w, `{"ok":true,"result":[{"update_id":1,"message":{"text":%q,"from":{"id":%d},"chat":{"id":%d}}}]}`, code, from, chat)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("C3_TELEGRAM_API_URL", srv.URL)
}

// `setup pair dm` makes the owner, and any local agent can run it: once C3
// knows its owner, nobody else gets in without the owner's tap.
func TestSetupPairDMKeepsTheKnownOwner(t *testing.T) {
	for _, tc := range []struct {
		name  string
		from  int64
		args  []string
		isYes bool
	}{
		{"somebody else's code", 777, []string{"dm", "--code", "4242", "--timeout-sec", "3"}, false},
		{"the owner's code", 42, []string{"dm", "--code", "4242", "--timeout-sec", "3"}, true},
		{"somebody else's id", 0, []string{"dm", "--id", "777"}, false},
		{"the owner's id", 0, []string{"dm", "--id", "42"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sandboxSetupEnv(t)
			writeTestMappings(t, pairedWithOwner(t))
			serveCode(t, "4242", tc.from)
			err := runSetupPair(tc.args)
			if tc.isYes != (err == nil) || err != nil && !strings.Contains(err.Error(), "c3-broker pair dm") {
				t.Errorf("err = %v", err)
			}
			got := readTestMappings(t)
			cc := got.Channels[telegramChannelName]
			if users := got.AllowlistOrEmpty().Users; len(users) != 1 || users[0] != 42 || cc.MasterUserID != 42 || cc.DMChatID != 42 {
				t.Errorf("operators %v, owner %d, chat %d", users, cc.MasterUserID, cc.DMChatID)
			}
		})
	}
}

// An install made by pairing has operators and nobody named as the owner. The
// broker gives no more codes then, so setup is the way to name one, but only
// somebody who is an operator already.
func TestSetupPairDMNamesTheOwner(t *testing.T) {
	for _, tc := range []struct {
		name      string
		operators []int64
		from      int64
		args      []string
		want      int64
	}{
		{"nobody yet, a code", nil, 777, []string{"dm", "--code", "4242", "--timeout-sec", "3"}, 777},
		{"nobody yet, an id", nil, 0, []string{"dm", "--id", "777"}, 777},
		{"an operator's code", []int64{5, 6}, 6, []string{"dm", "--code", "4242", "--timeout-sec", "3"}, 6},
		{"an operator's id", []int64{5, 6}, 0, []string{"dm", "--id", "6"}, 6},
		{"a stranger's code", []int64{5}, 777, []string{"dm", "--code", "4242", "--timeout-sec", "3"}, 0},
		{"a stranger's id", []int64{5}, 0, []string{"dm", "--id", "777"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sandboxSetupEnv(t)
			mf := skeletonMappings()
			applyBotToken(mf, "123:TESTTOKEN")
			for _, id := range tc.operators {
				mf.AddAllowedUser(id)
			}
			writeTestMappings(t, mf)
			serveCode(t, "4242", tc.from)
			err := runSetupPair(tc.args)
			if (err == nil) != (tc.want != 0) || err != nil && !strings.Contains(err.Error(), "allowlist.users") {
				t.Errorf("err = %v", err)
			}
			got := readTestMappings(t)
			owner, isKnown := got.Owner()
			if owner != tc.want || isKnown != (tc.want != 0) || got.Channels[telegramChannelName].DMChatID != tc.want || tc.want == 0 && got.IsUserAllowed(777) {
				t.Errorf("owner %d, %v; operators %v", owner, isKnown, got.AllowlistOrEmpty().Users)
			}
		})
	}
}

// `guest remove` leaves the group under channels.telegram.groups, where the
// repair of old configs finds it.
func TestARemovedGuestGroupStaysOut(t *testing.T) {
	sandboxSetupEnv(t)
	restart := stopBrokerForControlledRestartFn
	stopBrokerForControlledRestartFn = func() (bool, string) { return false, "" }
	t.Cleanup(func() { stopBrokerForControlledRestartFn = restart })
	mf := pairedWithOwner(t)
	applyGroupPair(mf, "clients", -300, "Clients")
	mf.AddGuestGroup(-300)
	mf.RemoveAllowedGroup(-300)
	writeTestMappings(t, mf)
	if err := runSetupFinish(nil); err != nil {
		t.Fatal(err)
	}
	if got := readTestMappings(t); got.IsGroupAllowed(-300) {
		t.Fatalf("setup let it in again: %+v", got.Allowlist)
	}
}

func TestSetupSaysWhenThePairedAccountIsNoOperator(t *testing.T) {
	mf := pairedWithOwner(t)
	if text := lostAccountText(mf); text != "" {
		t.Errorf("the owner is an operator: %q", text)
	}
	mf.Allowlist.Users = []int64{43}
	if repairAllowlist(mf); !strings.Contains(lostAccountText(mf), "42") || !strings.Contains(lostAccountText(mf), "docs/USAGE.md") {
		t.Errorf("nothing says that 42 is shut out: %q", lostAccountText(mf))
	}
	if err := applyDMPair(pairedWithOwner(t), 777); err == nil || !strings.Contains(err.Error(), "docs/USAGE.md") {
		t.Errorf("a refusal without the way back: %v", err)
	}
}

func TestSetupPairGroupNeedsAnOperatorFirst(t *testing.T) {
	for _, args := range [][]string{{"group", "--code", "4242", "--timeout-sec", "1"}, {"group", "--id", "-300"}} {
		sandboxSetupEnv(t)
		stopBrokerFn = func() (bool, string) {
			t.Errorf("%v: the wait began", args)
			return false, ""
		}
		mf := skeletonMappings()
		applyBotToken(mf, "123:TESTTOKEN")
		writeTestMappings(t, mf)
		if err := runSetupPair(args); err == nil || !strings.Contains(err.Error(), "c3-broker setup pair dm") {
			t.Errorf("%v: %v", args, err)
		}
		if readTestMappings(t).IsGroupAllowed(-300) {
			t.Errorf("%v paired the group", args)
		}
	}
}

func TestSetupPairGroupTakesOnlyAnOperatorsCode(t *testing.T) {
	for from, isPaired := range map[int64]bool{42: true, 777: false} {
		sandboxSetupEnv(t)
		writeTestMappings(t, pairedWithOwner(t))
		serveCodeIn(t, -300, "4242", from)
		err := runSetupPair([]string{"group", "--code", "4242", "--timeout-sec", "1"})
		if (err == nil) != isPaired || readTestMappings(t).IsGroupAllowed(-300) != isPaired {
			t.Errorf("the code from %d: %v", from, err)
		}
		if err != nil && strings.Contains(err.Error(), "--id") {
			t.Errorf("no code is the owner's no, and this tells an agent the way around it: %v", err)
		}
	}
}

func TestRepairAllowlistNamesTheOwner(t *testing.T) {
	for dmChatID, want := range map[int64]int64{5: 5, 777: 0} { // 777 is no operator
		mf := skeletonMappings()
		mf.Channels[telegramChannelName] = mappings.ChannelConfig{DMChatID: dmChatID}
		mf.AddAllowedUser(5)
		repaired := repairAllowlist(mf)
		if owner, isKnown := mf.Owner(); repaired != (want != 0) || isKnown != repaired || owner != want || mf.IsUserAllowed(777) {
			t.Errorf("dm_chat_id %d: owner %d, %v; repaired %v", dmChatID, owner, isKnown, repaired)
		}
	}
}

func TestRepairAllowlistKeepsTheKnownOwner(t *testing.T) {
	mf := pairedWithOwner(t)
	cc := mf.Channels[telegramChannelName]
	cc.DMChatID = 777 // edited by hand, or by an agent
	mf.Channels[telegramChannelName] = cc
	if repairAllowlist(mf) || mf.IsUserAllowed(777) || mf.Channels[telegramChannelName].MasterUserID != 42 {
		t.Fatalf("a repair changed who the owner is: %+v", mf.Channels[telegramChannelName])
	}
}

func TestSetupDoesNotPairAKnownOwnerAgain(t *testing.T) {
	sandboxSetupEnv(t)
	serveCode(t, "none", 777)
	mf := pairedWithOwner(t)
	applyGroupPair(mf, "main", -100200, "")
	cc := mf.Channels[telegramChannelName]
	cc.DMChatID = 0
	mf.Channels[telegramChannelName] = cc
	writeTestMappings(t, mf)

	restart := stopBrokerForControlledRestartFn
	stopBrokerForControlledRestartFn = func() (bool, string) { return false, "" }
	t.Cleanup(func() { stopBrokerForControlledRestartFn = restart })
	stops := 0
	stopBrokerFn = func() (bool, string) { stops++; return false, "" } // it is stopped to wait for a code
	input, err := os.CreateTemp(t.TempDir(), "answers")
	if err != nil {
		t.Fatal(err)
	}
	// Continue, install, keep the token; a pairing prompt would then take 777.
	if _, err := input.WriteString("y\ny\n\n777\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := input.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	stdin := os.Stdin
	os.Stdin = input
	t.Cleanup(func() { os.Stdin = stdin })
	if err := runSetupInteractive(); err != nil {
		t.Fatal(err)
	}
	got := readTestMappings(t)
	if cc := got.Channels[telegramChannelName]; stops != 0 || cc.DMChatID != 42 || cc.MasterUserID != 42 || got.IsUserAllowed(777) {
		t.Fatalf("waited %d times; %+v", stops, cc)
	}
}

// changeTestMappings is another command or the broker, which changes the file while setup waits for the user.
func changeTestMappings(t *testing.T, change func(*mappings.MappingsFile)) {
	t.Helper()
	mf := readTestMappings(t)
	change(mf)
	writeTestMappings(t, mf)
}

func TestSetupKeepsWhatChangedWhileItAsked(t *testing.T) {
	sandboxSetupEnv(t)
	mf := pairedWithOwner(t)
	mf.Guests = map[string]mappings.Guest{"a": {Name: "A"}, "b": {Name: "B"}, "c": {Name: "C"}}
	writeTestMappings(t, mf)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { // asked about the token
		changeTestMappings(t, func(mf *mappings.MappingsFile) { delete(mf.Guests, "a") })
		fmt.Fprint(w, `{"ok":true,"result":{"username":"test_bot"}}`)
	}))
	t.Cleanup(srv.Close)
	t.Setenv("C3_TELEGRAM_API_URL", srv.URL)
	stopBrokerFn = func() (bool, string) { // a broker saves what it has in mind when it ends
		changeTestMappings(t, func(mf *mappings.MappingsFile) {
			delete(mf.Guests, "b")
			applyBotToken(mf, "123:TESTTOKEN")
		})
		return true, ""
	}
	restart := stopBrokerForControlledRestartFn
	t.Cleanup(func() { stopBrokerForControlledRestartFn = restart })
	stopBrokerForControlledRestartFn = func() (bool, string) {
		changeTestMappings(t, func(mf *mappings.MappingsFile) {
			delete(mf.Guests, "c")
			applyBotToken(mf, "123:TESTTOKEN")
		})
		return true, ""
	}
	answers := filepath.Join(t.TempDir(), "answers")
	// Continue, install, a new token, five steps, the group's id and name.
	if err := os.WriteFile(answers, []byte("y\ny\n456:NEW\n-300\nmain\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	input, err := os.Open(answers)
	if err != nil {
		t.Fatal(err)
	}
	stdin := os.Stdin
	os.Stdin = input
	t.Cleanup(func() { os.Stdin = stdin; _ = input.Close() })
	if err := runSetupInteractive(); err != nil {
		t.Fatal(err)
	}
	got := readTestMappings(t)
	if len(got.Guests) != 0 {
		t.Errorf("removed guests came back: %v", got.Guests)
	}
	if token := got.Channels[telegramChannelName].BotToken; token != "456:NEW" || !got.IsGroupAllowed(-300) {
		t.Errorf("setup's own changes are gone: token %s, %+v", token, got.Allowlist)
	}
}

func TestSetupPairKeepsWhatChangedWhileItWaited(t *testing.T) {
	sandboxSetupEnv(t)
	mf := pairedWithOwner(t)
	mf.Guests = map[string]mappings.Guest{"a": {Name: "A"}}
	writeTestMappings(t, mf)
	serveCodeIn(t, -300, "4242", 42)
	stopBrokerFn = func() (bool, string) {
		changeTestMappings(t, func(mf *mappings.MappingsFile) { mf.Guests = nil; applyBotToken(mf, "") })
		return true, ""
	}
	if err := runSetupPair([]string{"group", "--code", "4242", "--timeout-sec", "1"}); err != nil {
		t.Fatal(err)
	}
	got := readTestMappings(t)
	if len(got.Guests) != 0 || !got.IsGroupAllowed(-300) || got.Channels[telegramChannelName].BotToken != "123:TESTTOKEN" {
		t.Errorf("%+v", got)
	}
}

// A file that broke while setup asked holds more than setup knows.
func TestSetupDoesNotReplaceAFileThatBrokeMeanwhile(t *testing.T) {
	sandboxSetupEnv(t)
	path := writeTestMappings(t, pairedWithOwner(t))
	config, err := openSetupConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	err = config.decide(func(mf *mappings.MappingsFile) error { applyBotToken(mf, "x"); return nil })
	if data, _ := os.ReadFile(path); err == nil || string(data) != "{broken" {
		t.Errorf("%v; the file holds %s", err, data)
	}
}
