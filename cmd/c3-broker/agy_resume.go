package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/queue"
	"golang.org/x/term"
)

const (
	agyResumeStartupPromptIdle   = `C3 startup: run c3-agy-adapter register once (pass BypassSandbox: true only if your run_command schema supports it), then reply "Live push ready." in CLI only - do not call fetch_queue or message Telegram.`
	agyResumeStartupPromptQueued = `C3 startup: run c3-agy-adapter register once (pass BypassSandbox: true only if your run_command schema supports it), then call fetch_queue(limit="all") and handle the held message(s) waiting for you.`
)

func agyResumeStartupPrompt(hasQueued bool) string {
	if hasQueued {
		return agyResumeStartupPromptQueued
	}
	return agyResumeStartupPromptIdle
}

// agyResumeEntry describes one recoverable saved Antigravity session.
type agyResumeEntry struct {
	SessionID      string
	TopicName      string
	Group          string
	Channel        string
	ChatID         int64
	TopicID        *int64
	Routes         []mappings.RouteRef
	CWD            string
	LastAttachedAt time.Time
	LiveClaim      *ipc.ClaimEntry
}

// agyInheritedEnvKeys are Antigravity session-scoped variables always unset
// inside tmux launches (in addition to any other ANTIGRAVITY_* variable present
// in the current environment) so launching from an existing agy session never
// leaks outer LS coordinates, tokens, or conversation metadata.
var agyInheritedEnvKeys = []string{
	"ANTIGRAVITY_LS_ADDRESS",
	"ANTIGRAVITY_CSRF_TOKEN",
	"ANTIGRAVITY_CONVERSATION_ID",
	"ANTIGRAVITY_AGENTAPI_EXE",
	"ANTIGRAVITY_APP_DATA_DIR",
	"ANTIGRAVITY_PROJECT_ID",
	"ANTIGRAVITY_SOURCE_METADATA",
}

// runAgyResume implements `c3-broker agy-resume`: resumes one or all saved
// Antigravity CLI sessions with `--mode auto` and sends a startup prompt
// AFTER Antigravity's MCP servers finish initializing (avoiding Antigravity's
// `-i` startup race where Turn 1 can run before MCP servers/plugins load).
func runAgyResume(args []string) error {
	return runAgyResumeWithOps(args, os.Stdin, isInteractiveTTY(), os.Stdout, os.Stderr, defaultAgyResumeOps())
}

func isInteractiveTTY() bool {
	return term.IsTerminal(int(os.Stdin.Fd())) && term.IsTerminal(int(os.Stdout.Fd()))
}

type agyExecFn func(dir string, env []string, name string, args ...string) error

type agyResumeOps struct {
	execCmd      agyExecFn
	execDeferred func(dir string, env []string, name string, args []string, prompt string) error
	tmuxPanePID  func(sessName string) (int, error)
	waitMCP      func(ctx context.Context, pid int) (ready bool, alreadyArmed bool)
}

func defaultAgyResumeOps() agyResumeOps {
	return agyResumeOps{
		execCmd:      execAgyCommand,
		execDeferred: execAgyInteractiveDeferred,
		tmuxPanePID:  queryTmuxPanePID,
		waitMCP:      waitForAgyMCPReady,
	}
}

// tmuxPaneTarget is the active pane of exactly the session sessName. Without
// the colon tmux looks for a pane named "=<session>": send-keys fails, and
// display-message prints an empty line and exits 0.
func tmuxPaneTarget(sessName string) string { return "=" + sessName + ":" }

func queryTmuxPanePID(sessName string) (int, error) {
	out, err := exec.Command("tmux", "display-message", "-p", "-t", tmuxPaneTarget(sessName), "#{pane_pid}").Output()
	if err != nil {
		return 0, err
	}
	if strings.TrimSpace(string(out)) == "" {
		return 0, fmt.Errorf("tmux has no pane for session %q", sessName)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil || pid <= 0 {
		return 0, fmt.Errorf("invalid tmux pane pid %q", strings.TrimSpace(string(out)))
	}
	return pid, nil
}

func execAgyCommand(dir string, env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = env
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func runAgyResumeIO(args []string, stdout, stderr io.Writer, runner agyExecFn) error {
	return runAgyResumeFull(args, nil, false, stdout, stderr, runner)
}

func runAgyResumeFull(args []string, stdin io.Reader, interactive bool, stdout, stderr io.Writer, runner agyExecFn) error {
	return runAgyResumeWithOps(args, stdin, interactive, stdout, stderr, agyResumeOps{execCmd: runner})
}

func runAgyResumeWithOps(args []string, stdin io.Reader, interactive bool, stdout, stderr io.Writer, ops agyResumeOps) error {
	fs := flag.NewFlagSet("agy-resume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listOnly := fs.Bool("list", false, "list resumable Antigravity sessions")
	listShort := fs.Bool("l", false, "alias for --list")
	allFlag := fs.Bool("all", false, "resume all non-live saved Antigravity sessions (requires --tmux)")
	tmuxFlag := fs.Bool("tmux", false, "launch inside detached tmux session(s) named c3-agy-<topic>")
	modeFlag := fs.String("mode", "auto", "Antigravity execution mode (auto, accept-edits, plan, or empty to omit)")
	forceFlag := fs.Bool("force", false, "launch even if the topic is currently held by another live session")
	noPrompt := fs.Bool("no-prompt", false, "omit the startup prompt that arms live push automatically")
	dryRun := fs.Bool("dry-run", false, "print launch commands without executing them")
	mappingsPathFlag := fs.String("mappings", "", "override mappings.json path (for testing)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	mpath := strings.TrimSpace(*mappingsPathFlag)
	if mpath == "" {
		var err error
		mpath, err = mappings.DefaultPath()
		if err != nil {
			return fmt.Errorf("resolve mappings path: %w", err)
		}
	}
	mf, err := mappings.Read(mpath)
	if err != nil {
		return fmt.Errorf("read mappings %s: %w", mpath, err)
	}

	claims := queryLiveClaimsBestEffort()
	entries := collectResumableAgySessions(mf, claims, time.Now())

	if *listOnly || *listShort {
		fmt.Fprint(stdout, renderAgyResumeTable(entries))
		return nil
	}

	if *allFlag && len(fs.Args()) > 0 {
		return fmt.Errorf("--all cannot be combined with positional argument(s) %q", strings.Join(fs.Args(), " "))
	}
	if !*allFlag && len(fs.Args()) > 1 {
		for _, extra := range fs.Args()[1:] {
			if strings.HasPrefix(extra, "-") {
				return fmt.Errorf("unexpected trailing flag %q after %q — flags must precede <topic>", extra, fs.Args()[0])
			}
		}
		return fmt.Errorf("expected at most one topic or session id argument, got %d (%s)", len(fs.Args()), strings.Join(fs.Args(), " "))
	}

	if *allFlag && !*tmuxFlag && !*dryRun {
		return fmt.Errorf("--all requires --tmux (multiple interactive TUIs cannot share one terminal; use --dry-run to preview)")
	}

	var targets []agyResumeEntry
	if *allFlag {
		for _, e := range entries {
			if e.LiveClaim != nil && !*forceFlag {
				fmt.Fprintf(stdout, "skip %s (%s): already live (%s pid %d)\n", e.TopicName, shortID(e.SessionID), e.LiveClaim.HolderCLI, e.LiveClaim.HolderPID)
				continue
			}
			targets = append(targets, e)
		}
		if len(targets) == 0 {
			fmt.Fprintln(stdout, "No inactive saved Antigravity sessions to resume.")
			return nil
		}
	} else if len(fs.Args()) == 0 {
		fmt.Fprint(stdout, renderAgyResumeTable(entries))
		if !interactive || stdin == nil || len(entries) == 0 {
			return nil
		}
		matched, ok, err := promptPickAgySession(entries, mf, stdin, stdout, time.Now())
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if matched.LiveClaim != nil && !*forceFlag {
			return fmt.Errorf("topic %q is already held: %s — pass --force to launch anyway",
				matched.TopicName, liveClaimStateLabel(matched.LiveClaim))
		}
		targets = []agyResumeEntry{matched}
	} else {
		query := strings.TrimSpace(fs.Args()[0])
		matched, err := selectAgyResumeTarget(entries, mf, query, time.Now())
		if err != nil {
			return err
		}
		if matched.LiveClaim != nil && !*forceFlag {
			return fmt.Errorf("topic %q is already held: %s — pass --force to launch anyway",
				matched.TopicName, liveClaimStateLabel(matched.LiveClaim))
		}
		targets = []agyResumeEntry{matched}
	}

	type pendingTmuxArm struct {
		sessName  string
		topicName string
		prompt    string
	}
	var tmuxToArm []pendingTmuxArm

	env := cleanAgyLaunchEnv(os.Environ())
	var failed []string
	usedTmux := make(map[string]int, len(targets))
	mode := strings.TrimSpace(*modeFlag)
	for _, target := range targets {
		dir, fallbackWarn := resolveExistingDir(target.CWD)
		if fallbackWarn != "" {
			fmt.Fprintln(stderr, fallbackWarn)
		}
		queued := 0
		if !*noPrompt {
			queued = countAgyResumeQueued(target)
		}
		prompt := ""
		if !*noPrompt {
			prompt = agyResumeStartupPrompt(queued > 0)
		}
		if *tmuxFlag {
			// Never pass `-i` inside tmux: Antigravity's `-i` can fire before
			// MCP servers finish initializing. Instead, wait for MCP readiness
			// and send the startup prompt via `tmux send-keys`.
			agyArgs := buildAgyResumeArgs(target.SessionID, mode, false, false)
			baseName := tmuxSessionNameForTopic(target.TopicName, target.SessionID)
			sessName := baseName
			usedTmux[baseName]++
			if usedTmux[baseName] > 1 {
				sessName = baseName + "-" + shortID(target.SessionID)
			}
			tmuxArgs := buildTmuxAgyResumeArgs(sessName, dir, agyArgs)
			if *dryRun {
				fmt.Fprintf(stdout, "tmux %s\n", shellJoinForDisplay(tmuxArgs))
				if prompt != "" {
					fmt.Fprintf(stdout, "# after MCP ready: tmux send-keys -t %s -l -- %q && Enter\n", tmuxPaneTarget(sessName), prompt)
				}
				continue
			}
			if err := ops.execCmd(dir, env, "tmux", tmuxArgs...); err != nil {
				if *allFlag {
					fmt.Fprintf(stderr, "skip %s (%s): launch tmux %s failed: %v\n", target.TopicName, shortID(target.SessionID), sessName, err)
					failed = append(failed, target.TopicName)
					continue
				}
				return fmt.Errorf("launch tmux %s for %s: %w", sessName, target.TopicName, err)
			}
			fmt.Fprintf(stdout, "launched %s (%s) in tmux session %q (cwd=%s)\n", target.TopicName, shortID(target.SessionID), sessName, dir)
			if prompt != "" && ops.tmuxPanePID != nil && ops.waitMCP != nil {
				tmuxToArm = append(tmuxToArm, pendingTmuxArm{
					sessName:  sessName,
					topicName: target.TopicName,
					prompt:    prompt,
				})
			}
			continue
		}
		useDeferredPTY := prompt != "" && interactive && ops.execDeferred != nil && supportsPTYDeferredPrompt()
		if *dryRun {
			if prompt != "" && supportsPTYDeferredPrompt() {
				agyArgs := buildAgyResumeArgs(target.SessionID, mode, false, false)
				fmt.Fprintf(stdout, "(cd %q && agy %s)  # startup prompt sent after MCP ready\n", dir, shellJoinForDisplay(agyArgs))
			} else {
				agyArgs := buildAgyResumeArgs(target.SessionID, mode, prompt != "", queued > 0)
				fmt.Fprintf(stdout, "(cd %q && agy %s)\n", dir, shellJoinForDisplay(agyArgs))
			}
			continue
		}
		if useDeferredPTY {
			agyArgs := buildAgyResumeArgs(target.SessionID, mode, false, false)
			if err := ops.execDeferred(dir, env, "agy", agyArgs, prompt); err != nil {
				return fmt.Errorf("launch agy for %s: %w", target.TopicName, err)
			}
			continue
		}
		agyArgs := buildAgyResumeArgs(target.SessionID, mode, prompt != "", queued > 0)
		if err := ops.execCmd(dir, env, "agy", agyArgs...); err != nil {
			return fmt.Errorf("launch agy for %s: %w", target.TopicName, err)
		}
	}
	if len(tmuxToArm) > 0 {
		var outMu sync.Mutex
		var wg sync.WaitGroup
		for _, item := range tmuxToArm {
			wg.Add(1)
			go func(item pendingTmuxArm) {
				defer wg.Done()
				pid, err := ops.tmuxPanePID(item.sessName)
				if err != nil {
					outMu.Lock()
					fmt.Fprintf(stderr, "warning: %s: could not read tmux pane pid for %q (%v); send any message in that pane to arm live push\n", item.topicName, item.sessName, err)
					outMu.Unlock()
					return
				}
				ready, alreadyArmed := ops.waitMCP(context.Background(), pid)
				if alreadyArmed {
					outMu.Lock()
					fmt.Fprintf(stdout, "armed %s in tmux session %q (already active)\n", item.topicName, item.sessName)
					outMu.Unlock()
					return
				}
				if !ready {
					outMu.Lock()
					if !processAlive(pid) {
						fmt.Fprintf(stderr, "warning: %s: Antigravity exited before MCP startup finished (tmux session %q)\n", item.topicName, item.sessName)
					} else {
						fmt.Fprintf(stderr, "warning: %s: timed out waiting for Antigravity MCP startup; send any message in tmux session %q to arm live push\n", item.topicName, item.sessName)
					}
					outMu.Unlock()
					return
				}
				if err := ops.execCmd("", env, "tmux", "send-keys", "-t", tmuxPaneTarget(item.sessName), "-l", "--", item.prompt); err != nil {
					outMu.Lock()
					fmt.Fprintf(stderr, "warning: %s: tmux send-keys failed for %q: %v\n", item.topicName, item.sessName, err)
					outMu.Unlock()
					return
				}
				if agyResumeEnterDelay > 0 {
					time.Sleep(agyResumeEnterDelay)
				}
				if err := ops.execCmd("", env, "tmux", "send-keys", "-t", tmuxPaneTarget(item.sessName), "Enter"); err != nil {
					outMu.Lock()
					fmt.Fprintf(stderr, "warning: %s: tmux Enter failed for %q: %v\n", item.topicName, item.sessName, err)
					outMu.Unlock()
					return
				}
				outMu.Lock()
				fmt.Fprintf(stdout, "sent startup prompt to %s in tmux session %q (MCP ready)\n", item.topicName, item.sessName)
				outMu.Unlock()
			}(item)
		}
		wg.Wait()
	}
	if len(failed) > 0 {
		return fmt.Errorf("failed to launch %d session(s): %s", len(failed), strings.Join(failed, ", "))
	}
	return nil
}

func queryLiveClaimsBestEffort() []ipc.ClaimEntry {
	resp, err := fetchClaimsList()
	if err != nil || resp == nil {
		return nil
	}
	return resp.Claims
}

type agyRouteIdent struct {
	channel  string
	chatID   int64
	hasTopic bool
	topicID  int64
}

// primaryAgyRouteRef chooses the best human-facing route for a saved session:
// prefer a Telegram route over web (so a session that ended in +web on-the-go
// mode still lists and resumes under its Telegram topic instead of collapsing
// into a shared "web" bucket), falling back to Output and legacy fields.
func primaryAgyRouteRef(sa mappings.SessionAttachment) mappings.RouteRef {
	if sa.Output != nil && sa.Output.Channel == "telegram" {
		return *sa.Output
	}
	for _, r := range sa.Routes {
		if r.Channel == "telegram" {
			return r
		}
	}
	if sa.Output != nil && sa.Output.Channel != "" {
		return *sa.Output
	}
	for _, r := range sa.Routes {
		if r.Channel != "" && r.Channel != "board" {
			return r
		}
	}
	return mappings.RouteRef{
		Channel: sa.Channel,
		ChatID:  sa.ChatID,
		TopicID: sa.TopicID,
		Name:    sa.Name,
		Group:   sa.Group,
	}
}

func agyRouteIdentFromSA(sa mappings.SessionAttachment) agyRouteIdent {
	ref := primaryAgyRouteRef(sa)
	id := agyRouteIdent{channel: ref.Channel, chatID: ref.ChatID}
	if ref.TopicID != nil {
		id.hasTopic = true
		id.topicID = *ref.TopicID
	}
	return id
}

func agyRouteIdentFromClaim(c ipc.ClaimEntry) agyRouteIdent {
	return agyRouteIdent{
		channel:  c.Channel,
		chatID:   c.ChatID,
		hasTopic: c.HasTopic,
		topicID:  c.TopicID,
	}
}

// collectResumableAgySessions returns one newest recoverable Antigravity
// session per saved output route, sorted newest-first.
func collectResumableAgySessions(mf *mappings.MappingsFile, claims []ipc.ClaimEntry, now time.Time) []agyResumeEntry {
	if mf == nil {
		return nil
	}
	agyMap := mf.SessionAttachmentsByCLI["agy"]
	if len(agyMap) == 0 {
		return nil
	}
	claimsByRoute := make(map[agyRouteIdent]*ipc.ClaimEntry, len(claims))
	for i := range claims {
		c := claims[i]
		claimsByRoute[agyRouteIdentFromClaim(c)] = &c
	}

	bestByRoute := make(map[agyRouteIdent]agyResumeEntry)
	for sid, sa := range agyMap {
		if !sa.Recoverable(now, broker.SessionAttachmentTTL) {
			continue
		}
		rid := agyRouteIdentFromSA(sa)
		if rid.channel == "" || rid.channel == "board" {
			continue
		}
		entry := buildAgyResumeEntry(mf, sid, sa, claimsByRoute[rid])
		if prev, exists := bestByRoute[rid]; !exists || entry.LastAttachedAt.After(prev.LastAttachedAt) {
			bestByRoute[rid] = entry
		}
	}

	out := make([]agyResumeEntry, 0, len(bestByRoute))
	for _, e := range bestByRoute {
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastAttachedAt.Equal(out[j].LastAttachedAt) {
			return out[i].LastAttachedAt.After(out[j].LastAttachedAt)
		}
		return out[i].TopicName < out[j].TopicName
	})
	return out
}

func buildAgyResumeEntry(mf *mappings.MappingsFile, sid string, sa mappings.SessionAttachment, claim *ipc.ClaimEntry) agyResumeEntry {
	ref := primaryAgyRouteRef(sa)
	ch, chatID, tid, name, group := ref.Channel, ref.ChatID, ref.TopicID, ref.Name, ref.Group
	if tid != nil {
		if tp, ok := mf.LookupTopicByID(ch, chatID, *tid); ok && tp.Name != "" {
			name = tp.Name
			group = tp.Group
		} else if name == "" {
			name = fmt.Sprintf("topic-%d", *tid)
		}
	} else if name == "" {
		if ch == "web" {
			name = "web"
		} else {
			name = "dm"
		}
	}
	return agyResumeEntry{
		SessionID:      sid,
		TopicName:      name,
		Group:          group,
		Channel:        ch,
		ChatID:         chatID,
		TopicID:        tid,
		Routes:         nonBoardRoutesFromSA(sa),
		CWD:            sa.CWD,
		LastAttachedAt: sa.LastAttachedAt,
		LiveClaim:      claim,
	}
}

func nonBoardRoutesFromSA(sa mappings.SessionAttachment) []mappings.RouteRef {
	seen := make(map[agyRouteIdent]bool)
	var out []mappings.RouteRef
	add := func(r mappings.RouteRef) {
		if r.Channel == "" || r.Channel == "board" || r.ChatID == 0 {
			return
		}
		id := agyRouteIdent{channel: r.Channel, chatID: r.ChatID}
		if r.TopicID != nil {
			id.hasTopic = true
			id.topicID = *r.TopicID
		}
		if seen[id] {
			return
		}
		seen[id] = true
		out = append(out, r)
	}
	if sa.Output != nil {
		add(*sa.Output)
	}
	for _, r := range sa.Routes {
		add(r)
	}
	add(mappings.RouteRef{
		Channel: sa.Channel,
		ChatID:  sa.ChatID,
		TopicID: sa.TopicID,
		Name:    sa.Name,
		Group:   sa.Group,
	})
	return out
}

func selectAgyResumeTarget(deduped []agyResumeEntry, mf *mappings.MappingsFile, query string, now time.Time) (agyResumeEntry, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return agyResumeEntry{}, fmt.Errorf("topic name or session id prefix required")
	}
	// 1. Exact case-insensitive topic name match among deduplicated latest-per-route entries.
	var topicMatches []agyResumeEntry
	for _, e := range deduped {
		if strings.EqualFold(e.TopicName, q) {
			topicMatches = append(topicMatches, e)
		}
	}
	if len(topicMatches) == 1 {
		return topicMatches[0], nil
	}
	if len(topicMatches) > 1 {
		return agyResumeEntry{}, fmt.Errorf("ambiguous topic %q (%d matches) — pass a conversation id prefix from `c3-broker agy-resume --list`", q, len(topicMatches))
	}
	// 2. Direct session ID prefix match across all recoverable agy entries (even if superseded on a topic).
	if mf != nil {
		var sidMatches []agyResumeEntry
		for sid, sa := range mf.SessionAttachmentsByCLI["agy"] {
			if !sa.Recoverable(now, broker.SessionAttachmentTTL) {
				continue
			}
			if strings.HasPrefix(strings.ToLower(sid), strings.ToLower(q)) {
				var claim *ipc.ClaimEntry
				rid := agyRouteIdentFromSA(sa)
				if rid.channel == "" || rid.channel == "board" {
					continue
				}
				for _, e := range deduped {
					if e.SessionID == sid && e.LiveClaim != nil {
						claim = e.LiveClaim
						break
					}
					if e.Channel == rid.channel && e.ChatID == rid.chatID && ((e.TopicID == nil) == !rid.hasTopic) && (e.TopicID == nil || *e.TopicID == rid.topicID) {
						claim = e.LiveClaim
					}
				}
				sidMatches = append(sidMatches, buildAgyResumeEntry(mf, sid, sa, claim))
			}
		}
		if len(sidMatches) == 1 {
			return sidMatches[0], nil
		}
		if len(sidMatches) > 1 {
			return agyResumeEntry{}, fmt.Errorf("ambiguous session id prefix %q (%d matches)", q, len(sidMatches))
		}
	}
	return agyResumeEntry{}, fmt.Errorf("no saved Antigravity session matches %q (run `c3-broker agy-resume --list` to see available sessions)", q)
}

func countAgyResumeQueued(e agyResumeEntry) int {
	routes := e.Routes
	if len(routes) == 0 && e.Channel != "" && e.Channel != "board" && e.ChatID != 0 {
		routes = []mappings.RouteRef{{Channel: e.Channel, ChatID: e.ChatID, TopicID: e.TopicID}}
	}
	if len(routes) == 0 {
		return 0
	}
	qdir := queue.QueueDir()
	if fi, err := os.Stat(qdir); err != nil || !fi.IsDir() {
		return 0
	}
	store, err := queue.NewStore(qdir)
	if err != nil {
		return 0
	}
	total := 0
	for _, r := range routes {
		if r.Channel == "" || r.Channel == "board" || r.ChatID == 0 {
			continue
		}
		if n, _ := store.Pending(queue.RouteKey{Channel: r.Channel, ChatID: r.ChatID, TopicID: r.TopicID}); n > 0 {
			total += n
		}
	}
	return total
}

func buildAgyResumeArgs(sessionID, mode string, withStartupPrompt, hasQueued bool) []string {
	args := []string{"--resume", sessionID}
	if mode != "" {
		args = append(args, "--mode", mode)
	}
	if withStartupPrompt {
		prompt := agyResumeStartupPromptIdle
		if hasQueued {
			prompt = agyResumeStartupPromptQueued
		}
		args = append(args, "-i", prompt)
	}
	return args
}

func buildTmuxAgyResumeArgs(sessionName, dir string, agyArgs []string) []string {
	args := []string{"new-session", "-d", "-s", sessionName}
	if dir != "" {
		args = append(args, "-c", dir)
	}
	// Run `env -u ANTIGRAVITY_*` inside tmux so a tmux server started from inside
	// another agy session never injects that outer session's LS address/token.
	args = append(args, "env")
	seen := make(map[string]bool, len(agyInheritedEnvKeys))
	for _, k := range agyInheritedEnvKeys {
		seen[k] = true
		args = append(args, "-u", k)
	}
	var extra []string
	for _, kv := range os.Environ() {
		if k, _, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, "ANTIGRAVITY_") && !seen[k] {
			seen[k] = true
			extra = append(extra, k)
		}
	}
	sort.Strings(extra)
	for _, k := range extra {
		args = append(args, "-u", k)
	}
	args = append(args, "agy")
	args = append(args, agyArgs...)
	return args
}

func cleanAgyLaunchEnv(base []string) []string {
	out := make([]string, 0, len(base))
	for _, kv := range base {
		if k, _, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, "ANTIGRAVITY_") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func tmuxSessionNameForTopic(topic, sessionID string) string {
	var b strings.Builder
	b.WriteString("c3-agy-")
	wrote := false
	for _, r := range strings.ToLower(topic) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
			wrote = true
		} else if wrote {
			b.WriteByte('-')
		}
	}
	name := strings.TrimRight(b.String(), "-")
	if !wrote || name == "c3-agy" {
		return "c3-agy-" + shortID(sessionID)
	}
	return name
}

func resolveExistingDir(cwd string) (string, string) {
	cwd = strings.TrimSpace(cwd)
	if cwd != "" {
		if fi, err := os.Stat(cwd); err == nil && fi.IsDir() {
			return filepath.Clean(cwd), ""
		}
		if cur, err := os.Getwd(); err == nil {
			return cur, fmt.Sprintf("warning: saved cwd %q no longer exists — falling back to %q", cwd, cur)
		}
		return "", fmt.Sprintf("warning: saved cwd %q no longer exists", cwd)
	}
	if cur, err := os.Getwd(); err == nil {
		return cur, ""
	}
	return "", ""
}

func shortID(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func liveClaimStateLabel(c *ipc.ClaimEntry) string {
	if c == nil {
		return "idle"
	}
	if c.RenderState == "pull_only" || c.RenderState == "queue_only" {
		return fmt.Sprintf("live pull-only (%s pid %d)", c.HolderCLI, c.HolderPID)
	}
	return fmt.Sprintf("live (%s pid %d)", c.HolderCLI, c.HolderPID)
}

func promptPickAgySession(entries []agyResumeEntry, mf *mappings.MappingsFile, stdin io.Reader, stdout io.Writer, now time.Time) (agyResumeEntry, bool, error) {
	fmt.Fprintf(stdout, "\nSelect session [1-%d] (or topic name, q to cancel): ", len(entries))
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return agyResumeEntry{}, false, fmt.Errorf("read selection: %w", err)
	}
	if errors.Is(err, io.EOF) && len(line) == 0 {
		fmt.Fprintln(stdout)
		return agyResumeEntry{}, false, nil
	}
	choice := strings.TrimSpace(line)
	if choice == "" || strings.EqualFold(choice, "q") || strings.EqualFold(choice, "quit") {
		return agyResumeEntry{}, false, nil
	}
	if n, convErr := strconv.Atoi(choice); convErr == nil {
		if n < 1 || n > len(entries) {
			return agyResumeEntry{}, false, fmt.Errorf("selection %d out of range (1-%d)", n, len(entries))
		}
		return entries[n-1], true, nil
	}
	matched, selErr := selectAgyResumeTarget(entries, mf, choice, now)
	if selErr != nil {
		return agyResumeEntry{}, false, selErr
	}
	return matched, true, nil
}

func renderAgyResumeTable(entries []agyResumeEntry) string {
	if len(entries) == 0 {
		return "No resumable Antigravity sessions found in mappings.json.\n"
	}
	home, _ := os.UserHomeDir()
	headers := []string{"#", "TOPIC", "SESSION", "CWD", "LAST ATTACHED", "STATUS"}
	rows := make([][]string, 0, len(entries))
	now := time.Now()
	for i, e := range entries {
		cwd := e.CWD
		if home != "" && (cwd == home || strings.HasPrefix(cwd, home+string(filepath.Separator))) {
			cwd = "~" + cwd[len(home):]
		}
		if cwd == "" {
			cwd = "-"
		}
		rows = append(rows, []string{
			strconv.Itoa(i + 1),
			e.TopicName,
			shortID(e.SessionID),
			cwd,
			formatAgoShort(now.Sub(e.LastAttachedAt)),
			liveClaimStateLabel(e.LiveClaim),
		})
	}
	widths := make([]int, len(headers))
	for i, h := range headers {
		widths[i] = len(h)
	}
	for _, r := range rows {
		for i, c := range r {
			if len(c) > widths[i] {
				widths[i] = len(c)
			}
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d resumable Antigravity session(s):\n\n", len(entries))
	writeRow(&b, headers, widths)
	for _, r := range rows {
		writeRow(&b, r, widths)
	}
	b.WriteString("\nPick interactively: c3-broker agy-resume\n")
	b.WriteString("Resume by topic:    c3-broker agy-resume <topic>\n")
	b.WriteString("Resume all idle:    c3-broker agy-resume --all --tmux\n")
	return b.String()
}

func formatAgoShort(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds ago", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm ago", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh ago", int(d.Hours()))
	default:
		return fmt.Sprintf("%dd ago", int(d.Hours()/24))
	}
}

func shellJoinForDisplay(args []string) string {
	parts := make([]string, len(args))
	for i, a := range args {
		if a == "" || strings.ContainsAny(a, " \t\n\"'\\") {
			parts[i] = fmt.Sprintf("%q", a)
		} else {
			parts[i] = a
		}
	}
	return strings.Join(parts, " ")
}
