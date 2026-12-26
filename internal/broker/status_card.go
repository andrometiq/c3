package broker

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/machine"
	"github.com/Andrometiq/c3/internal/sessionrecord"
	"github.com/Andrometiq/c3/internal/version"
)

// How long /status takes at most. A part that is late is left out.
const (
	statusWithin = 2 * time.Second
	agentWithin  = 1300 * time.Millisecond
	folderWithin = time.Second // git and the disk
	queueWithin  = time.Second // the queue is read by the topic's worker, which an upload can hold for long
)

// statusCard is all that /status shows. Nothing in it is formatted, and what isn't known is empty. Its looks are
// layoutStatus's.
type statusCard struct {
	Line string // C3's own lines, when there is no Agent

	Agent        *ipc.AgentStatus // nil: nobody is attached, T3 didn't answer, or the chat has no topics
	IsInT3       bool
	Topic        string
	HeldSince    time.Time
	Queue        string
	Delivery     string
	AsleepSince  time.Time
	Trouble      []string // what is wrong with C3 or with asking the agent
	AdapterBuild string

	Git     machine.Git
	Machine machine.State
	C3      string
	C3Build string
	C3Since time.Time
}

// brokerSince is when this broker began.
var brokerSince = time.Now()

// statusCardFor gathers a topic's card, or the one of a chat without topics. Each part is read by itself: one that
// fails or is slow costs its own line.
func (b *Broker) statusCardFor(key RouteKey) statusCard {
	ctx, cancel := context.WithTimeout(context.Background(), statusWithin)
	defer cancel()
	computer := started("broker.status.machine", machine.Read)
	card, folder := statusCard{C3: version.Current(), C3Build: buildidentity.Current(), C3Since: brokerSince}, ""
	if version.IsDev() {
		card.C3, _, _ = strings.Cut(card.C3Build, "-g") // built from source: the last tag and the commits since
	}
	if !key.HasTopic {
		card.Line = b.statusGlobal(key.ChatID)
	} else {
		b.releaseDeadHolder(key) // before anything asks who holds the topic
		folder = b.folderOf(key)
		short, stop := context.WithTimeout(ctx, queueWithin)
		defer stop()
		queued := started("broker.status.queue", func() string { return b.queuedCount(key) })
		delivery := started("broker.status.delivery", func() string { return b.chatDeliveryStatus(key) })
		if holder, isHeld := b.Routes.Holder(key); isHeld {
			card.AsleepSince = b.sleepOf(holder).Since
			b.addAgent(ctx, &card, key, holder)
		}
		card.Queue, card.Delivery = inTime(short, queued), inTime(short, delivery)
		if card.Agent == nil {
			card.Line = b.topicStatusLine(key, card.Queue, card.Delivery)
		}
	}
	if card.Agent != nil {
		folder = cmp.Or(card.Agent.Folder, folder)
		card.Agent.Folder = folder
	}
	short, stop := context.WithTimeout(ctx, folderWithin)
	defer stop()
	disks := started("broker.status.disk", func() []machine.Disk { return machine.ReadDisks(folder) })
	if card.Agent != nil && folder != "" {
		card.Git = inTime(short, started("broker.status.git", func() machine.Git { return machine.ReadGit(short, folder) }))
	}
	card.Machine = inTime(ctx, computer)
	card.Machine.Disks = inTime(short, disks)
	return card.cleaned()
}

// sendStatus answers /status, with parts that fold where the channel has them.
func (b *Broker) sendStatus(args c3types.ReplyArgs) error {
	ch, err := b.Channel(args.Channel)
	if err != nil {
		return err
	}
	card := b.statusCardFor(MakeRouteKey(args.Channel, args.ChatID, args.TopicID))
	args.Text, args.Markup = layoutStatus(card, true), c3types.MarkupMarkdown
	if !capability.FitsRich(ch.Capabilities(), args) {
		args.Text, args.DisableLinkPreview = layoutStatus(card, false), true
	}
	_, err = b.sendNotice(args)
	return err
}

// started reads something that may hang, such as a folder on a network disk.
func started[T any](what string, read func() T) <-chan T {
	done := make(chan T, 1)
	go func() {
		defer recoverGoroutine(what)
		defer close(done)
		done <- read()
	}()
	return done
}

// inTime returns what was read, or nothing once ctx is over.
func inTime[T any](ctx context.Context, done <-chan T) (value T) {
	select {
	case value = <-done:
	case <-ctx.Done():
		select { // it may be there all the same, when another part took the time
		case value = <-done:
		default:
		}
	}
	return value
}

func (b *Broker) addAgent(ctx context.Context, card *statusCard, key RouteKey, holder *Stub) {
	if holder.CLI == "t3" {
		answer, err := b.askT3(agentWithin, ipc.T3Request{Action: ipc.T3Status, ThreadID: holder.Thread})
		if err != nil || answer.Status == nil {
			card.Trouble = append(card.Trouble, "The thread's details couldn't be read from T3.")
			return
		}
		card.Agent = answer.Status
	} else {
		short, stop := context.WithTimeout(ctx, agentWithin)
		defer stop()
		session := inTime(short, started("broker.status.session", func() sessionrecord.Reading {
			return sessionrecord.Read(holder.CLI, holder.StableSessionIDValue(), holder.PID)
		}))
		card.Agent = &session.AgentStatus
		card.Agent.Agent = surfaceLabel(holder.CLI)
		card.Agent.Folder = cmp.Or(card.Agent.Folder, holder.CWD)
		if what, since := b.openPrompt(holder, session.LastSeen); what != "" {
			card.Agent.State, card.Agent.Since, card.Agent.NeedsUser = what, since, true
		}
	}
	card.IsInT3, card.AdapterBuild = holder.CLI == "t3", sessionBuild(holder)
	card.Topic = b.topicDisplayName(key.Channel, key.ChatID, topicPointer(key))
	for _, claim := range b.Routes.Snapshot() {
		if claim.Key == key {
			card.HeldSince = claim.Since
		}
	}
	if b.Queue == nil {
		card.Trouble = append(card.Trouble, queueDisabledWarning)
	}
}

// openPrompt says what C3 itself has asked for a session and nobody has answered. A prompt that was answered at the
// computer can stay open here, so one that the agent has gone on after doesn't count.
func (b *Broker) openPrompt(holder *Stub, lastSeen time.Time) (what string, since time.Time) {
	b.Perms.mu.Lock()
	for _, prompt := range b.Perms.m {
		if isOwner(prompt.owner, holder) && !prompt.settled && prompt.createdAt.After(lastSeen) && prompt.createdAt.After(since) {
			what, since = "waiting for your approval", prompt.createdAt
		}
	}
	b.Perms.mu.Unlock()
	b.auto.mu.Lock()
	now := time.Now()
	for _, approval := range b.auto.byKey {
		if isOwner(approval.owner, holder) && approval.state == autoPending && (approval.deadline.IsZero() || now.Before(approval.deadline)) &&
			approval.createdAt.After(lastSeen) && approval.createdAt.After(since) {
			what, since = "waiting for your approval", approval.createdAt
		}
	}
	b.auto.mu.Unlock()
	b.Asks.mu.Lock()
	defer b.Asks.mu.Unlock()
	for _, question := range b.Asks.m {
		if isOwner(question.owner, holder) && question.createdAt.After(lastSeen) && question.createdAt.After(since) {
			what, since = "waiting for your answer", question.createdAt
		}
	}
	return what, since
}

// layoutStatus draws the card as markdown, each part by a function of its own; one with nothing to show is left out.
// canFold is for a rich message, which has tables and parts that fold. An ordinary one gets the same as lines.
func layoutStatus(card statusCard, canFold bool) string {
	parts := []string{drawState(card), drawPlace(card), drawNotes(card), drawGauges(card.gauges()), drawRunning(card, canFold), drawMore(card, canFold)}
	return strings.Join(slices.DeleteFunc(parts, func(part string) bool { return part == "" }), "\n\n")
}

func drawState(card statusCard) string {
	agent := card.Agent
	if agent == nil {
		return listed(card.Line)
	}
	state := "Attached" // to say no more than is known
	if agent.State != "" {
		state = strings.ToUpper(agent.State[:1]) + agent.State[1:]
	}
	return "### " + stateSign(agent.State, agent.NeedsUser) + joined(state, statusAge(agent.Since))
}

// stateSign goes in front of what an agent does.
func stateSign(state string, needsUser bool) string {
	switch {
	case needsUser:
		return "🔔 "
	case state == "working":
		return "🟢 "
	case state == "" || state == "idle":
		return "⚪ "
	case state == ipc.T3IsArchived:
		return "🗄 "
	}
	return "⚠️ "
}

func drawPlace(card statusCard) string {
	if card.Agent == nil || card.Agent.Folder == "" {
		return ""
	}
	branch, changed := "", ""
	if card.Git.Branch != "" {
		branch = inCode(card.Git.Branch)
	}
	if card.Git.Changed > 0 {
		changed = fmt.Sprintf("%d changed", card.Git.Changed)
	}
	return "📁 " + joined(inText(filepath.Base(card.Agent.Folder)), branch, changed)
}

// drawNotes is what the owner should know of C3 itself.
func drawNotes(card statusCard) string {
	var notes []string
	if card.Agent != nil && card.Queue != "" && card.Queue != "0 queued" {
		notes = append(notes, "- 📨 "+inText(card.Queue))
	}
	if !card.AsleepSince.IsZero() {
		notes = append(notes, "- 😴 Asleep since "+statusClock(card.AsleepSince)+": new messages wait until /wake")
	}
	if strings.HasPrefix(card.Delivery, "Live delivery unavailable") {
		notes = append(notes, "- ⚠️ "+inText(card.Delivery))
	}
	if card.Agent != nil && card.Agent.HasOldTools {
		notes = append(notes, "- 🧰 "+inText(oldToolsLine(card.Agent)))
	}
	for _, trouble := range card.Trouble {
		notes = append(notes, "- ⚠️ "+inText(trouble))
	}
	return strings.Join(notes, "\n")
}

// gauge is how full something is.
type gauge struct {
	Name    string
	Percent float64
	Beside  string // in brackets next to its bar
}

func (card statusCard) gauges() (all []gauge) {
	if agent := card.Agent; agent != nil {
		if agent.ContextUsed > 0 && agent.ContextSize >= agent.ContextUsed {
			all = append(all, gauge{Name: "Context", Percent: 100 * float64(agent.ContextUsed) / float64(agent.ContextSize),
				Beside: tokenCount(agent.ContextUsed) + "/" + tokenCount(agent.ContextSize)})
		}
		for _, limit := range agent.Limits {
			one := gauge{Name: limit.Label, Percent: limit.Percent}
			if time.Since(agent.LimitsAt) > 15*time.Minute && !agent.LimitsAt.IsZero() {
				one.Beside = statusAge(agent.LimitsAt) + " ago"
			}
			all = append(all, one)
		}
	}
	computer := card.Machine
	for i, disk := range computer.Disks {
		name := "Disk"
		if i > 0 {
			name += " " + disk.Path
		}
		all = append(all, gauge{Name: name, Percent: disk.UsedPercent, Beside: gigabytes(disk.Free) + " GB free"})
	}
	if computer.MemoryTotal > 0 {
		all = append(all, gauge{Name: "Memory", Percent: 100 * float64(computer.MemoryUsed) / float64(computer.MemoryTotal),
			Beside: gigabytes(computer.MemoryTotal-computer.MemoryUsed) + " GB free"})
	}
	if computer.IsCPUKnown {
		var load []string
		for _, one := range computer.Load {
			load = append(load, shortLoad(one))
		}
		all = append(all, gauge{Name: "CPU", Percent: computer.CPU, Beside: strings.Join(load, " ")})
	}
	return all
}

func shortLoad(load float64) string {
	if load < 9.95 {
		return fmt.Sprintf("%.1f", load)
	}
	return fmt.Sprintf("%.0f", load)
}

// drawGauges draws a bar for each; "!" marks what is nearly full. A line fits a phone, where the blocks are wider
// than letters and a button for copying covers the end of the first line.
func drawGauges(all []gauge) string {
	const cells, longestName = 6, 12
	names, width := make([]string, len(all)), 0
	for i, one := range all {
		name := []rune(unlikeIn.Replace(one.Name))
		if len(name) > longestName {
			name = append([]rune{'…'}, name[len(name)-longestName+1:]...) // the ends tell them apart
		}
		names[i], width = string(name), max(width, len(name))
	}
	var lines []string
	for i, one := range all {
		percent := max(math.Round(one.Percent), 0)
		filled := min(max(int(math.Round(one.Percent/100*cells)), 0), cells)
		mark := " "
		if percent >= 90 {
			mark = "!"
		}
		line := fmt.Sprintf("%-*s %s%s %3.0f%%%s ", width, names[i], strings.Repeat("█", filled), strings.Repeat("░", cells-filled), percent, mark)
		lines = append(lines, strings.TrimRight(line+one.Beside, " "))
	}
	if lines == nil {
		return ""
	}
	return "```\n" + strings.Join(lines, "\n") + "\n```"
}

// runner says who does a piece of work: a script, or an agent with its model.
func runner(work ipc.AgentWork, main string) string {
	if work.IsCommand {
		return "script"
	}
	agent := inText(cmp.Or(work.Agent, main))
	if work.InT3 {
		agent += " in T3"
	}
	if work.Model != "" {
		agent += ", " + modelName(work.Model)
	}
	return agent
}

var claudeModel = regexp.MustCompile(`^claude-([a-z])([a-z]+)-(\d+)-(\d{1,2})(?:-\d{8})?$`)

// modelName renders "claude-opus-5-6" as "Opus 5.6".
func modelName(id string) string {
	if part := claudeModel.FindStringSubmatch(id); part != nil {
		return strings.ToUpper(part[1]) + part[2] + " " + part[3] + "." + part[4]
	}
	return inText(id)
}

func drawRunning(card statusCard, canFold bool) string {
	const most = 10
	if card.Agent == nil || len(card.Agent.Work) == 0 {
		return ""
	}
	var asking, others []string
	for _, inT3 := range []bool{true, false} { // T3's own first
		for _, one := range card.Agent.Work {
			if one.InT3 != inT3 {
				continue
			}
			line := joined("**"+inText(one.Title)+"**", runner(one, card.Agent.Agent), statusAge(one.Since))
			if one.NeedsUser {
				asking = append(asking, "🔔 **Needs you** · "+line)
			} else {
				others = append(others, "- "+line)
			}
		}
	}
	if more := len(others) - most; more > 0 {
		others = append(others[:most], fmt.Sprintf("- and %d more", more))
	}
	if len(asking) > most {
		asking = append(asking[:most], "🔔 and more")
	}
	list := ""
	if len(others) > 0 {
		list = folded(fmt.Sprintf("%d running", len(card.Agent.Work)), strings.Join(others, "\n"), canFold)
	}
	return strings.TrimSpace(strings.Join(asking, "  \n") + "\n\n" + list)
}

// drawMore is the rest, for whoever opens it, in groups. The versions stand on the line that opens it.
func drawMore(card statusCard, canFold bool) string {
	var groups []string
	group := func(name string, lines ...string) {
		if lines = slices.DeleteFunc(lines, func(line string) bool { return line == "" }); len(lines) > 0 {
			groups = append(groups, "**"+name+"**\n- "+strings.Join(lines, "\n- "))
		}
	}
	after := func(before, value string) string {
		if value == "" {
			return ""
		}
		return before + value
	}
	versions := after("C3 ", inText(card.C3))
	if agent := card.Agent; agent != nil {
		versions = joined(versions, after("T3 ", inText(agent.T3Version)))
		if agent.Version != "" {
			versions = joined(versions, inText(agent.Agent)+" "+inText(agent.Version))
		}
		name, used, cache, runs := inText(agent.Agent), "", "", ""
		if card.IsInT3 {
			name += " through T3"
		}
		if agent.ContextUsed > 0 && agent.ContextSize < agent.ContextUsed {
			used = "Context: " + tokenCount(agent.ContextUsed) + " used" // of a size that isn't known
		}
		if left := time.Until(agent.CacheUntil); left > 0 {
			cache = "Cache: " + timeLeft(left) + " left"
		}
		if agent.IsWorkKnown && len(agent.Work) == 0 {
			runs = "Nothing runs beside the conversation"
		}
		about := []string{joined(name, modelName(agent.Model), inText(agent.Effort), inText(cmp.Or(modeWords[agent.Mode], agent.Mode))),
			after("Title: ", inText(agent.Title)), used, cache, after("Cost: ", inText(agent.Cost)), runs}
		for _, limit := range agent.Limits {
			if !limit.ResetsAt.IsZero() {
				about = append(about, inText(limit.Label)+": resets "+limit.ResetsAt.Local().Format("Mon 15:04"))
			}
		}
		group("Agent", about...)

		since := ""
		if !card.HeldSince.IsZero() {
			since = "since " + statusClock(card.HeldSince)
		}
		group("Chat", joined(inText(card.Topic), since), inText(card.Queue), card.Delivery)

		folder, ahead, behind := "", "", ""
		if agent.Folder != "" {
			folder = inCode(agent.Folder)
			if card.Git.IsWorktree {
				folder += " · a worktree"
			}
		}
		if card.Git.Ahead > 0 {
			ahead = fmt.Sprintf("%d to push", card.Git.Ahead)
		}
		if card.Git.Behind > 0 {
			behind = fmt.Sprintf("%d to pull", card.Git.Behind)
		}
		group("Project", folder, after("Commits: ", joined(ahead, behind)), after("Pull request: ", inText(agent.PullRequest)))
	}

	computer, memory, swap, load, battery := card.Machine, "", "", "", ""
	if computer.MemoryTotal > 0 {
		memory = "Memory: " + gigabytes(computer.MemoryUsed) + " of " + gigabytes(computer.MemoryTotal) + " GB"
	}
	if computer.SwapTotal > 0 {
		swap = "Swap: " + gigabytes(computer.SwapUsed) + " of " + gigabytes(computer.SwapTotal) + " GB"
	}
	if len(computer.Load) == 3 {
		load = fmt.Sprintf("Load: %.1f (1 min) · %.1f (5 min) · %.1f (15 min), on %d cores", computer.Load[0], computer.Load[1], computer.Load[2], computer.Cores)
	}
	if computer.IsOnBattery {
		battery = fmt.Sprintf("Battery: %d%%", computer.Battery)
	}
	group("Computer", inText(computer.Host), memory, swap, load, battery)
	group("C3", "Up "+statusAge(card.C3Since), after("Build: ", inText(card.C3Build)), after("Build in the session: ", card.AdapterBuild))
	return folded(joined("More", versions), strings.Join(groups, "\n\n"), canFold)
}

func folded(name, text string, canFold bool) string {
	if !canFold {
		return "**" + name + "**\n" + text
	}
	return "<details><summary>" + name + "</summary>\n\n" + text + "\n\n</details>"
}

// How a mode reads for somebody who doesn't know the agent's own word for it.
var modeWords = map[string]string{
	"auto": "asks first (Auto)", "approval-required": "asks before each step (Supervised)", "full-access": "never asks (Full access)", "auto-accept-edits": "edits without asking", // T3
	"default": "asks first", "acceptEdits": "edits without asking", "plan": "only plans", "bypassPermissions": "never asks", "dontAsk": "refuses what isn't allowed yet", // Claude Code
	"never": "never asks", "on-request": "asks when it needs more", "untrusted": "asks before each step", // Codex
}

func joined(parts ...string) string {
	return strings.Join(slices.DeleteFunc(slices.Clone(parts), func(part string) bool { return part == "" }), " · ")
}

// listed makes markdown of C3's own lines, some of which begin with a bullet.
func listed(lines string) string {
	var out []string
	wasItem := false
	for _, line := range strings.Split(lines, "\n") {
		item, isItem := strings.CutPrefix(line, "• ")
		if isItem {
			item = "- " + inText(item)
		} else {
			item = inText(item)
		}
		if len(out) > 0 && (!isItem || !wasItem) {
			out = append(out, "")
		}
		out, wasItem = append(out, item), isItem
	}
	return strings.Join(out, "\n")
}

// Names and titles come from others, and a backslash isn't read the same way by a rich message and by an ordinary one.
// So the signs that could make a link, a tag or a new cell are replaced.
var (
	unlike   = strings.NewReplacer("|", "¦", "`", "'", "<", "‹", ">", "›", "[", "(", "]", ")", "*", "∗", "\\", "∖", "~~", "~")
	unlikeIn = strings.NewReplacer("|", "¦", "`", "'", "<", "‹") // a tag in code would count as one of the card's
)

// linked matches the start of what Telegram makes a link of by itself: an address, a name, a command or a hashtag.
var linked = regexp.MustCompile(`([@/])([\pL\pN_])|([#$.])(\pL)|(\d\.\d+\.\d+\.)(\d)`)

// inText also puts a space of no width into whatever would become a link.
func inText(text string) string {
	return linked.ReplaceAllString(unlike.Replace(text), "${1}${3}${5}\u200b${2}${4}${6}")
}

func inCode(text string) string { return "`" + unlikeIn.Replace(text) + "`" }

func statusAge(since time.Time) string {
	if since.IsZero() {
		return ""
	}
	if age := time.Since(since); age < time.Minute {
		return fmt.Sprintf("%ds", max(int(age.Seconds()), 0))
	}
	return ageBand(since)
}

func statusClock(when time.Time) string {
	if time.Since(when) < 20*time.Hour {
		return when.Local().Format("15:04")
	}
	return when.Local().Format("2 Jan 15:04")
}

// tokenCount renders 137_100 as "137k" and 1_000_000 as "1M".
func tokenCount(n int64) string {
	switch {
	case n >= 999_500:
		return strings.TrimSuffix(fmt.Sprintf("%.1f", float64(n)/1e6), ".0") + "M"
	case n >= 1000:
		return fmt.Sprintf("%.0fk", float64(n)/1e3)
	}
	return fmt.Sprint(n)
}

func gigabytes(n uint64) string {
	const gb = 1 << 30
	if n < 10*gb {
		return strings.TrimSuffix(fmt.Sprintf("%.1f", float64(n)/gb), ".0")
	}
	return fmt.Sprintf("%.0f", float64(n)/gb)
}

func timeLeft(left time.Duration) string {
	if left >= time.Hour {
		return fmt.Sprintf("%dh %dm", int(left.Hours()), int(left.Minutes())%60)
	}
	return fmt.Sprintf("%dm", int(math.Ceil(left.Minutes())))
}

// cleaned makes what others wrote fit for a card: without what looks like a secret, on one line and short.
func (card statusCard) cleaned() statusCard {
	if card.Agent == nil {
		return card
	}
	keys := c3Keys()
	agent := *card.Agent
	agent.Title, agent.Agent, agent.Model = clean(agent.Title, 100, keys), clean(agent.Agent, 40, keys), clean(agent.Model, 60, keys)
	agent.Effort, agent.Mode, agent.PullRequest = clean(agent.Effort, 20, keys), clean(agent.Mode, 30, keys), clean(agent.PullRequest, 30, keys)
	agent.State, agent.Cost = clean(agent.State, 40, keys), clean(agent.Cost, 30, keys)
	agent.Version, agent.T3Version = clean(agent.Version, 40, keys), clean(agent.T3Version, 40, keys)
	agent.Folder = clean(underHome(agent.Folder), 120, keys)
	agent.Limits = slices.DeleteFunc(slices.Clone(agent.Limits), func(limit ipc.UsageLimit) bool {
		return !limit.ResetsAt.IsZero() && time.Until(limit.ResetsAt) <= 0 // it has started anew since T3 or the agent looked
	})
	agent.Limits = agent.Limits[:min(len(agent.Limits), 6)]
	for i := range agent.Limits {
		agent.Limits[i].Label = clean(agent.Limits[i].Label, 40, keys)
	}
	agent.Work = slices.Clone(agent.Work)
	for i := range agent.Work {
		agent.Work[i].Title, agent.Work[i].Model = clean(agent.Work[i].Title, 80, keys), clean(agent.Work[i].Model, 40, keys)
		agent.Work[i].Agent = clean(agent.Work[i].Agent, 40, keys)
	}
	card.Agent, card.Topic, card.Git.Branch = &agent, clean(card.Topic, 100, keys), clean(card.Git.Branch, 60, keys)
	return card
}

func underHome(folder string) string {
	home, err := os.UserHomeDir()
	if err != nil || home == "" || home == "/" {
		return folder
	}
	if rest, isUnder := strings.CutPrefix(folder, home); isUnder && (rest == "" || rest[0] == filepath.Separator) {
		return "~" + rest
	}
	return folder
}

const hiddenSecret = "(hidden)"

var (
	secretNamed = regexp.MustCompile(`(?i)((?:[\w-]*(?:api_?key|access_?key|token|secret|passw(?:or)?d|credentials?)[\w-]*|[\w-]*[_-]key|(?:[\w-]*[_-]|\b)(?:pass|pwd))["']?\s*[=:]\s*|[\w-]*(?:pass|pwd)=|--?[\w-]*(?:key|token|secret|pass(?:w(?:or)?d|phrase)?|pwd)\s+|\bsshpass\s+-p\s*)("[^"]*"|'[^']*'|[^\s"']+)`)
	secretWords = regexp.MustCompile(`(?i)(pass[\s_-]?phrase["']?\s*[=:]\s*)("[^"]*"|'[^']*'|.+)`) // several without quotes
	secretUser  = regexp.MustCompile(`((?:^|\s)(?:-[uU]\s*|--(?:proxy-)?user[\s=]+))("[^":]+:[^"]*"|'[^':]+:[^']*'|[^\s"':]+:[^\s"']+)`)
	secretQuery = regexp.MustCompile(`(?i)([?&](?:code|state|key|auth|sig|signature)=)[^\s&"']+`)
	secretAuth  = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[^\s"']{8,}`)
	secretInURL = regexp.MustCompile(`://[^/\s@]+@`)
	secretKnown = regexp.MustCompile(`\b(?:(?:sk|pk|rk|gh[opusr]|github_pat|glpat|xox[abeprs]|hf|npm|ya29)[-_.][A-Za-z0-9_.-]{8,}|(?:AKIA|ASIA|AIza)[A-Za-z0-9_-]{12,}|eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_.-]+|\d{6,}:[A-Za-z0-9_-]{30,})`)
	secretLong  = regexp.MustCompile(`[A-Za-z0-9_-]*[A-Za-z0-9]{16,}[A-Za-z0-9_-]*`)
)

// clean hides C3's own keys and whatever has the look of a secret, and only then shortens. It would rather hide too
// much: a card is for a glance.
func clean(text string, most int, keys []string) string {
	text = strings.Map(func(r rune) rune {
		if unicode.IsSpace(r) {
			return ' '
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) {
			return -1
		}
		return r
	}, text)
	for _, key := range keys {
		text = strings.ReplaceAll(text, key, hiddenSecret)
	}
	text = secretInURL.ReplaceAllString(text, "://"+hiddenSecret+"@")
	text = secretAuth.ReplaceAllString(text, "$1 "+hiddenSecret)
	text = secretKnown.ReplaceAllString(text, hiddenSecret)
	for _, named := range []*regexp.Regexp{secretWords, secretUser, secretQuery, secretNamed} {
		text = named.ReplaceAllString(text, "${1}"+hiddenSecret)
	}
	text = secretLong.ReplaceAllStringFunc(text, func(word string) string {
		has := func(set string) bool { return strings.ContainsAny(word, set) }
		isMixed := has("abcdefghijklmnopqrstuvwxyz") && has("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
		if has("0123456789") && (isMixed || len(word) >= 24 && has("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")) {
			return hiddenSecret
		}
		return word
	})
	letters := []rune(strings.Join(strings.Fields(text), " "))
	if len(letters) > most {
		return strings.TrimSpace(string(letters[:most-1])) + "…"
	}
	return string(letters)
}
