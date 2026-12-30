package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	askShownWithin    = 30 * time.Second
	askAnsweredWithin = 10 * time.Minute
	renewClaims       = 24 * time.Hour // the broker forgets a thread's topic after 30 days without a word
)

// server is what C3 uses of T3; t3.Client in earnest.
type server interface {
	Call(ctx context.Context, method string, payload, result any) error
	Follow(ctx context.Context, thread string, after int64, handle func(t3.Update) error) error
	Offers() (version string, off map[t3.Feature]string)
	TurnOff(feature t3.Feature, missing string)
	Upload(ctx context.Context, name, mimeType string, data []byte) (t3.Attachment, error)
	Folder(ctx context.Context, thread t3.Thread) (string, error)
	Shell() (t3.Shell, error)
	ProcessAmong(ctx context.Context, pids []int) (int, error)
}

// runner serves every thread that is connected to a chat.
type runner struct {
	server server
	store  *store
	home   string // T3's folder
	ctx    context.Context
	failed chan error // ends the process; C3's broker starts it again
	delay  time.Duration
	limit  time.Duration // for connecting a thread: nothing else goes on meanwhile

	working   sync.WaitGroup
	importing sync.Mutex // one terminal session at a time, or a second tap would make a second thread of it

	mu             sync.Mutex
	members        map[string]*member
	drivers        map[string]string // the kind of each of T3's agents, by its instance
	knownProviders []provider        // T3's agents as last seen from server.getConfig
	trouble        func(*member)     // tells a chat what is wrong with T3 as a whole; nil: nothing
}

func newRunner(ctx context.Context, server server, store *store) *runner {
	return &runner{server: server, store: store, ctx: ctx, failed: make(chan error, 1), delay: time.Second, limit: 10 * time.Second, members: map[string]*member{}, drivers: map[string]string{}}
}

func (r *runner) fail(err error) {
	select {
	case r.failed <- err:
	default:
	}
}

// member is one connected thread, with a broker connection of its own, so that the broker keeps each
// thread's topic, cards and queue apart as it does with sessions.
type member struct {
	*runner
	*conversation                 // its fields are under the store's lock
	ctx           context.Context // ends with the thread
	stop          context.CancelFunc
	session       *adaptercore.Session
	conn          *ipc.Conn
	hasTools      atomic.Bool              // C3's tools are known to work in this thread
	oldTools      process                  // gives its agent the tools of an older C3, if one does; under the store's lock
	asked, caught atomic.Int64             // looks at the broker's queue, for messages that weren't pushed: due and done
	stuck         map[lane]bool            // whose messages wait there behind a voice note without words
	idleTold      time.Time                // what the broker was last told of idleSince
	took          []ipc.FetchReceiptMember // what the broker was last told to take from its queue
	protocol      int                      // the broker's

	caps map[string]*c3types.Capabilities // of the channels that the broker told of, by name; under the store's lock

	pushed          []*ipc.InboundMsg          // not handed over yet; under the store's lock
	wakes           []pendingWake              // OpSessionAwake waiting behind pushes that arrived before it; under the store's lock
	isKnown         bool                       // T3 has told what the thread holds
	isClaimed       bool                       // the broker has said which chats it has, if any
	blocked         *t3.CallError              // why it doesn't
	hasWork         chan struct{}              // a message to T3, or a change that may let one through
	hasWords        chan struct{}              // something in the outbox
	awaySince       time.Time                  // messages wait and T3 isn't there
	lastUsed        time.Time                  // by its agent's tools, or for /t3
	reports         map[string]report          // of the thread's calls, by their ids (witness.go); under the store's lock
	queuedNoted     map[string]ipc.T3QueuedMsg // last waiting-card state sent to broker, by chat route; under the store's lock
	seededQueued    map[string]bool            // queued run IDs already present in the first live snapshot; under the store's lock
	goneQueued      map[string]bool            // queued run IDs that C3 took out or sent on, until T3 shows it; under the store's lock
	heldCard        string                     // the chat route whose waiting card stays as it is just now; under the store's lock
	hasSeenCurrent  bool                       // true once the initial live snapshot has been processed; under the store's lock
	notedMsgs       map[string]bool            // message IDs dispatched solely from isNoted events; under the store's lock
	canQueueCard    bool                       // the broker accepts CapabilityT3Queued
	canPermSession  bool                       // the broker accepts CapabilityPermSession
	canT3Policy     bool                       // the broker accepts CapabilityT3Policy
	approvalTimeout time.Duration              // how long an approval card may wait, by the broker's OpT3Config; 0: for good; under the store's lock
	isSendingOn     bool                       // C3 is having the agent go on after a timeout (timeout.go); under the store's lock
	nonOwnerSending int                        // in-flight non-owner message dispatches; under the store's lock
	policyMu        sync.Mutex                 // serializes OpT3Policy writes, seqs, and ack waiters
	policyTold      *bool                      // last AllowAgyPolicy sent to broker; guarded by policyMu
	policySeq       uint64                     // monotonic sequence for OpT3Policy; guarded by policyMu
	policyAckedSeq  uint64                     // highest seq acknowledged by broker; guarded by policyMu
	policyAckedVal  bool                       // AllowAgyPolicy acknowledged at policyAckedSeq; guarded by policyMu
	policyWaiters   map[uint64]chan struct{}   // closed when broker acks seq >= key; guarded by policyMu
	hookReplyCount  map[string]int             // pending hook-approved non-media c3_t3.reply counts by run ID; under store's lock
	cards
	teller
}

type pendingWake struct {
	since  time.Time
	behind []*ipc.InboundMsg
}

func wake(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

func (m *member) isBehind() bool { return m.asked.Load() != m.caught.Load() }

func (m *member) locked(read func()) {
	m.store.Lock()
	defer m.store.Unlock()
	read()
}

// change changes the thread's state and saves it, if it was. Without a saved state C3 would repeat itself
// after a restart, so it stops instead.
func (m *member) change(edit func()) error {
	var err error
	var isChanged bool
	m.locked(func() {
		edit()
		if a, mode := m.Access, m.view.thread.RuntimeMode; m.Strict != "" && mode != "" && mode != fullMode && !m.hasYes() && (a == nil || !a.IsInDoubt && !a.IsUntold) {
			m.Strict, m.isChanged = "", true // full access is off, and nobody promised it
		}
		if isChanged = m.isChanged; isChanged {
			m.isChanged, err = false, m.store.save()
		}
	})
	if err != nil {
		m.fail(err)
	}
	if isChanged { // speak looks here itself, so a wake for nothing would never end
		wake(m.hasWords)
	}
	return err
}

// places are the chats that the broker holds for the thread, by their routes. Not under the store's lock.
func (m *member) places() map[string]ipc.RouteRef {
	m.session.RouteMu.Lock()
	defer m.session.RouteMu.Unlock()
	places := map[string]ipc.RouteRef{}
	for _, route := range m.session.Routes {
		places[ipc.RouteID(route.Channel, route.ChatID, route.TopicID)] = route
	}
	return places
}

// only has a tool call go to this chat or nowhere: the broker may have moved the thread already.
func (chat *chatState) only(arguments map[string]any) map[string]any {
	arguments["channel"], arguments["only_route"] = chat.Route, chat.Route
	return arguments
}

// capabilities are what a chat's channel can show.
func (m *member) capabilities(chat *chatState) (known c3types.Capabilities) {
	m.locked(func() {
		if caps := m.caps[chat.channel()]; caps != nil {
			known = *caps
		}
	})
	return known
}

func resultText(result *mcp.CallToolResult) string {
	var texts []string
	for _, content := range result.Content {
		if text, isText := content.(*mcp.TextContent); isText {
			texts = append(texts, text.Text)
		}
	}
	return strings.Join(texts, "\n")
}

// longestID is what the broker takes as a thread's id.
const longestID = 200

var errLongID = errors.New("t3: C3 can't connect this thread: its id is too long")

// connect serves a thread from now on. Its chats come from the broker's store, or from a later attach.
func (r *runner) connect(id string) (*member, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if m := r.members[id]; m != nil {
		m.locked(func() { m.lastUsed = time.Now() })
		return m, nil
	}
	if len(id) > longestID {
		return nil, errLongID
	}
	ctx, stop := context.WithCancel(r.ctx)
	limit := time.AfterFunc(r.limit, stop)
	defer limit.Stop()
	m := &member{runner: r, ctx: ctx, stop: stop, hasWork: make(chan struct{}, 1), hasWords: make(chan struct{}, 1), lastUsed: time.Now(), cards: newCards(), caps: map[string]*c3types.Capabilities{}, teller: teller{tales: map[string]tale{}}}
	m.locked(func() {
		m.conversation = newConversation(r.store.thread(id))
		m.id, m.LeftAt, m.anewWait = id, time.Now(), 5*r.delay
	})
	if m.Folder == "" {
		folder, err := m.findFolder()
		if err == nil {
			err = m.change(func() { m.Folder, m.isChanged = folder, true })
		}
		if err != nil {
			stop()
			return nil, err
		}
	}
	err := m.connectThread()
	if !limit.Stop() {
		err = errors.New("t3: C3's broker took too long to answer")
	}
	if err != nil {
		stop()
		return nil, err
	}
	r.members[id] = m
	m.locked(func() { m.LeftAt = time.Time{}; m.asksOnce() })
	if r.trouble != nil {
		r.trouble(m)
	}
	r.working.Go(m.watch)
	r.working.Go(m.deliver)
	r.working.Go(m.speak)
	r.working.Go(m.watchCards)
	r.working.Go(m.showTyping)
	r.working.Go(m.showWork)
	return m, nil
}

// findFolder asks T3 where a thread's agent works.
func (m *member) findFolder() (string, error) {
	var known struct{ Thread t3.Thread }
	if err := m.server.Call(m.ctx, "orchestration.getThreadProjection", map[string]string{"threadId": m.id}, &known); err != nil {
		return "", err
	}
	return m.server.Folder(m.ctx, known.Thread)
}

// threadCapability is the broker's word that it keeps the threads of one process apart.
const threadCapability = "threads:1"

// connectThread makes the thread's broker connection and takes back the chats it had.
func (m *member) connectThread() error {
	conn, err := dialBroker()
	if err != nil {
		return err
	}
	session := adaptercore.NewSession("t3")
	m.session, m.conn = &session, conn
	context.AfterFunc(m.ctx, func() { _ = m.conn.Close() })
	hello := struct {
		ipc.HelloMsg
		Thread string `json:"thread"`
	}{ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", Build: buildidentity.Current(), PID: os.Getpid(), CWD: m.Folder, Capabilities: []string{threadCapability, ipc.CapabilityRoutes, ipc.CapabilityWork, ipc.CapabilityT3Queued, ipc.CapabilityPermSession, ipc.CapabilityT3Policy, ipc.CapabilityT3Config},
		RenderState: ipc.RenderCapable, ProtocolVersion: ipc.ProtocolVersion}, m.id}
	var ack ipc.HelloAckMsg
	if err := errors.Join(m.conn.WriteJSON(hello), m.read(&ack)); err != nil {
		return err
	}
	if !slices.Contains(ack.AcceptedCapabilities, threadCapability) {
		_ = m.conn.Close()
		return errors.New("t3: the running broker can't keep T3's threads apart; restart it with this version of C3")
	}
	if !slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityRoutes) {
		_ = m.conn.Close()
		return errors.New("t3: the running broker doesn't say which chats a T3 thread has; restart it with this version of C3")
	}
	if ack.Capabilities != nil {
		m.locked(func() { m.caps[ack.Capabilities.Channel] = ack.Capabilities })
	}
	m.protocol, m.isHeard, m.canQueueCard, m.canPermSession, m.canT3Policy = ack.ProtocolVersion, slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityWork), slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityT3Queued), slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityPermSession), slices.Contains(ack.AcceptedCapabilities, ipc.CapabilityT3Policy)
	m.session.BrokerVersion.Store(int64(ipc.PeerProtocolVersion(ack.ProtocolVersion)))
	if err := m.claim(); err != nil {
		return err
	}
	m.working.Go(m.listen)
	return nil
}

func (m *member) read(answer any) error {
	raw, err := m.conn.ReadFrame()
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, answer)
}

// claim has the broker give back the thread's chats, and remember them for longer. One without a chat asks for none.
func (m *member) claim() error {
	var isLoose bool
	if m.locked(func() { isLoose = len(m.Chats) == 0; m.isClaimed = isLoose }); isLoose {
		return nil
	}
	return m.askWhichChats()
}

func (m *member) askWhichChats() error {
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Second)
	defer cancel()
	return m.conn.WriteJSONContext(ctx, ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: m.id, CWD: (served{m}).Folder()})
}

// listen takes what the broker sends, until it goes.
func (m *member) listen() {
	for {
		raw, err := m.conn.ReadFrame()
		if err != nil {
			m.failPolicyWaiters()
			m.session.WakePendingWithErr(cutOffText)
			m.session.WakeAsks(cutOffText)
			if m.ctx.Err() != nil {
				return
			}
			m.fail(fmt.Errorf("t3: the broker's connection ended: %w", err))
			return
		}
		op, err := ipc.PeekOp(raw)
		if err != nil {
			continue
		}
		switch op {
		case ipc.OpInbound:
			var push ipc.InboundMsg
			switch err := json.Unmarshal(raw, &push); {
			case err != nil:
			case push.Inbound.Kind != c3types.InboundSystem:
				m.locked(func() {
					m.pushed = append(m.pushed, &push)
					if chat := m.chatOf(&push.Inbound); chat != nil && chat.StoppedAt != 0 && !isDirectSleepCommand(&push) { // it may let go what waits in the broker's queue
						m.asked.Add(1)
					}
				})
				wake(m.hasWork)
			case push.Inbound.Event != nil && push.Inbound.Event.System != nil && strings.HasPrefix(push.Inbound.Event.System.Title, spokenTitle):
				_ = m.change(func() {
					if chat := m.chatOf(&push.Inbound); chat != nil {
						chat.Spoken, m.isChanged = strings.TrimPrefix(push.Inbound.Event.System.Title, spokenTitle), true
					}
				})
			case push.Inbound.Event != nil && push.Inbound.Event.System != nil && slices.Contains(otherChats, push.Inbound.Event.System.Title):
				m.lost(push.Inbound.Event.System.Route)
				m.syncPolicy()
				_ = m.askWhichChats() // the rest is for terminals
			}
		case ipc.OpRecoverSessionResult:
			var recovered ipc.RecoverSessionResp
			switch err := json.Unmarshal(raw, &recovered); {
			case err != nil || recovered.Err != "":
			default:
				m.locked(func() { maps.Copy(m.caps, recovered.ChannelCaps) })
				m.setRoute(recovered.Routes, recovered.Output)
				_ = m.change(func() { // one that was closed counts anew when it is opened again
					for _, chat := range m.Chats {
						if !slices.ContainsFunc(recovered.InTerminals, func(open ipc.T3Session) bool { return open.ID == chat.Told["terminal"] }) {
							m.untell(chat, "terminal")
						}
					}
				})
				m.wokeAt(recovered.AwakeSince) // before the look at what waits
				if len(recovered.Routes) > 0 { // only now, or the look would miss a new chat's queue
					m.asked.Add(1)
				}
				wake(m.hasWords)
			}
			m.locked(func() { m.isClaimed = true })
			m.syncPolicy()
			wake(m.hasWork)
			wake(m.hasNews)
			if len(recovered.InTerminals) > 0 {
				m.working.Go(func() { m.warnOfTerminal(recovered.InTerminals) })
			}
		case ipc.OpSessionAwake:
			var awake ipc.SessionAwakeMsg
			if json.Unmarshal(raw, &awake) == nil {
				var isQueued bool
				m.locked(func() {
					var behind []*ipc.InboundMsg
					for _, push := range m.pushed {
						if isDirectSleepCommand(push) {
							behind = append(behind, push)
						}
					}
					if len(behind) > 0 || len(m.wakes) > 0 {
						m.wakes = append(m.wakes, pendingWake{since: awake.Since, behind: behind})
						isQueued = true
					}
				})
				if !isQueued {
					m.wokeAt(awake.Since)
					m.asked.Add(1)
				}
				wake(m.hasWork)
			}
		case ipc.OpAttached:
			m.session.DispatchAttached(raw, func(attached ipc.AttachedMsg) {
				routes, output := adaptercore.AttachedRoutes(attached)
				m.session.SetRouteStateLocked(routes, output)
				_ = m.change(func() {
					route := ipc.RouteID(attached.Channel, attached.ChatID, attached.TopicID)
					if chat := m.chatAt(route); chat != nil && chat.isLeaving { // so it had gone before this
						m.giveUp(chat)
					}
					m.syncChats(routes)
					maps.Copy(m.caps, attached.ChannelCaps)
					chat := m.chatAt(route)
					if chat == nil {
						return
					}
					switch {
					case chat.isTelegram():
						chat.NeedsSheet = chat.NeedsSheet || attached.Notice != chat.Notice // the agent still has what it was told
						chat.Notice = attached.Notice
					case chat.isBoard() && attached.Notice != "": // a board's holds its rules, beside its link and its first page
						chat.NeedsSheet, chat.Agent, chat.SheetReply = false, m.view.thread.ModelSelection.InstanceID, sheetReplyDirect
						chat.SheetDigest = sheetDigest(channel.BoardRules(chat.selector(), true), sheetReplyDirect, true)
					}
					if !attached.AlreadyAttached {
						chat.posted = nil
						m.askAgain(chat)
					}
				})
				m.asked.Add(1)
				_ = m.claim() // the broker remembers a chat under the id that this brings
				wake(m.hasWork)
				wake(m.hasNews)
			})
			m.syncPolicy()
		case ipc.OpToolResult:
			m.session.DispatchToolResult(raw)
		case ipc.OpReleaseResult:
			m.session.DispatchReleaseResult(raw, func(released ipc.ReleaseResp) { m.setRouteLocked(released.Routes, released.Output) })
			m.syncPolicy()
			wake(m.hasNews) // what was open there goes elsewhere
		case ipc.OpSetOutputRouteResult:
			m.session.DispatchSetOutputRouteResult(raw)
		case ipc.OpTopicsList:
			m.session.DispatchTopicsList(raw)
		case ipc.OpFetchQueueResult:
			m.session.DispatchFetchQueueResult(raw)
		case ipc.OpRetranscribeResult:
			m.session.DispatchRetranscribeResult(raw)
		case ipc.OpAskRegistered:
			m.session.DispatchAskRegistered(raw)
			m.takeCardFrame(raw)
		case ipc.OpAskResult:
			m.session.DispatchAskResult(raw)
			m.takeCardFrame(raw)
		case ipc.OpPermissionVerdict:
			m.takeCardFrame(raw)
		case ipc.OpAskReported:
			m.takeReport(raw)
		case ipc.OpT3PolicyAck:
			var ack ipc.T3PolicyAckMsg
			if json.Unmarshal(raw, &ack) == nil {
				m.notePolicyAck(ack.Seq, ack.AllowAgyPolicy)
			}
		case ipc.OpT3Config:
			m.takeConfig(raw)
		case ipc.OpT3HookReply:
			m.locked(func() {
				if run := m.currentRun(); run != "" {
					if m.hookReplyCount == nil {
						m.hookReplyCount = map[string]int{}
					}
					m.hookReplyCount[run]++
				}
			})
		case ipc.OpError:
			var refused ipc.ErrorMsg
			_ = json.Unmarshal(raw, &refused)
			m.session.FailPendingRouteResults(refused.Err)
			log.Printf("t3: the broker says: %s", refused.Err)
		default:
			log.Printf("t3: ignoring unknown op %q from the broker", op)
		}
	}
}

// otherChats are the titles of the broker's events that say that the thread holds other chats now.
var otherChats = []string{"Output route changed", "Route taken", "Board closed", "Board handed over"}

// spokenTitle begins the web chat's event that says whether replies are read aloud there. ON or OFF follows.
const spokenTitle = "Spoken replies "

func (m *member) setRoute(routes []ipc.RouteRef, output *ipc.RouteRef) {
	m.session.RouteMu.Lock() // no release comes in between
	defer m.session.RouteMu.Unlock()
	m.setRouteLocked(routes, output)
}

func (m *member) setRouteLocked(routes []ipc.RouteRef, output *ipc.RouteRef) {
	m.session.SetRouteStateLocked(routes, output)
	_ = m.change(func() { m.syncChats(routes) })
}

// lost holds back what comes from a chat and goes there, by its route, until the broker has said which chats the thread
// has: the news can be late, and the chat be back already.
func (m *member) lost(route string) {
	m.session.RouteMu.Lock()
	defer m.session.RouteMu.Unlock()
	is := func(held ipc.RouteRef) bool { return ipc.RouteID(held.Channel, held.ChatID, held.TopicID) == route }
	routes, output := slices.DeleteFunc(slices.Clone(m.session.Routes), is), m.session.OutputRoute
	if output != nil && is(*output) {
		output = nil
	}
	m.session.SetRouteStateLocked(routes, output)
	m.locked(func() {
		if chat := m.chatAt(route); chat != nil {
			chat.isLeaving = true
		}
	})
}

// syncChats makes Chats the set that the broker says the thread holds. A new chat begins with a state of its own. A lost
// one takes its state along, so that nothing of it can go to another. The caller holds RouteMu and the store's lock.
func (m *member) syncChats(routes []ipc.RouteRef) {
	place := map[string]int{"telegram": -2, "web": -1} // then boards, by number
	routes = slices.SortedFunc(slices.Values(routes), func(a, b ipc.RouteRef) int {
		return cmp.Or(cmp.Compare(place[a.Channel], place[b.Channel]), cmp.Compare(a.ChatID, b.ChatID))
	})
	var chats []*chatState
	for _, route := range routes {
		id := ipc.RouteID(route.Channel, route.ChatID, route.TopicID)
		chat := m.chatAt(id)
		if unnamed := m.chatAt(""); chat == nil && unnamed != nil && route.Channel == "telegram" { // an older C3 had no others
			chat, unnamed.Route, m.isChanged = unnamed, id, true
		} else if chat == nil {
			chat, m.isChanged = m.takeBack(id), true
			m.working.Go(m.hearTrouble)
		}
		chat.isLeaving = false
		if route.Name != "" && chat.Name != route.Name {
			chat.Name, m.isChanged = route.Name, true
		}
		m.Lost = slices.DeleteFunc(m.Lost, func(name string) bool { return name == chat.fullName() })
		chats = append(chats, chat)
	}
	for _, chat := range slices.Backward(slices.Clone(m.Chats)) { // Telegram last, so that it is remembered longest
		if !slices.Contains(chats, chat) {
			m.giveUp(chat)
		}
	}
	m.Chats = chats
}

func (m *member) giveUp(chat *chatState) {
	for _, line := range chat.Outbox {
		if !line.IsTrying {
			m.passOn(line)
		}
	}
	m.lose(chat)
	m.forget(chat)
	m.Chats = slices.DeleteFunc(slices.Clone(m.Chats), func(other *chatState) bool { return other == chat })
}

// hearTrouble tells what is wrong with T3 to a chat that came after it was found.
func (m *member) hearTrouble() {
	m.runner.mu.Lock()
	defer m.runner.mu.Unlock()
	if m.trouble != nil {
		m.trouble(m)
	}
}

// forget drops what the thread itself keeps for a chat that it has lost. The broker still has the messages.
func (m *member) forget(chat *chatState) {
	m.isChanged = true
	if chat.Route != "" {
		remember(&m.Lost, chat.fullName())
	}
	m.pushed = slices.DeleteFunc(m.pushed, func(push *ipc.InboundMsg) bool { return routeOf(&push.Inbound) == chat.Route })
	if m.Output == chat.Route {
		m.Output = ""
	}
	if m.PendingModel != nil && m.PendingModel.Chat == chat.Route {
		m.PendingModel = nil
	}
	if m.PendingTimeoutCont != nil && m.PendingTimeoutCont.Route == chat.Route {
		m.PendingTimeoutCont = nil
	}
	clear(chat.tapped)
	if chat.isTelegram() { // only there are cards for approvals
		m.overtaking = ""
		m.endYes()
	}
}

// disconnect ends C3's part in a thread that is no more, or that nobody needs. Without the release the broker would hold its chats
// and its cards for as long as this process lives. Messages that wait stay in the broker's queue. isOver is false if
// somebody needs it after all.
func (m *member) disconnect(isDeleted bool) (isOver bool) {
	m.showCards() // each says how it ended, before the broker closes the rest
	m.mu.Lock()
	defer m.mu.Unlock() // the next connect finds what stays
	if !isDeleted && !m.isIdle() {
		return false
	}
	_ = m.conn.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease})
	m.session.PeekPendingCount(m.conn, 5*time.Second) // once this is answered, the release was read
	m.stop()
	delete(m.members, m.id)
	m.locked(func() {
		left := m.alone()
		if m.store.threads[m.id] = left; left == nil || m.view.thread.DeletedAt != "" {
			delete(m.store.threads, m.id)
		}
		if err := m.store.save(); err != nil {
			m.fail(err)
		}
	})
	return true
}

var errSeeded = errors.New("seeded")

// watch keeps the conversation as T3 has it. After a restart it first looks at the whole thread, for what
// went before, and then takes each event since the last saved one as if it had just come.
func (m *member) watch() {
	for m.ctx.Err() == nil {
		var after int64
		m.locked(func() { after = m.Sequence })
		var err error
		if after > 0 && !m.isKnown {
			err = m.server.Follow(m.ctx, m.id, 0, func(update t3.Update) error {
				if update.Lost {
					m.locked(func() { m.blocked = nil })
					return nil
				}
				m.locked(func() {
					for _, event := range update.Events {
						m.put(event.Record)
					}
				})
				return errSeeded
			})
			if errors.Is(err, errSeeded) {
				m.refreshSeededFolder()
			}
		}
		if err == nil || errors.Is(err, errSeeded) {
			err = m.server.Follow(m.ctx, m.id, after, m.take)
		}
		m.locked(func() { m.isCurrent = false })
		m.syncPolicy()
		var refused *t3.CallError
		if errors.As(err, &refused) {
			_ = m.change(func() {
				if m.blocked = refused; refused.HasNoThread {
					m.view.thread.DeletedAt = "while C3 wasn't there"
					m.noteDeleted()
				}
			})
			wake(m.hasWork)
		} else {
			m.locked(func() { m.blocked = nil })
			if m.ctx.Err() == nil {
				log.Printf("t3: following thread %s: %v", m.id, err)
			}
		}
		m.rest(30 * m.delay)
	}
}

func (m *member) resolveFolder(thread t3.Thread) (string, error) {
	if thread.WorktreePath != "" {
		return thread.WorktreePath, nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, 5*time.Second)
	defer cancel()
	if thread.ProjectID == "" {
		var known struct{ Thread t3.Thread }
		if err := m.server.Call(ctx, "orchestration.getThreadProjection", map[string]string{"threadId": m.id}, &known); err != nil {
			return "", err
		}
		thread = known.Thread
	}
	return m.server.Folder(ctx, thread)
}

func (m *member) refreshSeededFolder() {
	var thread t3.Thread
	m.locked(func() { thread = m.view.thread })
	if thread.WorktreePath == "" && thread.ProjectID == "" {
		return
	}
	folder, err := m.resolveFolder(thread)
	_ = m.change(func() {
		if err != nil || folder == "" {
			m.folderStale = true
			return
		}
		m.folderStale = false
		if folder != m.Folder {
			m.Folder, m.isChanged = folder, true
		}
	})
}

func (m *member) take(update t3.Update) error {
	version, off := m.server.Offers()
	if !update.Snapshot && slices.ContainsFunc(update.Events, func(event t3.Event) bool {
		item, isItem := event.Record.(*t3.TurnItem)
		return isItem && isLimit(*item)
	}) {
		m.lookAtLimits()
	}
	var refreshedFolder string
	var folderChecked, folderFailed bool
	if !update.Lost {
		var next *t3.Thread
		for _, event := range update.Events {
			if thread, isThread := event.Record.(*t3.Thread); isThread {
				next = thread
			}
		}
		var prev t3.Thread
		var curFolder string
		var curStale bool
		m.locked(func() { prev, curFolder, curStale = m.view.thread, m.Folder, m.folderStale })
		var target *t3.Thread
		switch {
		case next != nil:
			changed := next.WorktreePath != prev.WorktreePath || next.ProjectID != prev.ProjectID
			mismatch := next.WorktreePath != "" && filepath.Clean(next.WorktreePath) != filepath.Clean(curFolder)
			if changed || mismatch || curStale {
				target = next
			}
		case curStale:
			target = &prev
		}
		if target != nil {
			folderChecked = true
			if target.WorktreePath != "" {
				refreshedFolder = target.WorktreePath
			} else if target.ProjectID != "" || prev.WorktreePath != "" || curStale {
				folder, err := m.resolveFolder(*target)
				if err != nil || folder == "" {
					folderFailed = true
				} else {
					refreshedFolder = folder
				}
			}
		}
	}
	var isCurrent bool
	var idleSince time.Time
	err := m.change(func() {
		if m.isCurrent = !update.Lost && (m.isCurrent || update.Snapshot || update.Events == nil); update.Lost {
			m.blocked, m.wasLost = nil, true
			return
		}
		m.isMuted = off[t3.Forwarding] != ""
		m.noteEarlier(update)
		m.noteOwners(update)
		m.apply(update, time.Now())
		if !m.hasSeenCurrent && m.isCurrent {
			m.hasSeenCurrent = true
			if m.seededQueued == nil {
				m.seededQueued = map[string]bool{}
			}
			for id, run := range m.runs {
				if run.Status == "queued" {
					m.seededQueued[id] = true
				}
			}
		}
		if folderChecked {
			switch {
			case folderFailed:
				m.folderStale = true
			case refreshedFolder != "":
				m.folderStale = false
				if refreshedFolder != m.Folder {
					m.Folder, m.isChanged = refreshedFolder, true
				}
			}
		}
		m.noteResolvedDenials(update)
		for _, chat := range m.Chats {
			if m.isMuted {
				m.tell(chat, "forwarding", version, "T3 is now "+version+", and this C3 can't tell which answers are for this chat. Read them in T3.")
			}
		}
		for _, chat := range slices.Concat(m.Chats, m.Past) {
			if chat.Trying != nil {
				if _, hasLanded := m.messages[messagePrefix+chat.Trying.ID]; hasLanded {
					m.landed(*chat.Trying)
				}
			}
		}
		if m.view.thread.DeletedAt != "" {
			m.noteDeleted()
		}
		m.blocked, isCurrent, idleSince = nil, m.isCurrent, m.idleSince()
	})
	if isCurrent { // until then T3 tells again what went before
		if !idleSince.Equal(m.idleTold) {
			m.idleTold = idleSince
			_ = m.conn.WriteJSON(ipc.SessionIdleMsg{Op: ipc.OpSessionIdle, Since: idleSince})
		}
		m.locked(func() { m.isKnown = true }) // only now, as the broker must know first whether the thread sleeps
	}
	m.syncPolicy()
	wake(m.hasWork)
	wake(m.hasNews)
	wake(m.hasWords) // files wait for what T3 says
	return err
}

// lookAtLimits asks T3 for the limits of the agent's account, before the turn's end is told.
func (m *member) lookAtLimits() {
	ctx, cancel := context.WithTimeout(m.ctx, 5*time.Second)
	defer cancel()
	providers, _ := m.providers(ctx)
	m.locked(func() {
		m.limits = nil
		for _, p := range providers {
			if p.InstanceID == m.view.thread.ModelSelection.InstanceID {
				m.limits = p.UsageLimits.Windows
			}
		}
	})
}

// noteEarlier notes what waits as a question comes: it was written before, so it is no answer to it.
func (m *member) noteEarlier(update t3.Update) {
	for _, event := range update.Events {
		request, isRequest := event.Record.(*t3.Request)
		if update.Snapshot || !isRequest || request.Kind != "user_input" || request.Status != "pending" || m.requests[request.ID].ID != "" {
			continue
		}
		for _, push := range m.pushed {
			for _, key := range keysOf(&push.Inbound) {
				remember(&m.earlier, key)
			}
		}
	}
}

func (m *member) noteDeleted() {
	for _, chat := range m.Chats {
		m.tell(chat, "deleted", m.id, "This T3 thread was deleted. `/t3` picks another.")
	}
}

func (m *member) rest(pause time.Duration) {
	select {
	case <-m.ctx.Done():
	case <-time.After(pause):
	}
}

// deliver hands over the chats' messages, one after another. One that T3 doesn't take yet stays first, and
// the broker keeps it until it is told otherwise.
func (m *member) deliver() {
	pause := m.delay
	for m.ctx.Err() == nil {
		before := m.situation()
		isWaiting, err := m.deliverNext()
		if !isWaiting {
			select {
			case <-m.ctx.Done():
			case <-m.hasWork:
			}
			continue
		}
		if err == nil {
			pause = m.delay
			continue
		}
		m.hold(err)
		m.restUnlessNews(before, pause)
		longest := 10 * m.delay
		if errors.Is(err, errFull) || errors.Is(err, errModelWait) || errors.As(err, new(*t3.CallError)) { // T3 writes down each refusal
			longest *= 6
		}
		pause = min(2*pause, longest)
	}
}

// deliverNext hands over what is next, if anything waits, and tells the broker. In between nobody else may let go of the
// chats: the broker would give the message out again.
func (m *member) deliverNext() (isWaiting bool, err error) {
	m.handing.Lock()
	defer m.handing.Unlock()
	m.takeAnswers(m.ctx)
	var isPushed, isKnown, isClaimed bool
	var blocked *t3.CallError
	var beforeWake []*ipc.InboundMsg
	var readyWakes []time.Time
	m.locked(func() {
		isKnown, isClaimed, blocked = m.isKnown, m.isClaimed, m.blocked
		for len(m.wakes) > 0 {
			behind := slices.DeleteFunc(m.wakes[0].behind, func(push *ipc.InboundMsg) bool {
				return !slices.Contains(m.pushed, push)
			})
			if len(behind) > 0 {
				m.wakes[0].behind = behind
				beforeWake = behind
				break
			}
			readyWakes = append(readyWakes, m.wakes[0].since)
			m.wakes = m.wakes[1:]
		}
		isPushed = len(m.pushed) > 0
		if len(beforeWake) == 0 && slices.ContainsFunc(m.pushed, func(push *ipc.InboundMsg) bool { return m.stuck[m.laneOf(&push.Inbound)] }) {
			m.asked.Add(1) // or it would go ahead of what waits behind a voice note
		}
	})
	for _, since := range readyWakes {
		m.wokeAt(since)
		m.asked.Add(1)
	}
	var modelWait error
	if isKnown && isClaimed {
		modelWait = m.tryPendingModel(m.ctx)
	}
	isBehind := m.isBehind()
	switch {
	case !isPushed && !isBehind:
		return modelWait != nil, modelWait
	case !isKnown && blocked == nil, !isClaimed: // the broker's answer brings a look at what waited before
		return false, nil
	case !isKnown:
		return true, blocked
	case len(beforeWake) > 0:
		return true, m.handOverPushed(m.ctx, beforeWake)
	case isBehind:
		return true, m.catchUp(m.ctx)
	}
	return true, m.handOverPushed(m.ctx, nil)
}

// isDirectSleepCommand reports whether push is an unqueued command sent straight through while asleep.
func isDirectSleepCommand(push *ipc.InboundMsg) bool {
	if push.Covered != 0 || len(push.Inbound.Attachments) > 0 || !isOwn(push.Inbound) {
		return false
	}
	word, rest := commandOf(&push.Inbound)
	switch strings.ToLower(word) {
	case "stop", "model", "effort", "options", "web", "compact":
		return true
	case "new", "clear":
		return rest == ""
	}
	return false
}

// handOverPushed hands over one pushed message: the first, or if that has to wait, the first of another chat or of
// somebody else in the chat. When only is set, only pushes from that slice are considered (those that arrived before a wake).
func (m *member) handOverPushed(ctx context.Context, only []*ipc.InboundMsg) error {
	var due []*ipc.InboundMsg
	m.locked(func() {
		source := only
		if source == nil {
			source = m.pushed
		}
		found := map[lane]bool{}
		for _, push := range source {
			isDirect := isDirectSleepCommand(push)
			if from := m.laneOf(&push.Inbound); !found[from] && (isDirect || !m.isStopped(&push.Inbound)) {
				found[from], due = true, append(due, push)
			}
		}
		slices.SortStableFunc(due, func(a, b *ipc.InboundMsg) int { return cmp.Compare(m.notTrying(&a.Inbound), m.notTrying(&b.Inbound)) })
	})
	var held error
	var hadDirect, unblockedWake bool
dueLoop:
	for _, push := range due {
		isDirect := isDirectSleepCommand(push)
		hadDirect = hadDirect || isDirect
		var err error
		if isDirect {
			err = m.handOverWith(ctx, []c3types.Inbound{push.Inbound}, true)
		} else {
			err = m.handOverOrStop(ctx, []c3types.Inbound{push.Inbound}, nil)
		}
		switch {
		case err == nil:
			m.finish(push)
			return nil
		case errors.Is(err, errElsewhere): // its own chat's queue still has it
			m.drop(push)
		case !m.mayPass(err):
			held = err
			break dueLoop
		}
		m.hold(err)
		held = err
		if isDirect {
			m.locked(func() { // it waits on its own from now on, and holds up no waking
				for i := range m.wakes {
					if slices.Contains(m.wakes[i].behind, push) {
						m.wakes[i].behind = slices.DeleteFunc(slices.Clone(m.wakes[i].behind), func(other *ipc.InboundMsg) bool { return other == push })
						unblockedWake = true
					}
				}
			})
		}
	}
	if hadDirect {
		var stops []*ipc.InboundMsg // a /stop passes a direct command that has to wait
		m.locked(func() {
			for _, push := range m.pushed {
				word, _ := commandOf(&push.Inbound)
				if strings.EqualFold(word, "stop") && len(push.Inbound.Attachments) == 0 && isOwn(push.Inbound) && !slices.Contains(due, push) && !m.isHanded(&push.Inbound) {
					stops = append(stops, push)
				}
			}
		})
		if len(stops) > 0 && m.handOverWith(ctx, []c3types.Inbound{stops[len(stops)-1].Inbound}, true) == nil {
			_ = m.change(func() {
				for _, stop := range stops {
					m.markHanded(keysOf(&stop.Inbound))
				}
			})
			for _, stop := range stops {
				m.finish(stop)
			}
			return nil
		}
	}
	if unblockedWake {
		return nil
	}
	return cmp.Or(held, errHeld)
}

// situation is what a message to T3 may wait for. When it changes, the next try is due.
func (m *member) situation() (now string) {
	m.locked(func() {
		run, stops, blocked := m.runs[m.currentRun()], []int64{}, ""
		if m.blocked != nil {
			blocked = m.blocked.Reason
		}
		for _, chat := range m.Chats {
			stops = append(stops, chat.StoppedAt)
		}
		var pending t3.Model
		if m.PendingModel != nil {
			pending = m.PendingModel.Target
		}
		now = fmt.Sprint(len(m.pushed), len(m.wakes), m.isBehind(), stops, m.isCurrent, blocked, run.ID, run.Status, slices.Sorted(slices.Values(m.taskRuns(0))), m.view.thread, pending)
	})
	return now
}

func (m *member) restUnlessNews(before string, pause time.Duration) {
	for end := time.Now().Add(pause); m.ctx.Err() == nil && time.Now().Before(end); {
		if m.rest(m.delay); m.situation() != before {
			return
		}
	}
}

// finish tells the broker that T3 has what a push covered.
func (m *member) finish(push *ipc.InboundMsg) {
	if push.Covered > 0 {
		_ = m.conn.WriteJSON(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: push.Inbound.MessageID, OK: true, Count: push.Covered, DeliveryToken: push.DeliveryToken})
	}
	m.drop(push)
}

// finishHanded finishes the pushes that T3 has by another way.
func (m *member) finishHanded() {
	var done []*ipc.InboundMsg
	m.locked(func() {
		for _, push := range m.pushed {
			if m.isHanded(&push.Inbound) {
				done = append(done, push)
			}
		}
	})
	for _, push := range done {
		m.finish(push)
	}
}

func (c *conversation) isHanded(in *c3types.Inbound) bool {
	return allOf(keysOf(in), func(key string) bool { return slices.Contains(c.Handed, key) })
}

func (m *member) drop(push *ipc.InboundMsg) {
	m.locked(func() {
		m.pushed = slices.DeleteFunc(m.pushed, func(other *ipc.InboundMsg) bool { return other == push }) // unless the topic went
		if m.stuck[m.laneOf(&push.Inbound)] {
			m.asked.Add(1) // these may be the words that others wait for
		}
	})
}

// lane is whose words a message has, and in which chat. Each has an order of its own: what waits there is in nobody
// else's way.
type lane struct {
	chat *chatState
	mark string // guestMark, pageMark, or none for the owner's own
}

func (m *member) laneOf(in *c3types.Inbound) lane { return lane{m.chatOf(in), markOf(*in)} }

// about is the subject under which the chat is told that messages wait.
func (l lane) about() string { return "held" + l.mark }

// notTrying is 0 for a message that T3 may have already, which goes before all others, and else 1.
func (m *member) notTrying(in *c3types.Inbound) int {
	chat := m.chatOf(in)
	if chat != nil && chat.Trying != nil && slices.ContainsFunc(keysOf(in), func(key string) bool { return slices.Contains(chat.Trying.Keys, key) }) {
		return 0
	}
	return 1
}

// mayPass says whether messages from elsewhere may go in while one waits for err to end.
func (m *member) mayPass(err error) bool {
	isInDoubt := false
	m.locked(func() {
		isInDoubt = slices.ContainsFunc(m.Chats, func(chat *chatState) bool { return chat.Trying != nil && chat.StoppedAt == 0 })
	})
	return !isInDoubt && (errors.As(err, new(*t3.CallError)) ||
		slices.ContainsFunc([]error{errFull, errHeld, errGone, errOther, errElsewhere}, func(one error) bool { return errors.Is(err, one) }))
}

// heldUp is why messages wait.
type heldUp struct {
	lane
	error
}

func (h heldUp) Unwrap() error { return h.error }

// hold says once why messages wait, when waiting alone won't help: in the chat that they came from, or in each if it is
// about the whole thread. What a page sent nobody waits for.
func (m *member) hold(err error) {
	version, _ := m.server.Offers()
	var refused *t3.CallError
	var one heldUp
	_ = m.change(func() {
		chats := m.Chats
		if errors.As(err, &one) {
			chats = []*chatState{one.chat}
		}
		about := one.about()
		if one.mark == pageMark {
			return
		}
		for _, chat := range chats {
			switch {
			case errors.Is(err, errElsewhere), errors.Is(err, errHeld), errors.Is(err, errModelWait): // the broker still has it, or the pick tells for itself
			case m.view.thread.DeletedAt != "": // said already
			case errors.Is(err, errFull):
				m.tell(chat, about, "full access", m.whyFull()+" Your message goes in when it is done.")
			case errors.Is(err, errOldBroker):
				m.tell(chat, about, "broker", "C3's broker is older than its adapter for T3, so your messages wait. Run `c3-broker restart`.")
			case errors.Is(err, errGone):
				m.tell(chat, about, "archived", archivedText)
			case errors.Is(err, errOther):
				m.tell(chat, about, version, "T3 is now "+version+", which this C3 doesn't know yet. Your messages are kept.")
			case errors.As(err, &refused) && m.blocked != nil:
				m.tell(chat, about, refused.Reason, "T3 can't open this thread: "+refused.Reason+" C3 tries again.")
			case errors.As(err, &refused):
				m.tell(chat, about, refused.Reason, "T3 doesn't take your message: "+refused.Reason+" C3 keeps it and tries again.")
			case errors.Is(err, t3.ErrSilent):
				m.tell(chat, about, "silent", "T3 gives no answer to your message. C3 keeps it and tries again.")
			default:
				log.Printf("t3: a message for thread %s waits: %v", m.id, err)
			}
		}
	})
}

// speak sends what is in the outbox, and looks now and then for what should have happened.
func (m *member) speak() {
	_ = m.change(func() {
		for _, chat := range m.Chats {
			if len(chat.Outbox) > 0 && chat.Outbox[0].IsTrying {
				m.doubt(chat)
			}
		}
	})
	ticker := time.NewTicker(10 * m.delay)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			var wakes bool
			_ = m.change(func() { m.tick(time.Now()); wakes = m.canSwitchPending() })
			if wakes {
				wake(m.hasWork)
			}
			if m.noteAway(); m.isIdle() && m.disconnect(false) {
				return
			}
		case <-m.hasWords:
		}
		for isMore := true; isMore && m.ctx.Err() == nil; { // one of each chat in turn
			isMore = false
			var chats []*chatState
			m.locked(func() { chats = m.Chats })
			for _, chat := range chats {
				isMore = m.sendNext(chat) || isMore
			}
		}
		var isDeleted bool // and the chats know
		if m.locked(func() {
			isDeleted = m.view.thread.DeletedAt != "" && !slices.ContainsFunc(m.Chats, func(chat *chatState) bool { return len(chat.Outbox) > 0 })
		}); isDeleted && m.ctx.Err() == nil {
			m.disconnect(true)
			return
		}
	}
}

// sendNext sends the oldest message in a chat's outbox, unless one that couldn't be sent has to wait a while.
func (m *member) sendNext(chat *chatState) (isMore bool) {
	if time.Now().Before(chat.restsTill) {
		return false
	}
	var next outgoing
	var err error // it is due again
	places := m.places()
	saved := m.change(func() {
		if _, isHeld := places[chat.Route]; !isHeld || !m.has(chat) || len(chat.Outbox) == 0 {
			return
		}
		line := &chat.Outbox[0]
		if !m.isKnown && m.blocked == nil && len(line.Images)+len(line.Files) > 0 { // T3 is yet to tell whose turn it was
			return
		}
		if line.Offer != "" {
			if line.isCard || m.isKnown && m.isCurrent && m.hasOffer(chat, line.Offer) {
				wake(m.hasNews) // it stays first until its card is in the chat
				return
			}
			m.close(chat, line.Offer) // the same text doesn't come again as a card
			line.Offer = ""
		}
		line.IsTrying, m.isChanged = true, true
		next, isMore = *line, true
	})
	if !isMore || saved != nil {
		return false
	}
	parts, folder := m.partsOf(chat, next)
	if len(parts) > 1 {
		return m.change(func() { chat.Outbox, m.isChanged = slices.Concat(parts, chat.Outbox[1:]), true }) == nil
	}
	next = parts[0]
	tool, arguments := "reply", chat.only(map[string]any{"text": next.Text})
	if next.IsNotice {
		tool = "notice"
	}
	if next.ReplyTo != 0 {
		arguments["reply_to"] = next.ReplyTo
	}
	if next.IsShared {
		arguments["for_guests"] = next.ForGuests
	}
	if next.IsShared && (next.IsAsking || next.For != nil) {
		arguments["not_for_guests"] = true
	}
	file := slices.Concat(next.Images, next.Files) // one, or none
	if file != nil {
		kind := c3types.MediaFile
		if len(next.Images) > 0 {
			kind = c3types.MediaPhoto
		}
		arguments["media"] = []any{map[string]any{"kind": string(kind), "path": file[0], "inside": folder}}
		arguments["not_for_guests"] = true // the broker knows whether they read the chat by now
	}
	m.tellWork()
	result := m.session.CallTool(m.ctx, m.conn, tool, arguments)
	reason := resultText(result)
	_ = m.change(func() {
		m.isChanged = true
		switch { // if the chat was lost meanwhile, this changes nothing that counts
		case !result.IsError:
			if next.Asks != "" {
				m.came(chat, next.Asks)
			}
		case neverArrived(reason):
			chat.Outbox[0].IsTrying, err = false, errors.New(reason)
			return
		case (next.IsAsking || next.For != nil) && strings.HasPrefix(reason, "nothing was sent: guests"): // since the attach
			chat.HasGuests = true
			wake(m.hasNews)          // for the owner's line
			m.passOn(chat.Outbox[0]) // not next: that may name files as not sent, as guests read here
			if next.ForGuests != "" {
				chat.Outbox[0] = outgoing{Text: next.ForGuests}
				return
			}
		case strings.HasPrefix(reason, "nothing was sent: guests") && file != nil:
			chat.Outbox[0].IsTrying, chat.HasGuests = false, true
			return
		case file != nil && (strings.HasPrefix(reason, "nothing was sent") || strings.Contains(reason, "Bad Request") || strings.Contains(reason, " media file ")):
			why := notSent
			if strings.Contains(reason, "file too large") {
				why = "Too large for the chat"
			}
			next.Text, next.Images, next.Files, next.IsTrying = without(why, file...), nil, nil, false
			chat.Outbox[0] = next
			return
		case strings.HasPrefix(reason, "partial send"):
			chat.Outbox[0] = outgoing{Text: "The rest of this answer didn't arrive; it is in T3.", IsNotice: true}
			return
		default:
			log.Printf("t3: a message of thread %s may not have arrived: %s", m.id, reason)
			if m.doubt(chat) {
				err = errors.New(reason)
			}
			return
		}
		chat.Outbox = chat.Outbox[1:]
		m.pruneDeniedFiles()
	})
	if err == nil {
		chat.pause = 0
		return true
	}
	log.Printf("t3: an answer of thread %s waits: %v", m.id, err)
	chat.pause = min(max(2*chat.pause, m.delay), time.Minute)
	chat.restsTill = time.Now().Add(chat.pause)
	time.AfterFunc(chat.pause, func() { wake(m.hasWords) })
	return false
}

const inDoubt = "A message from this thread may not have arrived here; look in T3."

const (
	notSent   = "Could not be sent"
	notInApp  = "Only Telegram gets files"
	notHere   = "Not sent, as it isn't in the project folder"
	notOwn    = "Not sent without the owner's Allow, as others may be behind it or read it"
	notDenied = "Not sent, as you denied it"
	notAsked  = "Not sent without your Allow, as this work wasn't asked for here"
)

// partsOf is what goes now of an answer, for it can have waited: its words, and each image and file by itself, so that one
// that fails costs no other. The words name those that stay. They go without a question. So each has to be in the folder
// that T3 has for the thread, and the broker opens it through that, and the turn has to be the owner's alone. None goes to
// a chat that may have guests: what one of them wrote before is still in the agent's mind then.
func (m *member) partsOf(chat *chatState, next outgoing) (parts []outgoing, folder string) {
	files := slices.Concat(next.Images, next.Files)
	if files == nil {
		return []outgoing{next}, ""
	}
	var isOwners, isAsked bool
	var denied []string
	var beforeThread t3.Thread
	m.locked(func() {
		isOwners = m.isOwners(next.Run) && !chat.mayHaveGuests()
		isAsked = m.isAskedIn(chat, next.Run)
		denied = m.deniedFiles(next.Run)
		beforeThread = m.view.thread
	})
	folder, err := m.findFolder()
	if err == nil && folder != "" {
		_ = m.change(func() {
			if m.view.thread.WorktreePath != beforeThread.WorktreePath || m.view.thread.ProjectID != beforeThread.ProjectID {
				return
			}
			if m.view.thread.WorktreePath != "" && filepath.Clean(folder) != filepath.Clean(m.view.thread.WorktreePath) {
				return
			}
			if m.folderStale || folder != m.Folder {
				m.folderStale = false
				if folder != m.Folder {
					m.Folder, m.isChanged = folder, true
				}
			}
		})
	}
	why := notHere
	switch {
	case !chat.isTelegram():
		folder, why = "", notInApp
	case !isOwners:
		folder, why = "", notOwn
	case !isAsked:
		folder, why = "", notAsked
	case err != nil:
		why = notSent
	}
	var left, leftDenied []string
	for i, path := range files {
		part := outgoing{IsShared: next.IsShared, Run: next.Run, For: next.For}
		if i < len(next.Images) {
			part.Images = []string{path}
		} else {
			part.Files = []string{path}
		}
		switch {
		case matchesDeniedFile(path, denied):
			leftDenied = append(leftDenied, path)
		case isInside(path, folder):
			parts = append(parts, part)
		default:
			left = append(left, path)
		}
	}
	if leftDenied != nil {
		next.Text = strings.TrimSpace(next.Text + "\n" + without(notDenied, leftDenied...))
	}
	if left != nil {
		next.Text = strings.TrimSpace(next.Text + "\n" + without(why, left...))
	}
	if next.Images, next.Files, next.IsTrying = nil, nil, false; next.Text != "" {
		return slices.Insert(parts, 0, next), folder
	}
	parts[0].ForGuests = next.ForGuests
	return parts, folder
}

// without is the line for files that don't go.
func without(why string, paths ...string) string {
	var names []string
	for _, path := range paths {
		names = append(names, filepath.Base(path))
	}
	return "(" + why + ": " + strings.Join(names, ", ") + ")"
}

// doubt puts a line in the place of a message that may or may not have arrived: a second copy is worse than none.
// The line itself is sent again a few times. isAgain says that it is due again.
func (c *conversation) doubt(chat *chatState) (isAgain bool) {
	c.isChanged = true
	switch doubts := chat.Outbox[0].Doubts; doubts {
	case 5:
		chat.Outbox = chat.Outbox[1:]
		return false
	default:
		chat.Outbox[0] = outgoing{Text: inDoubt, IsNotice: true, Doubts: doubts + 1}
		return doubts > 0
	}
}

// showTyping shows in each chat whose turn is at work that it is. The sign goes by itself after some 5 seconds, so
// nothing has to take it back when the turn ends, or this process or the broker does.
func (m *member) showTyping() {
	for m.ctx.Err() == nil {
		var chats []*chatState
		places, isAsking := m.places(), m.session.IsAsking()
		m.locked(func() {
			for _, chat := range m.Chats {
				if _, isHeld := places[chat.Route]; isHeld && m.isCurrent && !(isAsking && chat.isTelegram()) && m.isTyping(chat) { // only there are questions
					chats = append(chats, chat)
				}
			}
		})
		pause := m.delay
		for _, chat := range chats {
			if !m.capabilities(chat).Typing {
				continue
			}
			if !m.session.CallTool(m.ctx, m.conn, "send_typing", chat.only(map[string]any{})).IsError {
				pause = 4 * m.delay
			} else if pause == m.delay {
				pause = 30 * m.delay
			}
		}
		m.rest(pause)
	}
}

var awayPatience time.Duration = 60 // multiples of m.delay (seconds in production)

// noteAway tells each chat once that its messages wait because T3 isn't there.
func (m *member) noteAway() {
	var waits []*chatState
	var isAway, isPushed bool
	isWaitedFor := func(in c3types.Inbound) bool { return markOf(in) != pageMark }
	m.locked(func() {
		isAway, isPushed = !m.isCurrent && m.blocked == nil && len(m.Chats) > 0, len(m.pushed) > 0
		for _, push := range m.pushed {
			if isWaitedFor(push.Inbound) {
				waits = append(waits, m.chatOf(&push.Inbound))
			}
		}
	})
	if isAway && !isPushed && m.isBehind() {
		ctx, cancel := context.WithTimeout(m.ctx, 5*time.Second)
		var chats []*chatState
		m.locked(func() { chats = m.Chats })
		for _, chat := range chats {
			if queue, _, _ := m.fetch(ctx, chat, 50); slices.ContainsFunc(queue, isWaitedFor) {
				waits = append(waits, chat)
			}
		}
		cancel()
	}
	_ = m.change(func() {
		if m.isCurrent {
			isAway = false // it came back during the fetch
			for _, chat := range m.Chats {
				m.untell(chat, "away")
			}
		}
		waits = slices.DeleteFunc(waits, func(chat *chatState) bool {
			if !m.has(chat) {
				return true
			}
			_, isTold := chat.Told["T3"] // what is wrong with it
			return isTold
		})
		switch {
		case !isAway || len(waits) == 0:
			m.awaySince = time.Time{}
		case m.awaySince.IsZero():
			m.awaySince = time.Now()
		case time.Since(m.awaySince) >= awayPatience*m.delay:
			for _, chat := range waits {
				m.tell(chat, "away", "T3", "T3 isn't running, or C3 can't reach it. Your messages are kept.")
			}
		}
	})
}

// isIdle says whether nothing needs this member: it has no chat, and no tool of its agent was called for an hour.
func (m *member) isIdle() (isIdle bool) {
	m.locked(func() { isIdle = len(m.Chats) == 0 && time.Since(m.lastUsed) > time.Hour })
	return isIdle
}

// neverArrived tells the failures after which nothing can have reached the chat from those that leave it open.
func neverArrived(reason string) bool {
	return slices.ContainsFunc([]string{"connection setup to", "Too Many Requests", "no route claimed", "held by this session", "worker queue full", "worker stopped", "broker write"},
		func(sign string) bool { return strings.Contains(reason, sign) }) && !strings.HasPrefix(reason, "partial send")
}

// heard passes on what the T3 client says about T3 as a whole.
func (r *runner) heard(err error) {
	var other *t3.Incompatible
	about, text := "", ""
	switch {
	case errors.As(err, &other):
		about, text = other.Version, "T3 is now "+other.Version+", and this C3 doesn't fit it. Your messages are kept."
	case errors.Is(err, t3.ErrKeyRefused), errors.Is(err, t3.ErrNoKey):
		about, text = "key", "T3 no longer accepts C3's key; run `c3-broker t3 on`. Your messages are kept."
	case err != nil: // T3 is away; it says so itself, and the messages wait
		log.Printf("t3: %v", err)
		r.mu.Lock()
		for _, m := range r.members {
			m.locked(func() { m.blocked = nil })
			wake(m.hasWork)
		}
		r.mu.Unlock()
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trouble = func(m *member) {
		_ = m.change(func() {
			if err != nil {
				m.blocked = nil
			}
			for _, chat := range m.Chats {
				if m.tell(chat, "T3", about, text); err == nil {
					m.untell(chat, "T3")
				}
			}
		})
		wake(m.hasWork)
	}
	for _, m := range r.members {
		r.trouble(m)
	}
}

// serve looks after the connected threads until ctx ends, or the broker goes, or something is wrong with C3's files.
func serve(ctx context.Context, folder string, keys *t3.Keys) error {
	listener, release, err := listenForTools() // fails if another run is at work
	if err != nil {
		return err
	}
	defer release() // last: until then the workers may write threads.json
	store, err := openStore(folder)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	news := make(chan error, 100)
	client := t3.NewClient(keys, func(err error) { news <- err })
	r := newRunner(ctx, client, store)
	r.home = keys.Home
	defer func() { cancel(); r.working.Wait() }()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case err := <-news:
				r.heard(err)
			}
		}
	}()
	go func() {
		for ctx.Err() == nil { // without a key that works, look for a new one now and then
			if err := client.Run(ctx); ctx.Err() == nil {
				news <- err
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Minute):
			}
		}
	}()
	r.working.Go(func() { client.FollowShell(ctx) })
	r.working.Go(func() {
		if err := serveTools(ctx, listener, r); ctx.Err() == nil {
			r.fail(err)
		}
	})
	if err := r.takeRequests(); err != nil {
		return err
	}
	for _, id := range store.connected() {
		if _, err := r.connect(id); errors.Is(err, errLongID) {
			log.Printf("%v", err)
		} else if err != nil {
			return err
		}
	}
	renew := time.NewTicker(renewClaims)
	defer renew.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-r.failed:
			return err
		case <-renew.C:
			r.mu.Lock()
			for _, m := range r.members {
				_ = m.claim()
			}
			r.mu.Unlock()
		}
	}
}

// answered notes that a chat answered a question, which counts as a new message from it.
func (m *member) answered(chat *chatState, request string) error {
	isElsewhere := false
	err := m.change(func() {
		if isElsewhere = !m.takesFrom(chat); !isElsewhere {
			remember(&chat.Answers, request)
			chat.Replied, m.isChanged = "", true
		}
	})
	if isElsewhere {
		return errElsewhere
	}
	return err
}
