package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/c3types"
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
	ctx    context.Context
	failed chan error // ends the process; C3's broker starts it again
	delay  time.Duration
	limit  time.Duration // for connecting a thread: nothing else goes on meanwhile

	working   sync.WaitGroup
	importing sync.Mutex // one terminal session at a time, or a second tap would make a second thread of it

	mu      sync.Mutex
	members map[string]*member
	drivers map[string]string // the kind of each of T3's agents, by its instance
	trouble func(*member)     // tells a chat what is wrong with T3 as a whole; nil: nothing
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
	asked, caught atomic.Int64             // looks at the broker's queue, for messages that weren't pushed: due and done
	isStuck       bool                     // some of them wait for a voice note's words
	took          []ipc.FetchReceiptMember // what the broker was last told to take from its queue
	protocol      int                      // the broker's
	caps          atomic.Pointer[c3types.Capabilities]

	pushed    []*ipc.InboundMsg // not handed over yet; under the store's lock
	isKnown   bool              // T3 has told what the thread holds
	isClaimed bool              // the broker has said which topic it has, if any
	blocked   *t3.CallError     // why it doesn't
	hasWork   chan struct{}     // a message to T3, or a change that may let one through
	hasWords  chan struct{}     // something in the outbox
	awaySince time.Time         // messages wait and T3 isn't there
	lastUsed  time.Time         // by its agent's tools, or for /t3
	choosing  sync.Mutex        // the model and its settings, which T3 takes only together
	reports   map[string]report // of the thread's calls, by their ids (witness.go); under the store's lock
	cards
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

func (m *member) topic() string {
	m.session.RouteMu.Lock()
	defer m.session.RouteMu.Unlock()
	if m.session.OutputRoute == nil {
		return ""
	}
	return m.session.OutputRoute.Name
}

// places are the topics that the broker holds for the thread, by their routes. Not under the store's lock.
func (m *member) places() map[string]ipc.RouteRef {
	m.session.RouteMu.Lock()
	defer m.session.RouteMu.Unlock()
	places := map[string]ipc.RouteRef{}
	for _, route := range m.session.Routes {
		places[ipc.RouteID(route.Channel, route.ChatID, route.TopicID)] = route
	}
	return places
}

func (m *member) capabilities() c3types.Capabilities {
	if caps := m.caps.Load(); caps != nil {
		return *caps
	}
	return c3types.Capabilities{}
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

// connect serves a thread from now on. Its topic comes from the broker's store, or from a later attach.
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
	m := &member{runner: r, ctx: ctx, stop: stop, hasWork: make(chan struct{}, 1), hasWords: make(chan struct{}, 1), lastUsed: time.Now(), cards: newCards()}
	m.locked(func() { m.conversation = newConversation(r.store.thread(id)); m.id = id })
	if m.Folder == "" {
		if err := m.findFolder(); err != nil {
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
	if r.trouble != nil {
		r.trouble(m)
	}
	r.working.Go(m.watch)
	r.working.Go(m.deliver)
	r.working.Go(m.speak)
	r.working.Go(m.watchCards)
	r.working.Go(m.showTyping)
	return m, nil
}

// findFolder asks T3 where a thread's agent works.
func (m *member) findFolder() error {
	var known struct{ Thread t3.Thread }
	if err := m.server.Call(m.ctx, "orchestration.getThreadProjection", map[string]string{"threadId": m.id}, &known); err != nil {
		return err
	}
	folder, err := m.server.Folder(m.ctx, known.Thread)
	if err != nil {
		return err
	}
	return m.change(func() { m.Folder, m.isChanged = folder, true })
}

// threadCapability is the broker's word that it keeps the threads of one process apart.
const threadCapability = "threads:1"

// connectThread makes the thread's broker connection and takes back the topic it had.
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
	}{ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", Build: buildidentity.Current(), PID: os.Getpid(), CWD: m.Folder, Capabilities: []string{threadCapability},
		RenderState: ipc.RenderCapable, ProtocolVersion: ipc.ProtocolVersion}, m.id}
	var ack ipc.HelloAckMsg
	if err := errors.Join(m.conn.WriteJSON(hello), m.read(&ack)); err != nil {
		return err
	}
	if !slices.Contains(ack.AcceptedCapabilities, threadCapability) {
		_ = m.conn.Close()
		return errors.New("t3: the running broker can't keep T3's threads apart; restart it with this version of C3")
	}
	m.caps.Store(ack.Capabilities)
	m.protocol = ack.ProtocolVersion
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

// claim has the broker give back the thread's topic, and remember it for longer.
func (m *member) claim() error {
	var isLoose bool
	if m.locked(func() { isLoose, m.isClaimed = m.IsLoose, m.IsLoose }); isLoose {
		return nil
	}
	ctx, cancel := context.WithTimeout(m.ctx, 10*time.Second)
	defer cancel()
	return m.conn.WriteJSONContext(ctx, ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: m.id, CWD: m.Folder})
}

// listen takes what the broker sends, until it goes.
func (m *member) listen() {
	for {
		raw, err := m.conn.ReadFrame()
		if err != nil {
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
				m.locked(func() { m.pushed = append(m.pushed, &push) })
				wake(m.hasWork)
			case push.Inbound.Event != nil && push.Inbound.Event.System != nil && push.Inbound.Event.System.Title == "Output route changed":
				m.giveUp() // the rest is for terminals
			}
		case ipc.OpRecoverSessionResult:
			var recovered ipc.RecoverSessionResp
			switch err := json.Unmarshal(raw, &recovered); {
			case err != nil:
			case len(recovered.Routes) > 0:
				m.asked.Add(1)
				m.setRoute(recovered.Routes, recovered.Output)
				_ = m.change(func() { // one that was closed counts anew when it is opened again
					chat := m.chat()
					if !slices.ContainsFunc(recovered.InTerminals, func(open ipc.T3Session) bool { return open.ID == chat.Told["terminal"] }) {
						m.untell(chat, "terminal")
					}
				})
				wake(m.hasWork)
				wake(m.hasWords)
			case !recovered.Recovered && m.topic() == "":
				m.giveUp()
			}
			m.locked(func() { m.isClaimed = true })
			wake(m.hasNews)
			if len(recovered.InTerminals) > 0 {
				m.working.Go(func() { m.warnOfTerminal(recovered.InTerminals) })
			}
		case ipc.OpAttached:
			m.session.DispatchAttached(raw, func(attached ipc.AttachedMsg) {
				routes, output := adaptercore.AttachedRoutes(attached)
				m.session.SetRouteStateLocked(routes, output)
				m.noteChat(output)
				if attached.Capabilities != nil {
					m.caps.Store(attached.Capabilities)
				}
				_ = m.change(func() {
					chat := m.chat()
					chat.NeedsSheet = chat.NeedsSheet || attached.Notice != chat.Notice // the agent still has what it was told
					chat.Notice, m.IsLoose, chat.posted = attached.Notice, false, nil
					m.askAgain(chat)
				})
				m.asked.Add(1)
				_ = m.claim() // the broker remembers a topic under the id that this brings
				wake(m.hasWork)
				wake(m.hasNews)
			})
		case ipc.OpToolResult:
			m.session.DispatchToolResult(raw)
		case ipc.OpReleaseResult:
			m.session.DispatchReleaseResult(raw, nil)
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

func (m *member) setRoute(routes []ipc.RouteRef, output *ipc.RouteRef) {
	m.session.SetRouteState(routes, output)
	m.noteChat(output)
}

// noteChat notes which chat the thread has. The broker keeps what it pushed from another.
func (m *member) noteChat(output *ipc.RouteRef) {
	if output == nil {
		return
	}
	_ = m.change(func() {
		chat := m.chat()
		if route := ipc.RouteID(output.Channel, output.ChatID, output.TopicID); route != chat.Route {
			m.pushed, chat.posted, m.overtaking, chat.unsent = nil, nil, "", map[string]int{}
			m.arrived(chat, route)
		}
	})
}

// giveUp forgets the topic, because the owner gave it to another session or released it. Only a new attach
// brings one back.
func (m *member) giveUp() {
	m.session.SetRouteState(nil, nil)
	m.caught.Store(m.asked.Load())
	_ = m.change(func() { // the broker keeps what it pushed, and closes the cards
		m.pushed, m.chat().posted, m.overtaking = nil, nil, ""
		m.IsLoose, m.isChanged = true, true
		m.endYes()
	})
}

// disconnect ends C3's part in a thread that is no more. Without the release the broker would hold its topic
// and its cards for as long as this process lives. Messages that wait stay in the topic's queue.
func (m *member) disconnect() {
	m.showCards() // each says how it ended, before the broker closes the rest
	_ = m.conn.WriteJSON(ipc.ReleaseReq{Op: ipc.OpRelease})
	m.session.PeekPendingCount(m.conn, 5*time.Second) // once this is answered, the release was read
	m.stop()
	m.mu.Lock()
	delete(m.members, m.id)
	m.mu.Unlock()
	m.locked(func() {
		delete(m.store.threads, m.id)
		if err := m.store.save(); err != nil {
			m.fail(err)
		}
	})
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
					return nil
				}
				m.locked(func() {
					for _, event := range update.Events {
						m.put(event.Record)
					}
				})
				return errSeeded
			})
		}
		if err == nil || errors.Is(err, errSeeded) {
			err = m.server.Follow(m.ctx, m.id, after, m.take)
		}
		m.locked(func() { m.isCurrent = false })
		var refused *t3.CallError
		if errors.As(err, &refused) {
			_ = m.change(func() {
				if m.blocked = refused; refused.HasNoThread {
					m.view.thread.DeletedAt = "while C3 wasn't there"
					m.noteDeleted()
				}
			})
			wake(m.hasWork)
		} else if m.ctx.Err() == nil {
			log.Printf("t3: following thread %s: %v", m.id, err)
		}
		m.rest(30 * m.delay)
	}
}

func (m *member) take(update t3.Update) error {
	version, off := m.server.Offers()
	if !update.Snapshot && slices.ContainsFunc(update.Events, func(event t3.Event) bool {
		item, isItem := event.Record.(*t3.TurnItem)
		return isItem && isLimit(*item)
	}) {
		m.lookAtLimits()
	}
	err := m.change(func() {
		if m.isCurrent = !update.Lost && (m.isCurrent || update.Snapshot || update.Events == nil); update.Lost {
			m.wasLost = true
			return
		}
		m.isMuted = off[t3.Forwarding] != ""
		m.noteEarlier(update)
		m.apply(update, time.Now())
		if m.isMuted {
			m.tell(m.chat(), "forwarding", version, "T3 is now "+version+", and this C3 can't tell which answers are for this chat. Read them in T3.")
		}
		if m.Trying != nil {
			if _, hasLanded := m.messages[messagePrefix+m.Trying.ID]; hasLanded {
				m.landed(*m.Trying)
			}
		}
		if m.view.thread.DeletedAt != "" {
			m.noteDeleted()
		}
		m.isKnown, m.blocked = true, nil
	})
	wake(m.hasWork)
	wake(m.hasNews)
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
	m.tell(m.chat(), "deleted", m.id, "This T3 thread was deleted. `/t3` picks another.")
}

func (m *member) rest(pause time.Duration) {
	select {
	case <-m.ctx.Done():
	case <-time.After(pause):
	}
}

// deliver hands over the chat's messages, one after another. One that T3 doesn't take yet stays first, and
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
			_ = m.change(func() { m.untell(m.chat(), "held") })
			continue
		}
		m.hold(err)
		m.restUnlessNews(before, pause)
		longest := 10 * m.delay
		if errors.Is(err, errFull) || errors.As(err, new(*t3.CallError)) { // T3 writes down each refusal
			longest *= 6
		}
		pause = min(2*pause, longest)
	}
}

// deliverNext hands over what is next, if anything waits, and tells the broker. In between nobody else may let go of the
// chat: the broker would give the message out again.
func (m *member) deliverNext() (isWaiting bool, err error) {
	m.handing.Lock()
	defer m.handing.Unlock()
	m.takeAnswers(m.ctx)
	var push *ipc.InboundMsg
	var isKnown bool
	var blocked *t3.CallError
	m.locked(func() {
		if len(m.pushed) > 0 {
			push = m.pushed[0]
		}
		isKnown, blocked = m.isKnown, m.blocked
	})
	switch {
	case push == nil && !m.isBehind(), !isKnown && blocked == nil:
		return false, nil
	case !isKnown:
		return true, blocked
	case m.isBehind():
		return true, m.catchUp(m.ctx)
	}
	switch err = m.handOverOrStop(m.ctx, []c3types.Inbound{push.Inbound}, nil); {
	case err == nil:
		m.finish(push)
	case errors.Is(err, errElsewhere): // its own topic's queue still has it
		m.drop(push)
	}
	return true, err
}

// situation is what a message to T3 may wait for. When it changes, the next try is due.
func (m *member) situation() (now string) {
	m.locked(func() {
		run := m.runs[m.currentRun()]
		now = fmt.Sprint(len(m.pushed), m.isCurrent, run.ID, run.Status, slices.Sorted(slices.Values(m.taskRuns())), m.view.thread)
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
	if m.isStuck { // the push may be the words that others waited for
		m.asked.Add(1)
	}
}

func (m *member) drop(push *ipc.InboundMsg) {
	m.locked(func() {
		m.pushed = slices.DeleteFunc(m.pushed, func(other *ipc.InboundMsg) bool { return other == push }) // unless the topic went
	})
}

// hold says once why a message waits, when waiting alone won't help.
func (m *member) hold(err error) {
	version, _ := m.server.Offers()
	var refused *t3.CallError
	_ = m.change(func() {
		chat := m.chat()
		switch {
		case errors.Is(err, errApart), errors.Is(err, errElsewhere), errors.Is(err, errHeld): // the broker still has it
		case m.view.thread.DeletedAt != "": // said already
		case errors.Is(err, errFull):
			m.tell(chat, "held", "full access", m.whyFull()+" Your message goes in when it is done.")
		case errors.Is(err, errOldBroker):
			m.tell(chat, "held", "broker", "C3's broker is older than its adapter for T3, so your messages wait. Run `c3-broker restart`.")
		case errors.Is(err, errGone):
			m.tell(chat, "held", "archived", archivedText)
		case errors.Is(err, errOther):
			m.tell(chat, "held", version, "T3 is now "+version+", which this C3 doesn't know yet. Your messages are kept.")
		case errors.As(err, &refused) && m.blocked != nil:
			m.tell(chat, "held", refused.Reason, "T3 can't open this thread: "+refused.Reason+" C3 tries again.")
		case errors.As(err, &refused):
			m.tell(chat, "held", refused.Reason, "T3 doesn't take your message: "+refused.Reason+" C3 keeps it and tries again.")
		case errors.Is(err, t3.ErrSilent):
			m.tell(chat, "held", "silent", "T3 gives no answer to your message. C3 keeps it and tries again.")
		default:
			log.Printf("t3: a message for thread %s waits: %v", m.id, err)
		}
	})
}

// speak sends what is in the outbox, and looks now and then for what should have happened.
func (m *member) speak() {
	_ = m.change(func() {
		if chat := m.chat(); len(chat.Outbox) > 0 && chat.Outbox[0].IsTrying {
			m.doubt(chat)
		}
	})
	ticker := time.NewTicker(10 * m.delay)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			_ = m.change(func() { m.tick(time.Now()) })
			if m.noteAway(); m.isIdle() {
				m.disconnect()
				return
			}
		case <-m.hasWords:
		}
		for pause := m.delay; m.ctx.Err() == nil; {
			isMore, err := m.sendNext()
			if err != nil {
				log.Printf("t3: an answer of thread %s waits: %v", m.id, err)
				m.rest(pause)
				pause = min(2*pause, time.Minute)
				continue
			}
			if pause = m.delay; !isMore {
				break
			}
		}
		var isDeleted bool // and the chat knows
		if m.locked(func() { isDeleted = m.view.thread.DeletedAt != "" && len(m.chat().Outbox) == 0 }); isDeleted && m.ctx.Err() == nil {
			m.disconnect()
			return
		}
	}
}

// sendNext sends the oldest message in the outbox. An error means that it is due again.
func (m *member) sendNext() (isMore bool, err error) {
	var next outgoing
	var chat *chatState
	var route string
	var moves int
	places := m.places()
	saved := m.change(func() {
		chat = m.chat()
		if len(chat.Outbox) > 0 && m.IsLoose { // nobody waits for this
			chat.Outbox, m.isChanged = nil, true
		}
		if _, isHeld := places[chat.Route]; !isHeld || len(chat.Outbox) == 0 {
			return
		}
		line := &chat.Outbox[0]
		if line.Offer != "" {
			if line.isCard || m.isKnown && m.isCurrent && m.hasOffer(chat, line.Offer) {
				wake(m.hasNews) // it stays first until its card is in the chat
				return
			}
			m.close(line.Offer) // the same text doesn't come again as a card
			line.Offer = ""
		}
		line.IsTrying, m.isChanged = true, true
		next, route, moves, isMore = *line, chat.Route, m.moves, true
	})
	if !isMore || saved != nil {
		return false, nil
	}
	tool, arguments := "reply", map[string]any{"text": next.Text, "only_route": route} // the broker may have moved the thread already
	if next.IsNotice {
		tool = "notice"
	}
	if next.IsShared {
		arguments["for_guests"] = next.ForGuests
	}
	if next.IsShared && next.IsAsking {
		arguments["not_for_guests"] = true
	}
	if len(next.Images) > 0 {
		media := []any{}
		for _, path := range next.Images {
			media = append(media, map[string]any{"kind": string(c3types.MediaPhoto), "path": path})
		}
		arguments["media"] = media
	}
	result := m.session.CallTool(m.ctx, m.conn, tool, arguments)
	reason := resultText(result)
	_ = m.change(func() {
		if m.moves != moves { // the outbox is another chat's now
			return
		}
		m.isChanged = true
		switch {
		case !result.IsError:
			if next.Asks != "" {
				m.came(chat, next.Asks)
			}
		case neverArrived(reason):
			chat.Outbox[0].IsTrying, err = false, errors.New(reason)
			return
		case next.IsAsking && strings.HasPrefix(reason, "nothing was sent: guests"): // since the attach
			chat.HasGuests = true
			wake(m.hasNews) // for the owner's line
		case strings.HasPrefix(reason, "nothing was sent") && next.Images != nil: // C3's broker can't open one
			next.Text, next.Images, next.IsTrying = strings.TrimSpace(next.Text+"\n"+imageLost), nil, false
			chat.Outbox[0] = next
			return
		case isOnlyImages(reason, next):
			chat.Outbox[0] = outgoing{Text: imageLost}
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
	})
	return true, err
}

const (
	imageLost = "(An image could not be sent.)"
	inDoubt   = "A message from this thread may not have arrived here; look in T3."
)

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

// isOnlyImages says whether all that a failed message lacks in the chat is images: the broker sends the text first,
// and then each image by itself.
func isOnlyImages(reason string, message outgoing) bool {
	var sent, parts int
	if _, err := fmt.Sscanf(reason, "partial send: sent %d of %d;", &sent, &parts); err != nil {
		return message.Text == "" && message.Images != nil && strings.Contains(reason, "Bad Request")
	}
	return parts-sent <= len(message.Images)
}

// showTyping shows in the chat that its turn is at work. The sign goes by itself after some 5 seconds, so nothing has to
// take it back when the turn ends, or this process or the broker does.
func (m *member) showTyping() {
	for m.ctx.Err() == nil {
		route := ""
		places, isAsking := m.places(), m.session.IsAsking()
		m.locked(func() {
			chat := m.chat()
			if _, isHeld := places[chat.Route]; isHeld && m.isCurrent && !isAsking && m.isTyping(chat) {
				route = chat.Route
			}
		})
		if route == "" || !m.capabilities().Typing {
			m.rest(m.delay)
		} else if m.session.CallTool(m.ctx, m.conn, "send_typing", map[string]any{"only_route": route}).IsError {
			m.rest(30 * m.delay)
		} else {
			m.rest(4 * m.delay)
		}
	}
}

// noteAway tells the chat once that its messages wait because T3 isn't there.
func (m *member) noteAway() {
	var isWaiting, isAway bool
	m.locked(func() {
		_, isTold := m.chat().Told["T3"] // what is wrong with it
		isWaiting, isAway = len(m.pushed) > 0, !m.isCurrent && m.blocked == nil && !m.IsLoose && !isTold
	})
	if isAway && !isWaiting && m.isBehind() {
		count, _ := m.session.PeekPendingCount(m.conn, 5*time.Second)
		isWaiting = count > 0
	}
	_ = m.change(func() {
		switch {
		case !isAway || !isWaiting:
			m.awaySince = time.Time{}
			if m.isCurrent {
				m.untell(m.chat(), "away")
			}
		case m.awaySince.IsZero():
			m.awaySince = time.Now()
		case time.Since(m.awaySince) >= 60*m.delay:
			m.tell(m.chat(), "away", "T3", "T3 isn't running, or C3 can't reach it. Your messages are kept.")
		}
	})
}

// isIdle says whether nothing needs this member: it has no topic, and no tool of its agent was called for an hour.
func (m *member) isIdle() (isIdle bool) {
	m.locked(func() { isIdle = m.IsLoose && time.Since(m.lastUsed) > time.Hour })
	return isIdle
}

// neverArrived tells the failures after which nothing can have reached the chat from those that leave it open.
func neverArrived(reason string) bool {
	return slices.ContainsFunc([]string{"connection setup to", "Too Many Requests", "no route claimed", "worker queue full", "worker stopped", "broker write"},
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
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.trouble = func(m *member) {
		_ = m.change(func() {
			if m.tell(m.chat(), "T3", about, text); err == nil {
				m.untell(m.chat(), "T3")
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
	return m.change(func() { remember(&chat.Answers, request); chat.Replied, m.isChanged = "", true })
}
