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
	Upload(ctx context.Context, name, mimeType string, data []byte) (t3.Attachment, error)
	Folder(ctx context.Context, thread t3.Thread) (string, error)
	Shell(ctx context.Context) (t3.Shell, error)
	ProcessAmong(ctx context.Context, pids []int) (int, error)
}

// runner serves every thread that is connected to a chat.
type runner struct {
	server server
	store  *store
	ctx    context.Context
	failed chan error // ends the process; C3's broker starts it again
	delay  time.Duration

	working sync.WaitGroup

	mu      sync.Mutex
	members map[string]*member
	trouble func(*member) // tells a chat what is wrong with T3 as a whole; nil: nothing
}

func newRunner(ctx context.Context, server server, store *store) *runner {
	return &runner{server: server, store: store, ctx: ctx, failed: make(chan error, 1), delay: time.Second, members: map[string]*member{}}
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
	id            string
	session       *adaptercore.Session
	conn          *ipc.Conn
	hasTools      atomic.Bool // C3's tools are known to work in this thread
	isBehind      atomic.Bool // the broker's queue holds messages that weren't pushed
	isStuck       bool        // some of them wait for a voice note's words
	protocol      int         // the broker's
	caps          atomic.Pointer[c3types.Capabilities]

	pushed    []*ipc.InboundMsg // not handed over yet; under the store's lock
	isKnown   bool              // T3 has told what the thread holds
	isClaimed bool              // the broker has said which topic it has, if any
	blocked   *t3.CallError     // why it doesn't
	hasWork   chan struct{}     // a message to T3, or a change that may let one through
	hasWords  chan struct{}     // something in the outbox
	cards
}

func wake(signal chan struct{}) {
	select {
	case signal <- struct{}{}:
	default:
	}
}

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
		return m, nil
	}
	if len(id) > longestID {
		return nil, errLongID
	}
	ctx, stop := context.WithCancel(r.ctx)
	m := &member{runner: r, ctx: ctx, stop: stop, id: id, hasWork: make(chan struct{}, 1), hasWords: make(chan struct{}, 1), cards: newCards()}
	m.locked(func() { m.conversation = newConversation(r.store.thread(id)) })
	if m.Folder == "" {
		if err := m.findFolder(); err != nil {
			stop()
			return nil, err
		}
	}
	if err := m.connectThread(); err != nil {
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
	}{ipc.HelloMsg{Op: ipc.OpHello, CLI: "t3", PID: os.Getpid(), CWD: m.Folder, Capabilities: []string{threadCapability},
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
				m.session.SetRouteState(recovered.Routes, recovered.Output)
				m.isBehind.Store(true)
				wake(m.hasWork)
				wake(m.hasWords)
			case !recovered.Recovered && m.topic() == "":
				m.giveUp()
			}
			m.locked(func() { m.isClaimed = true })
			wake(m.hasNews)
		case ipc.OpAttached:
			m.session.DispatchAttached(raw, func(attached ipc.AttachedMsg) {
				m.session.SetRouteStateLocked(adaptercore.AttachedRoutes(attached))
				m.locked(func() { m.Notice = attached.Notice }) // saved below
				if attached.Capabilities != nil {
					m.caps.Store(attached.Capabilities)
				}
				_ = m.change(func() { m.NeedsSheet, m.IsLoose, m.posted, m.isChanged = true, false, nil, true })
				m.isBehind.Store(true)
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

// giveUp forgets the topic, because the owner gave it to another session or released it. Only a new attach
// brings one back.
func (m *member) giveUp() {
	m.session.SetRouteState(nil, nil)
	m.isBehind.Store(false)
	_ = m.change(func() { m.pushed, m.posted, m.IsLoose, m.isChanged = nil, nil, true, true }) // the broker keeps what it pushed, and closes the cards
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
			m.locked(func() { m.blocked = refused })
			wake(m.hasWork)
		} else if m.ctx.Err() == nil {
			log.Printf("t3: following thread %s: %v", m.id, err)
		}
		m.rest(30 * m.delay)
	}
}

func (m *member) take(update t3.Update) error {
	version, off := m.server.Offers()
	err := m.change(func() {
		if m.isCurrent = !update.Lost && (m.isCurrent || update.Snapshot || update.Events == nil); update.Lost {
			return
		}
		m.isMuted = off[t3.Forwarding] != ""
		m.apply(update, time.Now())
		if m.isMuted {
			m.tell("forwarding", version, "T3 is now "+version+", and this C3 can't tell which answers are for this chat. Read them in T3.")
		}
		if !m.isKnown && m.Trying != nil {
			if _, hasLanded := m.messages[messagePrefix+m.Trying.ID]; hasLanded {
				m.landed()
			}
		}
		if m.view.thread.DeletedAt != "" {
			m.tell("deleted", m.id, "This T3 thread was deleted. `/t3` picks another.")
		}
		m.isKnown, m.blocked = true, nil
	})
	wake(m.hasWork)
	wake(m.hasNews)
	return err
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
		var err error
		switch {
		case push == nil && !m.isBehind.Load(), !isKnown && blocked == nil:
			select {
			case <-m.ctx.Done():
			case <-m.hasWork:
			}
			continue
		case !isKnown:
			err = blocked
		case m.isBehind.Load():
			err = m.catchUp(m.ctx)
		default:
			if err = m.handOver(m.ctx, []c3types.Inbound{push.Inbound}); err == nil {
				m.finish(push)
			}
		}
		if err == nil {
			pause = m.delay
			_ = m.change(func() { m.untell("held") })
			continue
		}
		m.hold(err)
		m.rest(pause)
		pause = min(2*pause, 10*m.delay)
	}
}

// finish tells the broker that T3 has what a push covered.
func (m *member) finish(push *ipc.InboundMsg) {
	if push.Covered > 0 {
		_ = m.conn.WriteJSON(ipc.InboundDeliveredMsg{Op: ipc.OpInboundDelivered, UpdateID: push.Inbound.MessageID, OK: true, Count: push.Covered, DeliveryToken: push.DeliveryToken})
	}
	m.locked(func() {
		m.pushed = slices.DeleteFunc(m.pushed, func(other *ipc.InboundMsg) bool { return other == push }) // unless the topic went
	})
	if m.isStuck { // the push may be the words that others waited for
		m.isBehind.Store(true)
	}
}

// hold says once why a message waits, when waiting alone won't help.
func (m *member) hold(err error) {
	version, _ := m.server.Offers()
	var refused *t3.CallError
	_ = m.change(func() {
		switch {
		case errors.Is(err, errApart): // the broker still has it
		case errors.Is(err, errGone) && m.view.thread.DeletedAt != "": // said already
		case errors.Is(err, errGone):
			m.tell("held", "archived", archivedText)
		case errors.Is(err, errOther):
			m.tell("held", version, "T3 is now "+version+", which this C3 doesn't know yet. Your messages are kept.")
		case errors.As(err, &refused):
			m.tell("held", refused.Reason, "T3 doesn't take your message: "+refused.Reason+" C3 keeps it and tries again.")
		default:
			log.Printf("t3: a message for thread %s waits: %v", m.id, err)
		}
	})
}

// speak sends what is in the outbox, and looks now and then for what should have happened.
func (m *member) speak() {
	m.locked(func() { // whether the last one arrived isn't known, and a second copy is worse than none
		if len(m.Outbox) > 0 && m.Outbox[0].IsTrying {
			m.Outbox = m.Outbox[1:]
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
		if m.locked(func() { isDeleted = m.view.thread.DeletedAt != "" && len(m.Outbox) == 0 }); isDeleted && m.ctx.Err() == nil {
			m.disconnect()
			return
		}
	}
}

// sendNext sends the oldest message in the outbox. An error means that it certainly didn't arrive.
func (m *member) sendNext() (isMore bool, err error) {
	var next outgoing
	hasTopic := m.topic() != ""
	saved := m.change(func() {
		if len(m.Outbox) > 0 && m.IsLoose { // nobody waits for this
			m.Outbox, m.isChanged = nil, true
		}
		if isMore = len(m.Outbox) > 0 && hasTopic; isMore {
			m.Outbox[0].IsTrying, m.isChanged = true, true
			next = m.Outbox[0]
		}
	})
	if !isMore || saved != nil {
		return false, nil
	}
	arguments := map[string]any{"text": next.Text}
	if len(next.Images) > 0 {
		media := []any{}
		for _, path := range next.Images {
			media = append(media, map[string]any{"kind": string(c3types.MediaPhoto), "path": path})
		}
		arguments["media"] = media
	}
	result := m.session.CallTool(m.ctx, m.conn, "reply", arguments)
	reason := resultText(result)
	_ = m.change(func() {
		m.isChanged = true
		switch {
		case !result.IsError:
		case neverArrived(reason):
			m.Outbox[0].IsTrying, err = false, errors.New(reason)
			return
		case next.Images != nil && (strings.Contains(reason, "Bad Request") || strings.Contains(reason, "no such file")):
			m.Outbox[0] = outgoing{Text: next.Text + "\n(An image could not be sent.)"}
			return
		default:
			log.Printf("t3: an answer of thread %s may not have arrived: %s", m.id, reason)
		}
		m.Outbox = m.Outbox[1:]
	})
	return true, err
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
			if m.tell("T3", about, text); err == nil {
				m.untell("T3")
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

// answered notes that the chat answered a question, which counts as a new message from it.
func (m *member) answered(request string) error {
	return m.change(func() { remember(&m.Answers, request); m.Replied, m.isChanged = "", true })
}
