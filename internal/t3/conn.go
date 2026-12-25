package t3

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var (
	// ErrDown means T3 isn't connected and nothing was sent.
	ErrDown = errors.New("t3: T3 isn't connected; nothing was sent")
	// ErrLost means the connection ended before T3 answered: the call may or may not have gone through.
	ErrLost = errors.New("t3: the connection ended before T3 answered")
	// ErrSilent is an ErrLost for a request that T3 left without an answer for too long. The connection goes on.
	ErrSilent error = silence{}
)

type silence struct{}

func (silence) Error() string { return "t3: T3 didn't answer in time" }
func (silence) Unwrap() error { return ErrLost }

// CallError is T3's refusal of one call.
type CallError struct {
	Method, Request string
	Reason          string // T3's words: for the chat, never for a log, so not in Error
	HasNoThread     bool   // T3 has no such thread, or it was deleted
	LacksRight      bool   // C3's key doesn't allow it, so no repeat will do
}

func (e *CallError) Error() string {
	return fmt.Sprintf("t3: T3 refused %s (request %s)", e.Method, e.Request)
}

// Client keeps one connection to T3 and brings it back when it drops.
type Client struct {
	Contract
	keys                     *Keys
	notify                   func(error)
	firstDelay, longestDelay time.Duration // between tries
	renewCheck, silenceLimit time.Duration // T3 sends something at least every 20 seconds
	answerLimit              time.Duration // for a request, and longer for one with files (fileLimit)

	mu      sync.Mutex
	conn    *conn
	stopped error
	shell   shellList
}

// NewClient makes a client; Run connects it. notify must not block and can be called from several places at
// once. It gets nil at each connection and an error each time one fails or ends (*Incompatible: this T3 can't
// be used), a renewal didn't finish, or T3 keeps ending the stream of a thread.
func NewClient(keys *Keys, notify func(error)) *Client {
	return &Client{keys: keys, notify: notify, firstDelay: 500 * time.Millisecond, longestDelay: 30 * time.Second,
		renewCheck: time.Hour, silenceLimit: time.Minute, answerLimit: time.Minute}
}

// Run stays connected until ctx ends or there is no key that T3 accepts, and says which.
func (c *Client) Run(ctx context.Context) error {
	refused, delay := "", c.firstDelay
	for {
		key, err := c.keys.Load()
		if err == nil && key.SessionID == refused { // and the owner made no other since
			err = ErrKeyRefused
		}
		if err != nil {
			c.set(nil, err)
			return err
		}
		started := time.Now()
		err = c.connect(ctx, key)
		c.set(nil, ctx.Err())
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrKeyRefused) {
			refused = key.SessionID
		}
		if refused == key.SessionID || err == nil { // look for another key, or use the new one
			continue
		}
		c.notify(err)
		if time.Since(started) > c.longestDelay {
			delay = c.firstDelay
		}
		pause(ctx, delay)
		delay = min(2*delay, c.longestDelay)
	}
}

// connect does the quick check and holds one connection until it ends. nil means there is a new key.
func (c *Client) connect(ctx context.Context, key Key) error {
	err := c.keys.locate()
	if err == nil {
		err = c.checkServer(ctx, c.keys.Server)
	}
	if err == nil {
		err = c.keys.checkKey(ctx, key)
	}
	if err != nil {
		return err
	}
	conn, err := c.keys.Server.dial(ctx, key.Token, c.silenceLimit)
	if err != nil {
		return err
	}
	defer conn.cancel()
	conn.answerLimit = c.answerLimit
	c.set(conn, nil)
	c.notify(nil)
	for {
		current, err := c.keys.renew(ctx, key)
		if errors.Is(err, ErrKeyRefused) || current.SessionID != key.SessionID {
			return err
		}
		if err != nil {
			c.notify(err)
		}
		key = current
		select {
		case <-conn.ctx.Done():
			return ErrLost
		case <-time.After(c.renewCheck):
		}
	}
}

func (c *Client) set(conn *conn, stopped error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn, c.stopped = conn, stopped
}

func (c *Client) current() (*conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn, c.stopped
}

func (c *Client) connected() (*conn, error) {
	if conn, _ := c.current(); conn != nil {
		return conn, nil
	}
	return nil, ErrDown
}

// Call sends one request and reads the answer into result, if that isn't nil. ErrDown: not sent. *CallError:
// refused. After any other error the outcome is unknown; T3 drops a repeat of a commandId, so send a command again.
func (c *Client) Call(ctx context.Context, method string, payload, result any) error {
	conn, err := c.connected()
	if err != nil {
		return err
	}
	answer, err := conn.call(ctx, method, payload)
	if err == nil && result != nil && json.Unmarshal(answer, result) != nil {
		err = errUnreadable
	}
	return err
}

// Follow hands a thread's stream to handle, in order and each event once, across reconnects. It starts
// after a stored sequence, or with a snapshot when that is 0 or T3 no longer has what came after. It
// returns when ctx ends, handle fails, T3 sends an entry C3 can't read, Run has stopped, or T3 refuses the
// thread. That can also be a thread T3 can't read just now, so try again later.
func (c *Client) Follow(ctx context.Context, thread string, after int64, handle func(Update) error) error {
	var delay time.Duration // before the last try
	handleNew := func(update Update) error {
		if !update.Snapshot && update.Events != nil {
			delay = 0
		}
		return handle(update)
	}
	for {
		conn, err := c.current()
		if err == nil && conn != nil {
			err = conn.follow(ctx, &c.Contract, thread, &after, handleNew)
			if errors.Is(err, ErrLost) && ctx.Err() == nil {
				err = handle(Update{Lost: true})
			}
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil && !errors.Is(err, ErrLost) {
			return err
		}
		// Wait longer only when T3 ends the same stream again and again without a new event.
		if conn == nil || conn.ctx.Err() != nil {
			delay = 0
		}
		longer := min(max(2*delay, c.firstDelay), c.longestDelay)
		if longer == c.longestDelay && delay < longer { // once, until the wait starts anew
			c.notify(fmt.Errorf("t3: T3 keeps ending the stream of thread %s, so its news comes late or not at all; C3 asks again every %v", thread, longer))
		}
		delay = longer
		pause(ctx, delay)
	}
}

// conn is one WebSocket carrying T3's request and answer frames, several requests at once.
type conn struct {
	server  Server
	socket  *websocket.Conn
	token   Token
	ctx     context.Context // ends with the connection
	cancel  context.CancelFunc
	writing sync.Mutex

	answerLimit time.Duration
	checked     sync.Map // the threads that the contract was checked with

	mu      sync.Mutex
	last    int
	waiting map[string]chan frame
}

// fileLimit is for how long T3 can read one document. It reads those of a message one after another before it answers.
const fileLimit = 15 * time.Second

type frame struct {
	Tag       string `json:"_tag"`
	RequestID string
	Values    []json.RawMessage
	Exit      struct {
		Tag   string `json:"_tag"`
		Value json.RawMessage
		Cause []struct {
			Tag           string `json:"_tag"`
			Error, Defect json.RawMessage
		}
	}
}

func (s Server) dial(ctx context.Context, token Token, silenceLimit time.Duration) (*conn, error) {
	address, err := s.address("ws", fmt.Sprint("/ws?orchestrationProtocol=", protocolVersion))
	if err != nil {
		return nil, err
	}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second, NetDialContext: dialOwn} // and no proxy
	socket, response, err := dialer.DialContext(ctx, address, token.header())
	if err != nil && response != nil {
		return nil, refusal(response)
	}
	if err != nil {
		return nil, err
	}
	c := &conn{server: s, socket: socket, token: token, waiting: map[string]chan frame{}}
	c.ctx, c.cancel = context.WithCancel(ctx)
	context.AfterFunc(c.ctx, func() { _ = socket.Close() })
	go c.read(silenceLimit)
	return c, nil
}

func (c *conn) read(silenceLimit time.Duration) {
	defer func() {
		c.cancel()
		_ = c.socket.Close() // first, so that a request made after this can't be sent
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, answers := range c.waiting {
			close(answers) // what came before still counts
		}
		clear(c.waiting)
	}()
	for {
		_ = c.socket.SetReadDeadline(time.Now().Add(silenceLimit))
		_, data, err := c.socket.ReadMessage()
		var f frame
		if err != nil || json.Unmarshal(data, &f) != nil || f.Tag == "Defect" {
			return
		}
		c.mu.Lock()
		answers := c.waiting[f.RequestID] // nil for T3's Pong, and for what nobody waits for any more
		c.mu.Unlock()
		if answers == nil {
			continue
		}
		select {
		case answers <- f:
		default:
			return // T3 sends no more than this before an Ack
		}
	}
}

func (c *conn) send(message map[string]any) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	c.writing.Lock()
	defer c.writing.Unlock()
	_ = c.socket.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if c.socket.WriteMessage(websocket.TextMessage, data) != nil {
		c.cancel()
		return ErrLost
	}
	return nil
}

// request sends a request and returns its id and the frames that answer it, until forget.
func (c *conn) request(method string, payload any) (string, chan frame, error) {
	answers := make(chan frame, 8)
	c.mu.Lock()
	c.last++
	id := fmt.Sprint(c.last)
	c.waiting[id] = answers
	c.mu.Unlock()
	return id, answers, c.send(map[string]any{"_tag": "Request", "id": id, "tag": method, "payload": payload, "headers": []string{}})
}

func (c *conn) forget(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.waiting, id)
}

// next waits for the next frame, and not longer than limit unless that is 0.
func next(ctx context.Context, answers chan frame, limit time.Duration) (frame, error) {
	var late <-chan time.Time
	if limit > 0 {
		late = time.After(limit)
	}
	select {
	case <-ctx.Done():
		return frame{}, ctx.Err()
	case <-late:
		return frame{}, ErrSilent
	case f, open := <-answers:
		if !open {
			return f, ErrLost
		}
		return f, nil
	}
}

func (c *conn) call(ctx context.Context, method string, payload any) (json.RawMessage, error) {
	id, answers, err := c.request(method, payload)
	defer c.forget(id)
	if err != nil {
		return nil, err
	}
	limit := c.answerLimit
	if message, isCommand := payload.(map[string]any); isCommand {
		files, _ := message["attachments"].([]Attachment)
		limit += time.Duration(len(files)) * fileLimit
	}
	f, err := next(ctx, answers, limit)
	switch {
	case err == ErrSilent:
		c.interrupt(id)
	case err == nil && f.Exit.Tag != "Success":
		err = c.failure(method, f)
	}
	return f.Exit.Value, err
}

// interrupt has T3 stop with a request, so that it isn't carried out later.
func (c *conn) interrupt(id string) {
	_ = c.send(map[string]any{"_tag": "Interrupt", "requestId": id, "interruptors": []int{}})
}

// failure tells a refusal from a request T3 gave up on, as it does with all of them when it stops.
func (c *conn) failure(method string, f frame) error {
	for _, cause := range f.Exit.Cause {
		if cause.Tag == "Fail" || cause.Tag == "Die" {
			var reason string
			var said struct {
				Tag             string `json:"_tag"`
				Message, Reason string // some errors have only a word for why
				Cause           json.RawMessage
			}
			_ = json.Unmarshal(cause.Defect, &reason)
			_ = json.Unmarshal(append(cause.Error, cause.Defect...), &said)
			return &CallError{method, f.RequestID, strings.ReplaceAll(cmp.Or(reason+said.Message, said.Reason), c.token.secret(), "[token]"),
				bytes.Contains(said.Cause, []byte("No orchestration projection exists for thread")), said.Tag == "EnvironmentAuthorizationError"}
		}
	}
	return ErrLost
}

func (c *conn) follow(ctx context.Context, contract *Contract, thread string, after *int64, handle func(Update) error) error {
	const method = "orchestration.subscribeThread"
	payload := map[string]any{"threadId": thread, "requestCompletionMarker": true}
	if _, isChecked := c.checked.Load(thread); *after > 0 && !isChecked {
		// Part of the quick check: the sequence may come from another version than this one.
		projection, err := c.call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": thread})
		if err != nil {
			return err
		}
		contract.decodeSnapshot(projection)
		c.checked.Store(thread, true)
	}
	if *after > 0 {
		payload["afterSequence"] = *after
	}
	return c.stream(ctx, method, payload, func(value json.RawMessage) error {
		update, used, err := contract.decodeUpdate(value)
		if update.Snapshot {
			c.checked.Store(thread, true)
		}
		// Where the stored part meets the live one, T3 can send an event twice.
		if used = used && (update.Snapshot || update.Events == nil || update.Sequence > *after); used && err == nil {
			err = handle(update)
		}
		if err == nil && (update.Snapshot || update.Sequence > *after) {
			*after = update.Sequence
		}
		return err
	})
}

// stream asks for a stream and hands over each entry, until it ends or take fails.
func (c *conn) stream(ctx context.Context, method string, payload any, take func(json.RawMessage) error) error {
	id, answers, err := c.request(method, payload)
	defer c.forget(id)
	if err != nil {
		return err
	}
	defer c.interrupt(id)
	limit := c.answerLimit
	for hasBegun := false; ; hasBegun, limit = true, 0 {
		f, err := next(ctx, answers, limit)
		switch {
		case err != nil:
			return err
		case f.Tag == "Exit" && hasBegun:
			return ErrLost // T3 gave up on a running stream; a thread that is gone is refused on the way back
		case f.Tag == "Exit":
			return c.failure(method, f)
		}
		for _, value := range f.Values {
			if err := take(value); err != nil {
				return err
			}
		}
		if err := c.send(map[string]any{"_tag": "Ack", "requestId": id}); err != nil {
			return err
		}
	}
}
