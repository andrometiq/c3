package t3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	silenceLimit = time.Minute // T3 sends something at least every 20 seconds
	longestDelay = 30 * time.Second
)

var (
	// ErrDown means T3 isn't connected and nothing was sent.
	ErrDown = errors.New("t3: T3 isn't connected; nothing was sent")
	// ErrLost means the connection ended before T3 answered: the call may or may not have gone through.
	ErrLost = errors.New("t3: the connection ended before T3 answered")
)

// CallError is T3's refusal of one call.
type CallError struct {
	Method, Request string
	Reason          string // T3's words: for the chat, never for a log, so not in Error
}

func (e *CallError) Error() string {
	return fmt.Sprintf("t3: T3 refused %s (request %s)", e.Method, e.Request)
}

// Client keeps one connection to T3 and brings it back when it drops.
type Client struct {
	Contract
	keys                   *Keys
	notify                 func(error)
	firstDelay, renewCheck time.Duration

	mu      sync.Mutex
	conn    *conn
	stopped error
}

// NewClient makes a client; Run connects it. notify must not block. It gets nil at each connection and an
// error each time one fails or ends (*Incompatible: this T3 can't be used) or a renewal didn't finish.
func NewClient(keys *Keys, notify func(error)) *Client {
	return &Client{keys: keys, notify: notify, firstDelay: 500 * time.Millisecond, renewCheck: time.Hour}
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
		if time.Since(started) > longestDelay {
			delay = c.firstDelay
		}
		pause(ctx, delay)
		delay = min(2*delay, longestDelay)
	}
}

// connect does the quick check and holds one connection until it ends. nil means there is a new key.
func (c *Client) connect(ctx context.Context, key Key) error {
	err := c.checkServer(ctx, c.keys.Server)
	if err == nil {
		err = c.keys.Server.checkKey(ctx, key.Token)
	}
	if err != nil {
		return err
	}
	conn, err := c.keys.Server.dial(ctx, key.Token)
	if err != nil {
		return err
	}
	defer conn.cancel()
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

// Call sends one request and reads the answer into result. ErrDown: not sent. *CallError: refused. After
// any other error the outcome is unknown; T3 drops a repeat of a commandId, so a command can be sent again.
func (c *Client) Call(ctx context.Context, method string, payload, result any) error {
	conn, _ := c.current()
	if conn == nil {
		return ErrDown
	}
	answer, err := conn.call(ctx, method, payload)
	if err == nil && json.Unmarshal(answer, result) != nil {
		err = errUnreadable
	}
	return err
}

// Follow hands a thread's stream to handle, in order and each event once, across reconnects. It starts
// after a stored sequence, or with a snapshot when that is 0 or T3 no longer has what came after. It
// returns when ctx ends, handle fails, T3 refuses the thread, or Run has stopped.
func (c *Client) Follow(ctx context.Context, thread string, after int64, handle func(Update) error) error {
	for {
		conn, err := c.current()
		if err == nil && conn != nil {
			err = conn.follow(ctx, &c.Contract, thread, &after, handle)
		}
		if err == nil {
			err = ctx.Err()
		}
		if err != nil && !errors.Is(err, ErrLost) {
			return err
		}
		pause(ctx, c.firstDelay)
	}
}

// conn is one WebSocket carrying T3's request and answer frames, several requests at once.
type conn struct {
	socket  *websocket.Conn
	token   Token
	ctx     context.Context // ends with the connection
	cancel  context.CancelFunc
	writing sync.Mutex

	mu      sync.Mutex
	last    int
	waiting map[string]chan frame
}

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

func (s Server) dial(ctx context.Context, token Token) (*conn, error) {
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
	c := &conn{socket: socket, token: token, waiting: map[string]chan frame{}}
	c.ctx, c.cancel = context.WithCancel(ctx)
	context.AfterFunc(c.ctx, func() { _ = socket.Close() })
	go c.read()
	return c, nil
}

func (c *conn) read() {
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

func next(ctx context.Context, answers chan frame) (frame, error) {
	select {
	case <-ctx.Done():
		return frame{}, ctx.Err()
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
	f, err := next(ctx, answers)
	if err == nil && f.Exit.Tag != "Success" {
		err = c.failure(method, f)
	}
	return f.Exit.Value, err
}

// failure tells a refusal from a request T3 gave up on, as it does with all of them when it stops.
func (c *conn) failure(method string, f frame) error {
	for _, cause := range f.Exit.Cause {
		if cause.Tag == "Fail" || cause.Tag == "Die" {
			var reason string
			var said struct{ Message string }
			_ = json.Unmarshal(cause.Defect, &reason)
			_ = json.Unmarshal(append(cause.Error, cause.Defect...), &said)
			return &CallError{method, f.RequestID, c.token.redact(reason + said.Message)}
		}
	}
	return ErrLost
}

func (c *conn) follow(ctx context.Context, contract *Contract, thread string, after *int64, handle func(Update) error) error {
	const method = "orchestration.subscribeThread"
	payload := map[string]any{"threadId": thread, "requestCompletionMarker": true}
	if *after > 0 {
		// Part of the quick check: the sequence may come from another version than this one.
		projection, err := c.call(ctx, "orchestration.getThreadProjection", map[string]any{"threadId": thread})
		if err != nil {
			return err
		}
		contract.decodeSnapshot(projection)
		payload["afterSequence"] = *after
	}
	id, answers, err := c.request(method, payload)
	defer c.forget(id)
	if err != nil {
		return err
	}
	defer func() { _ = c.send(map[string]any{"_tag": "Interrupt", "requestId": id, "interruptors": []int{}}) }()
	for {
		f, err := next(ctx, answers)
		if err != nil {
			return err
		}
		if f.Tag == "Exit" {
			return c.failure(method, f)
		}
		for _, value := range f.Values {
			update, used, err := contract.decodeUpdate(value)
			// Where the stored part meets the live one, T3 can send an event twice.
			if used = used && (update.Snapshot || update.Events == nil || update.Sequence > *after); used && err == nil {
				err = handle(update)
			}
			if err != nil {
				return err
			}
			if update.Snapshot || update.Sequence > *after {
				*after = update.Sequence
			}
		}
		if err := c.send(map[string]any{"_tag": "Ack", "requestId": id}); err != nil {
			return err
		}
	}
}
