package adaptercore

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/peercred"
	"github.com/Andrometiq/c3/internal/spawn"
)

// Epoch is one broker connection and the question which conversation this session
// is in, which each new connection must be told before an attach that depends on
// it. Conn and Gate never change, so an old answer can settle only its own
// question, never the one that a reconnect opened.
type Epoch struct {
	Conn *ipc.Conn
	Gate chan struct{} // closed once the question is answered, or nobody will answer it

	Asked atomic.Bool // the question was sent on Conn, or is about to be
	Ready atomic.Bool // the broker answered the hello on Conn
	once  sync.Once
}

// NewEpoch opens the question for conn.
func NewEpoch(conn *ipc.Conn) *Epoch {
	return &Epoch{Conn: conn, Gate: make(chan struct{})}
}

// Settle ends the question. "Nobody" is an answer too: a session that can't be
// identified must not hold up every attach.
func (e *Epoch) Settle() {
	if e != nil {
		e.once.Do(func() { close(e.Gate) })
	}
}

// Connect dials the broker, and starts one when none answers.
func (s *Session) Connect() error {
	if s.Dial != nil {
		return s.Dial()
	}
	path, err := broker.SocketPath()
	if err != nil {
		return fmt.Errorf("resolve broker socket: %w", err)
	}
	for attempt := range 50 {
		conn, err := net.Dial("unix", path)
		if err == nil {
			s.ConnMu.Lock()
			s.peerPID = peercred.PID(conn)
			s.ConnMu.Unlock()
			s.PublishConn(ipc.NewConn(conn))
			return nil
		}
		if attempt == 0 {
			// A failed start is no reason to stop: any other session or service
			// may start the broker meanwhile.
			_ = spawn.Detached(exec.Command("c3-broker"))
		}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("could not reach broker at %s after 10s", path)
}

// PublishConn makes conn the session's connection. Its epoch opens in the same
// hold of ConnMu, so an attach that waited on an older one can't take conn for a
// connection that knows this session. Only the hello may use conn, until OpenConn.
func (s *Session) PublishConn(conn *ipc.Conn) {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	s.epoch.Settle() // only to wake its waiters, who then find the new one
	s.epoch = NewEpoch(conn)
	s.Conn = conn
	s.HelloPending = conn
}

// DropConn closes a lost connection and leaves none in its place. Whoever waits
// on its epoch wakes and finds that out.
func (s *Session) DropConn() {
	s.ConnMu.Lock()
	conn, epoch := s.Conn, s.epoch
	s.epoch = NewEpoch(nil)
	s.epoch.Ready.Store(true)
	s.epoch.Settle()
	s.Conn, s.HelloPending = nil, nil
	s.ConnMu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
	epoch.Settle()
}

// CurrentConn returns the connection that tools may use; none while the hello on
// it is unanswered, for that must be the first frame.
func (s *Session) CurrentConn() *ipc.Conn {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	if s.Conn == s.HelloPending {
		return nil
	}
	return s.Conn
}

// RawConn returns the connection even while its hello is unanswered: for the
// hello itself, and for what must reach the broker before any tool.
func (s *Session) RawConn() *ipc.Conn {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	return s.Conn
}

// CurrentEpoch returns the epoch of the current connection.
func (s *Session) CurrentEpoch() *Epoch {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	return s.currentEpochLocked()
}

// IsCurrentEpoch reports whether epoch is still that of the current connection.
func (s *Session) IsCurrentEpoch(epoch *Epoch) bool {
	return s.CurrentEpoch() == epoch
}

func (s *Session) currentEpochLocked() *Epoch {
	if s.epoch == nil || s.epoch.Conn != s.Conn {
		s.epoch = NewEpoch(s.Conn) // a test that sets Conn itself
		s.epoch.Ready.Store(true)
	}
	return s.epoch
}

// ReplaceEpoch opens a new question on a connection in use, for a host that
// changes conversations. replace gets the open epoch and returns the new one, or
// nil to leave it; it runs under ConnMu.
func (s *Session) ReplaceEpoch(replace func(old *Epoch) *Epoch) {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	if epoch := replace(s.currentEpochLocked()); epoch != nil {
		s.epoch = epoch
	}
}

// ExchangeHello sends msg, the first frame on a new connection, and returns the
// broker's answer with the connection that it came on.
func (s *Session) ExchangeHello(msg ipc.HelloMsg) (*ipc.Conn, ipc.HelloAckMsg, error) {
	var ack ipc.HelloAckMsg
	conn := s.RawConn()
	if conn == nil {
		return nil, ack, errors.New("broker connection unavailable during hello")
	}
	msg.Op, msg.ProtocolVersion = ipc.OpHello, ipc.ProtocolVersion
	if err := conn.WriteJSON(msg); err != nil {
		return nil, ack, err
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return nil, ack, err
	}
	if err := json.Unmarshal(raw, &ack); err != nil {
		return nil, ack, err
	}
	if ack.Op != ipc.OpHelloAck {
		return nil, ack, fmt.Errorf("unexpected broker hello response op %q", ack.Op)
	}
	// Version disagreement is logged, never fatal — see ipc.ProtocolVersion.
	if warning := ipc.AdapterProtocolWarning(msg.CLI, ack.ProtocolVersion); warning != "" {
		log.Print(warning)
	}
	return conn, ack, nil
}

// AcceptHello keeps the broker's answer, unless another connection has taken
// conn's place meanwhile. It ends the open questions when the broker is a new one,
// which knows none of them; one that stayed up still sends its answers.
func (s *Session) AcceptHello(conn *ipc.Conn, ack ipc.HelloAckMsg) error {
	isNewBroker, err := s.keepHello(conn, ack)
	if isNewBroker {
		s.WakeAsks("the C3 broker was restarted and lost this question — ask again")
	}
	return err
}

func (s *Session) keepHello(conn *ipc.Conn, ack ipc.HelloAckMsg) (isNewBroker bool, err error) {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	if s.Conn != conn {
		return false, errors.New("broker connection changed during hello")
	}
	// A broker numbers its connections upwards from 1. Where the platform doesn't
	// tell its pid, one that many sessions found first may pass for the old one; an
	// open question then runs into its time limit.
	last := s.HelloAck.ConnID
	isNewBroker = last != 0 && (ack.ConnID <= last || s.peerPID != s.greetedPID)
	s.HelloAck, s.greetedPID = ack, s.peerPID
	s.BrokerVersion.Store(int64(ipc.PeerProtocolVersion(ack.ProtocolVersion)))
	return isNewBroker, nil
}

// OpenConn lets tools use conn, whose hello was accepted.
func (s *Session) OpenConn(conn *ipc.Conn) {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	if s.HelloPending == conn {
		s.HelloPending = nil
	}
	if s.epoch != nil && s.epoch.Conn == conn {
		s.epoch.Ready.Store(true)
	}
}

// Hello greets the broker on a new connection and, after a reconnect, claims the
// held routes again before a tool can use it: a replay behind a new attach would
// undo that.
func (s *Session) Hello(msg ipc.HelloMsg) error {
	conn, ack, err := s.ExchangeHello(msg)
	if err != nil {
		return err
	}
	if err := s.AcceptHello(conn, ack); err != nil {
		return err
	}
	s.ReplayAttach(conn)
	s.OpenConn(conn)
	return nil
}

// keepCapabilities replaces what the hello said about the channel by what an
// attach said about the attached one.
func (s *Session) keepCapabilities(capabilities *c3types.Capabilities) {
	if capabilities == nil {
		return
	}
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	s.HelloAck.Capabilities = capabilities
}

// Capabilities returns those of the attached channel, or else the default one.
func (s *Session) Capabilities() c3types.Capabilities {
	s.ConnMu.Lock()
	defer s.ConnMu.Unlock()
	if s.HelloAck.Capabilities == nil {
		return c3types.Capabilities{}
	}
	return *s.HelloAck.Capabilities
}
