package main

// transientClient is a one-shot helper for CLI subcommands (`c3-broker
// topics`, `c3-broker status`) that need to query the running daemon
// without registering as a long-lived adapter. Connects, says hello with
// CLI="c3-broker-cli", sends one request, reads one response, closes.
//
// The broker treats this like any other adapter: the stub gets
// registered, ConnID assigned, and on conn drop the new
// claims-survive-PID-alive logic keeps any claims (there shouldn't be
// any here — these helpers don't attach). The OS reaps the PID after
// process exit; broker's PID-liveness check then frees any leftover
// state.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/ipc"
)

// How long a command waits for the broker: for what it knows by itself, and for what it first sends to a chat.
var (
	brokerAnswerLimit = 10 * time.Second
	brokerSendLimit   = 60 * time.Second
)

var errNoBroker = errors.New("is the broker running?")

// dialBroker opens a transient connection to the broker socket and
// completes the hello handshake. The connection ends after limit.
func dialBroker(limit time.Duration) (*ipc.Conn, error) {
	sockPath, err := c3dir.SocketPath()
	if err != nil {
		return nil, fmt.Errorf("resolve broker socket: %w", err)
	}
	c, err := net.DialTimeout("unix", sockPath, min(limit, 2*time.Second))
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w (%w)", sockPath, err, errNoBroker)
	}
	_ = c.SetDeadline(time.Now().Add(limit))
	conn := ipc.NewConn(c)
	cwd, _ := os.Getwd()
	hello := ipc.HelloMsg{Op: ipc.OpHello, CLI: "c3-broker-cli", PID: os.Getpid(), CWD: cwd}
	if err := exchange(conn, hello, ipc.OpHelloAck, &ipc.HelloAckMsg{}); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("hello: %w", err)
	}
	return conn, nil
}

// exchange sends request and reads until the answer comes: what the broker tells every session can come first.
func exchange(conn *ipc.Conn, request any, want ipc.Op, reply any) error {
	if err := conn.WriteJSON(request); err != nil {
		return err
	}
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return err
		}
		op, err := ipc.PeekOp(raw)
		if err != nil {
			return err
		}
		switch op {
		case want:
			return json.Unmarshal(raw, reply)
		case ipc.OpError:
			var refused ipc.ErrorMsg
			_ = json.Unmarshal(raw, &refused)
			return fmt.Errorf("the running broker says: %s (if it is older than this command, `c3-broker restart` starts the new one)", refused.Err)
		}
	}
}

// ask asks the running broker one thing, and gives up after limit.
func ask[Reply any](request any, want ipc.Op, limit time.Duration) (*Reply, error) {
	reply := new(Reply)
	conn, err := dialBroker(limit)
	if err == nil {
		defer conn.Close()
		err = exchange(conn, request, want, reply)
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = fmt.Errorf("C3's broker runs but didn't answer within %v: %w. Its log is %s", limit, err, broker.LogPath())
	}
	if err != nil {
		return nil, err
	}
	return reply, nil
}

// askToSend is ask for what the broker may still do after the limit.
func askToSend[Reply any](request any, want ipc.Op) (*Reply, error) {
	reply, err := ask[Reply](request, want, brokerSendLimit)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		err = fmt.Errorf("%w. It may still do what you asked, so look in the chat before you try again", err)
	}
	return reply, err
}

func fetchTopicsList() (*ipc.TopicsListMsg, error) {
	return ask[ipc.TopicsListMsg](ipc.ListTopicsReq{Op: ipc.OpListTopics}, ipc.OpTopicsList, brokerAnswerLimit)
}

func fetchClaimsList() (*ipc.ClaimsListMsg, error) {
	return ask[ipc.ClaimsListMsg](ipc.ListClaimsReq{Op: ipc.OpListClaims}, ipc.OpClaimsList, brokerAnswerLimit)
}

func fetchHealthList() (*ipc.HealthListMsg, error) {
	return ask[ipc.HealthListMsg](ipc.ListHealthReq{Op: ipc.OpListHealth}, ipc.OpHealthList, brokerAnswerLimit)
}

func fetchSessions(request ipc.ListSessionsReq) ([]ipc.SessionEntry, error) {
	request.Op = ipc.OpListSessions
	reply, err := ask[ipc.ListSessionsReplyMsg](request, ipc.OpListSessionsReply, brokerAnswerLimit)
	if err != nil {
		return nil, err
	}
	return reply.Sessions, nil
}
