package adaptercore

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// ReadBroker hands every frame from the broker to whoever waits for it, until
// reconnect gives up on a lost connection or the session ends. A host ends one by
// ending ctx and then, once its last tool call is back, calling DropConn: the end
// of ctx alone cuts off no reply that is still on its way. handle sees each frame
// first and returns true for one that the host took itself: messages, and what a
// host keeps beside the routes.
func (s *Session) ReadBroker(ctx context.Context, handle func(conn *ipc.Conn, op ipc.Op, raw []byte) bool, reconnect func(context.Context) bool) {
	for ctx.Err() == nil {
		conn := s.CurrentConn()
		if conn == nil {
			return
		}
		raw, err := conn.ReadFrame()
		if err != nil {
			log.Printf("%s: broker read err: %v — recovering", s.Name, err)
			if !reconnect(ctx) {
				log.Printf("%s: broker recovery aborted", s.Name)
				return
			}
			if ctx.Err() != nil {
				s.DropConn() // the host may have dropped the lost one before this one came
				return
			}
			continue
		}
		op, err := ipc.PeekOp(raw)
		if err == nil && !handle(conn, op, raw) {
			s.dispatch(op, raw)
		}
	}
}

func (s *Session) dispatch(op ipc.Op, raw []byte) {
	switch op {
	case ipc.OpToolResult:
		s.DispatchToolResult(raw)
	case ipc.OpAttached:
		s.DispatchAttached(raw, nil)
	case ipc.OpReleaseResult:
		s.DispatchReleaseResult(raw, nil)
	case ipc.OpSetOutputRouteResult:
		s.DispatchSetOutputRouteResult(raw)
	case ipc.OpTopicsList:
		s.DispatchTopicsList(raw)
	case ipc.OpFetchQueueResult:
		s.DispatchFetchQueueResult(raw)
	case ipc.OpRetranscribeResult:
		s.DispatchRetranscribeResult(raw)
	case ipc.OpRecoverSessionResult:
		s.DispatchRecovered(raw)
	case ipc.OpAskRegistered:
		s.DispatchAskRegistered(raw)
	case ipc.OpAskResult:
		s.DispatchAskResult(raw)
	case ipc.OpError:
		var msg ipc.ErrorMsg
		_ = json.Unmarshal(raw, &msg)
		s.FailPendingRouteResults(msg.Err)
		log.Printf("%s: broker error: %s", s.Name, msg.Err)
	default:
		// Normally a newer broker: mixed versions are routine after an update, and
		// an op may be added at any time (see ipc.ProtocolVersion). Skip it, but
		// never silently.
		log.Printf("%s: ignoring unknown op %q from broker (this adapter speaks protocol v%d — the broker may be a newer c3 build; restart this CLI to match)", s.Name, op, ipc.ProtocolVersion)
	}
}

// Reconnect replaces a lost connection, once: it tells every caller whose answer
// is lost, dials, and has hello greet the broker.
func (s *Session) Reconnect(hello func() error) error {
	s.DropConn() // first, so that nobody can ask on the old one after the wake-up
	s.WakePendingWithErr("broker reconnect — request canceled")
	if err := s.Connect(); err != nil {
		return err
	}
	if err := hello(); err != nil {
		s.DropConn()
		return err
	}
	return nil
}

// adviseAfter is the failed attempt that KeepReconnecting reports to the host:
// about 30 seconds in, more than a broker needs to restart, and little enough
// that nobody waits long for messages that can't come.
const adviseAfter = 6

// KeepReconnecting calls reconnect until it works, waiting twice as long after
// each failure, up to 30 seconds. It returns false once ctx ends. warn gets, once,
// what the user must know when that takes long: the session looks alive meanwhile,
// but no message reaches it.
func (s *Session) KeepReconnecting(ctx context.Context, reconnect func() error, warn func(text string)) bool {
	backoff := 500 * time.Millisecond
	for attempt := 1; ctx.Err() == nil; attempt++ {
		err := reconnect()
		if err == nil {
			log.Printf("%s: broker reconnected (attempt %d)", s.Name, attempt)
			return true
		}
		log.Printf("%s: broker reconnect attempt %d failed: %v (retry in %v)", s.Name, attempt, err, backoff)
		if attempt == adviseAfter {
			text := fmt.Sprintf("C3 lost its connection to the broker and could not reconnect after %d attempts. Inbound Telegram messages will NOT arrive until this recovers (the adapter is still retrying in the background). Your phone messages won't reach this session meanwhile.", attempt)
			log.Printf("%s: %s", s.Name, text) // the host may be unable to show it
			warn(text)
		}
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 30*time.Second)
	}
	log.Printf("%s: broker recovery canceled: %v", s.Name, ctx.Err())
	return false
}

// ReplayAttach claims the held routes again at a broker that may have lost them.
func (s *Session) ReplayAttach(conn *ipc.Conn) {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	s.ReplayAttachLocked(conn)
}

// ReplayAttachLocked is ReplayAttach under RouteMu, held across the write so that
// no route is replayed behind its own release. It sends one attach for each held
// route, the output route last, because an attach makes its route the output; only
// a session that holds none sends the remembered attach. A board is left out: the
// broker's own record of the conversation brings it back. sent reports whether the
// broker was asked for anything.
func (s *Session) ReplayAttachLocked(conn *ipc.Conn) (sent bool) {
	if conn == nil || s.LastAttach == nil {
		return false
	}
	requests := []ipc.AttachReq{*s.LastAttach}
	if len(s.Routes) > 0 {
		requests = nil
		routes := s.Routes
		if s.OutputRoute != nil {
			output := RouteKeyFor(s.OutputRoute.Channel, s.OutputRoute.ChatID, s.OutputRoute.TopicID)
			routes = slices.DeleteFunc(slices.Clone(routes), func(route ipc.RouteRef) bool {
				return RouteKeyFor(route.Channel, route.ChatID, route.TopicID) == output
			})
			routes = append(routes, *s.OutputRoute)
		}
		for _, route := range routes {
			if route.Channel != channel.BoardChannelName {
				req := RememberedIdentityReq(s.LastAttach.CWD, route.Channel, route.ChatID, route.TopicID, route.Group)
				req.Add = true
				requests = append(requests, req)
			}
		}
	}
	for _, req := range requests {
		req.Replay = true
		if err := writeUnderRouteMu(conn, req); err != nil {
			log.Printf("%s: replay attach failed: %v", s.Name, err)
			return false
		}
		s.attaches = append(s.attaches, nil)
		sent = true
		log.Printf("%s: replayed attach (channel=%q target=%q name=%q)", s.Name, req.Channel, req.Target, req.Name)
	}
	return sent
}

// writeUnderRouteMu gives up after ten seconds. The reader needs RouteMu for the
// next message, so without a limit the session would stand still for good once the
// broker, too, waits for the reader before it takes another frame.
func writeUnderRouteMu(conn *ipc.Conn, frame any) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return conn.WriteJSONContext(ctx, frame)
}
