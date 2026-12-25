package adaptercore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/capability"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

var (
	// ErrRecoverNotSent is a recovery that never reached the broker, which so does
	// not know the session yet.
	ErrRecoverNotSent = errors.New("nothing sent")

	// ErrRecoverTimeout is a recovery whose answer is late; it still counts when it
	// comes.
	ErrRecoverTimeout = errors.New("no response")

	// ErrIdentityUnsettled refuses an attach that depends on which conversation
	// this session is in, while that is not known.
	ErrIdentityUnsettled = errors.New("identity still resolving; retry attach")
)

// recovery is a question to the broker that has no answer yet.
type recovery struct {
	answer     chan ipc.RecoverSessionResp
	holdLocked func(ipc.RecoverSessionResp)
	void       bool // a release of every route has overtaken it
}

// AskRecovery tells the broker which conversation this session is in, and waits
// for what that brings back: the broker records later attaches for it, and claims
// the routes that the conversation held. holdLocked stores those routes, and the
// attach to replay for them, under RouteMu; it gets every answer but a refusal,
// even one that comes after the caller left. A nil holdLocked stores both.
func (s *Session) AskRecovery(ctx context.Context, conn *ipc.Conn, stableID, cwd string, holdLocked func(ipc.RecoverSessionResp)) (ipc.RecoverSessionResp, error) {
	if holdLocked == nil {
		holdLocked = func(resp ipc.RecoverSessionResp) { s.holdRecoveredLocked(resp, cwd) }
	}
	asked := &recovery{answer: make(chan ipc.RecoverSessionResp, 1), holdLocked: holdLocked}
	if err := s.sendRecovery(conn, ipc.RecoverSessionReq{Op: ipc.OpRecoverSession, StableSessionID: stableID, CWD: cwd}, asked); err != nil {
		return ipc.RecoverSessionResp{}, err
	}
	timeout := s.recoverTimeout()
	select {
	case <-ctx.Done():
		return ipc.RecoverSessionResp{}, ctx.Err()
	case <-time.After(timeout):
		return ipc.RecoverSessionResp{}, fmt.Errorf("%w within %v", ErrRecoverTimeout, timeout)
	case resp := <-asked.answer:
		if resp.Err != "" {
			return resp, errors.New("broker err: " + resp.Err)
		}
		return resp, nil
	}
}

func (s *Session) recoverTimeout() time.Duration {
	if s.RecoverTimeout > 0 {
		return s.RecoverTimeout
	}
	return 8 * time.Second
}

func (s *Session) sendRecovery(conn *ipc.Conn, req ipc.RecoverSessionReq, asked *recovery) error {
	if conn == nil {
		return fmt.Errorf("no broker connection: %w", ErrRecoverNotSent)
	}
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	if err := writeUnderRouteMu(conn, req); err != nil {
		return fmt.Errorf("write failed: %w: %w", err, ErrRecoverNotSent)
	}
	s.recoveries = append(s.recoveries, asked)
	return nil
}

// DispatchRecovered hands the answer to a recovery to the first one still open:
// the broker answers in order.
func (s *Session) DispatchRecovered(raw []byte) {
	var resp ipc.RecoverSessionResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		resp = ipc.RecoverSessionResp{Err: "unreadable answer: " + err.Error()} // it still counts as one
	}
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	if len(s.recoveries) == 0 {
		return
	}
	asked := s.recoveries[0]
	s.recoveries = s.recoveries[1:]
	if asked.void {
		// The broker knows the session now, but holds nothing for it any more.
		resp = ipc.RecoverSessionResp{Op: resp.Op, Err: resp.Err}
	}
	if resp.Err == "" {
		asked.holdLocked(resp)
	}
	asked.answer <- resp
}

func (s *Session) holdRecoveredLocked(resp ipc.RecoverSessionResp, cwd string) {
	if routes, output, ok := RecoveredRoutes(resp); ok {
		s.SetRouteStateLocked(routes, output)
	}
	if req, ok := RecoveredAttach(resp, cwd); ok {
		s.RememberAttachLocked(req)
	}
}

// RecoveredRoutes returns the held set that the answer to a recovery reports. ok
// is false when it changes nothing. A session that recovered nothing may still
// have routes to hold: after a broker restart the broker claims recorded boards
// beside a replayed attach. An older broker names only the output route.
func RecoveredRoutes(resp ipc.RecoverSessionResp) (routes []ipc.RouteRef, output *ipc.RouteRef, ok bool) {
	if resp.Recovered && len(resp.Routes) == 0 && resp.Channel != "" {
		legacy := ipc.RouteRef{Channel: resp.Channel, ChatID: resp.ChatID, TopicID: resp.TopicID, Name: resp.Name, Group: resp.Group}
		return []ipc.RouteRef{legacy}, &legacy, true
	}
	return resp.Routes, resp.Output, resp.Recovered || len(resp.Routes) > 0
}

// RecoveredAttach returns the attach to replay for a recovered output route,
// addressed by the topic's id: a name could bind another topic by then. A board
// has none; it has no topic, and would replay as an attach to the DM.
func RecoveredAttach(resp ipc.RecoverSessionResp, cwd string) (req ipc.AttachReq, ok bool) {
	if !resp.Recovered || resp.Channel == channel.BoardChannelName {
		return req, false
	}
	return RememberedIdentityReq(cwd, resp.Channel, resp.ChatID, resp.TopicID, resp.Group), true
}

// Recover is AskRecovery once for each broker connection, for a session whose
// conversation can't change. It settles the epoch however it ends; the caller
// that finds the question asked already leaves that to the one who asked. ok
// reports whether routes came back.
func (s *Session) Recover(ctx context.Context, epoch *Epoch, stableID, cwd string) (resp ipc.RecoverSessionResp, ok bool) {
	if stableID == "" || !epoch.Ready.Load() || !epoch.Asked.CompareAndSwap(false, true) {
		return resp, false
	}
	defer epoch.Settle()
	resp, err := s.AskRecovery(ctx, epoch.Conn, stableID, cwd, nil)
	switch {
	case errors.Is(err, ErrRecoverNotSent):
		// The broker does not know this session, so a later attempt must be free to
		// tell it: every attach until then would be recorded for nobody.
		epoch.Asked.Store(false)
		log.Printf("%s: recover-session: %v; a later attempt may register this session", s.Name, err)
	case err != nil:
		log.Printf("%s: recover-session: %v", s.Name, err)
	case !resp.Recovered:
		if resp.Notice != "" {
			log.Printf("%s: recover-session: session=%s not re-attached: %s", s.Name, stableID, resp.Notice)
		} else {
			log.Printf("%s: recover-session: session=%s registered (no prior attachment to re-claim)", s.Name, stableID)
		}
	default:
		log.Printf("%s: recover-session: auto-attached to %q (queued=%d)", s.Name, resp.Name, resp.QueuedCount)
		return resp, true
	}
	return resp, false
}

// AwaitIdentity waits until the broker knows which conversation this session is
// in, and returns the connection on which it was told; the caller must write on
// that one, for a newer one may not know yet. A session that never started a
// recovery does not wait. An attach that names no target (bare) is answered from
// that identity, so it is refused when it takes too long; any other waits on, and
// is never sent ahead of the recovery.
func (s *Session) AwaitIdentity(ctx context.Context, bare bool) (*ipc.Conn, error) {
	epoch := s.CurrentEpoch()
	if !s.RecoverStarted.Load() {
		if !epoch.Ready.Load() {
			return nil, ErrIdentityUnsettled
		}
		return epoch.Conn, nil
	}
	return s.awaitEpoch(ctx, bare, epoch)
}

func (s *Session) awaitEpoch(ctx context.Context, bare bool, epoch *Epoch) (*ipc.Conn, error) {
	for {
		if err := s.waitForGate(ctx, bare, epoch.Gate); err != nil {
			return nil, err
		}
		// A reconnect settles the epoch it replaces, only to wake its waiters.
		if s.IsCurrentEpoch(epoch) {
			return epoch.Conn, nil
		}
		epoch = s.CurrentEpoch()
	}
}

func (s *Session) waitForGate(ctx context.Context, bare bool, gate <-chan struct{}) error {
	budget := s.recoverTimeout() * 5 / 4
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(budget):
		if bare {
			return ErrIdentityUnsettled
		}
		log.Printf("%s: recover-session: identity still resolving after %v — an attach with a target waits for it before it is sent", s.Name, budget)
	}
	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RecoverGuidance returns the output channel's guidance when a resumed session
// recovers a route on a channel other than told (the channel its instructions
// describe), reusing capability.AttachGuidance so there is no second copy.
func RecoverGuidance(told string, resp ipc.RecoverSessionResp) string {
	return capability.AttachGuidance(told, resp.ChannelCaps[resp.Channel])
}

// RenderRecoverNotice renders the recovery notice for s, adding channel
// guidance when the recovered output route is on a channel other than
// s.InstructionsChannel (the way AttachText does on a fresh attach).
func (s *Session) RenderRecoverNotice(resp ipc.RecoverSessionResp, lead, tail string) string {
	text := RenderRecoverNotice(resp, lead, tail)
	if resp.Name != "" {
		text += RecoverGuidance(s.InstructionsChannel, resp)
	}
	return text
}

// RenderRecoverNotice tells an agent which topic its session holds again: lead,
// the host's word for how that came about, and either what waits there or tail.
// When recovery was skipped for a known reason, it returns that reason.
func RenderRecoverNotice(resp ipc.RecoverSessionResp, lead, tail string) string {
	if resp.Name == "" {
		return resp.Notice
	}
	text := fmt.Sprintf(lead, resp.Name)
	if resp.QueuedCount <= 0 {
		text += " " + tail
	} else {
		noun := "messages"
		if resp.QueuedCount == 1 {
			noun = "message"
		}
		var b strings.Builder
		fmt.Fprintf(&b, "%s ~%d %s held — call fetch_queue (limit:\"all\") to drain:", text, resp.QueuedCount, noun)
		for _, item := range resp.QueuedSummary {
			preview := item.Preview
			if preview == "" {
				preview = "(" + item.Kind + ")"
			}
			fmt.Fprintf(&b, "\n  • [%d] %s %s: %s", item.MessageID, item.Sender, item.Kind, preview)
		}
		text = b.String()
	}
	if resp.Notice != "" {
		text += "\n" + resp.Notice
	}
	return text
}
