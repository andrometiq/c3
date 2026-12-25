package adaptercore

import (
	"encoding/json"
	"log"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// Session is what one agent session holds at the broker and waits for from it.
// An adapter embeds one, made by NewSession; a process that serves several
// sessions has one for each, with its own broker connection.
//
// Every field stands under the lock that guards it. A name ending in Locked
// needs RouteMu held. RouteMu is held across the write of an attach, so that the
// order on the wire is the order in which the answers are matched, and may be
// taken before PendingMu or ConnMu; no other two locks here are held together. No
// channel send here can block: a caller's channel has room for its one answer. An
// answer that changes the routes is taken and stored in one hold of RouteMu, or a
// release between the two would be undone.
type Session struct {
	// Name says in the log which session this is.
	Name string

	// NextID numbers the requests that the broker answers by id.
	NextID atomic.Uint64

	// RouteMu guards the held routes, and the attach to send again to a broker
	// that has lost them.
	RouteMu       sync.Mutex
	LastAttach    *ipc.AttachReq
	Routes        []ipc.RouteRef
	OutputRoute   *ipc.RouteRef
	AttachedTopic string              // OutputRoute as an agent reads it
	RouteNames    map[RouteKey]string // of Routes
	attaches      []rememberAttach    // one for each attach answer still to come, in the order of the answers
	attachesOlder int                 // those of them due before the waiting caller's own
	attachesVoid  int                 // those of them that a release of every route has overtaken
	recoveries    []*recovery         // those not answered yet, in the order of their answers

	// ConnMu guards the connection to the broker and what the hello on it said. It
	// may be taken under RouteMu. HelloPending is the connection whose hello has no
	// answer yet.
	ConnMu       sync.Mutex
	Conn         *ipc.Conn
	HelloPending *ipc.Conn
	HelloAck     ipc.HelloAckMsg
	epoch        *Epoch
	peerPID      int // the broker at the other end of Conn, 0 if unknown
	greetedPID   int // the one that sent HelloAck

	// BrokerVersion is the protocol that the broker speaks.
	BrokerVersion atomic.Int64

	// Dial replaces the dialing of Connect. Set before the session starts (tests).
	Dial func() error

	// PendingMu guards Pending: the callers waiting for an answer, by request id
	// or, for an answer that carries no id, by its op (one caller at a time).
	PendingMu sync.Mutex
	Pending   map[string]chan ipc.ToolResultMsg

	// turns lets one request at a time out for an answer that names no request, by
	// its op: with two on their way, each caller could get the other's answer. A
	// fetch that takes has one too: a second would get the same messages.
	turns map[string]chan struct{}
	// void counts, by the same op, the answers still to come from before every route
	// was released: they are nobody's, and what they say of the routes is over.
	void map[string]int

	// FetchMu guards Fetches: the callers waiting for fetched messages, by id.
	FetchMu sync.Mutex
	Fetches map[string]chan ipc.FetchQueueResp
	// OnTaken, if set, is told the record ids that a fetch takes and how many
	// messages wait after them, before its caller gets the messages.
	OnTaken func(recordIDs []string, remaining int)

	// retranscribeMu guards retranscribes: the callers waiting for a transcript, by id.
	retranscribeMu sync.Mutex
	retranscribes  map[string]chan ipc.RetranscribeResp

	// AskMu guards the open questions by ask id: AskRegistrations the callers told
	// whether a question is shown, AskAnswers those waiting for the owner's tap.
	AskMu            sync.Mutex
	AskRegistrations map[string]chan ipc.AskRegisteredMsg
	AskAnswers       map[string]chan ipc.AskResultMsg

	// ErrorPrefix leads the text of a failed call, for a host whose agent sees
	// the text but not the result's error flag. Set before the session starts.
	ErrorPrefix string

	// TranscriptLead leads the words of a voice note transcribed again. Set before
	// the session starts.
	TranscriptLead string

	// InstructionsChannel is the channel whose guidance the agent has from the
	// instructions: an attach that stays on it doesn't repeat the guidance. Set
	// before the session starts.
	InstructionsChannel string

	// SaysNotAttached has a fetch without messages say so when no topic is
	// attached. Set before the session starts.
	SaysNotAttached bool

	// RouteResultTimeout bounds the wait for a changed route set; zero is
	// mcptools.RouteResultTimeout. Set before the session starts (tests).
	RouteResultTimeout time.Duration

	// RecoverTimeout bounds the wait for the answer to a recovery; zero is 8 s. An
	// attach that depends on the answer waits a quarter longer, so that the recovery
	// itself ends first. Set before the session starts (tests).
	RecoverTimeout time.Duration

	// RecoverStarted is set before the first recovery is asked for: from then on an
	// attach waits for the epoch of its connection.
	RecoverStarted atomic.Bool
}

// rememberAttach stores the attach to replay for a successful answer, under
// RouteMu; nil for the answer to a replay, which leaves the stored one.
type rememberAttach func(ipc.AttachedMsg)

// NewSession returns a session that holds nothing.
func NewSession(name string) Session {
	return Session{
		Name:             name,
		Pending:          map[string]chan ipc.ToolResultMsg{},
		turns:            map[string]chan struct{}{},
		void:             map[string]int{},
		Fetches:          map[string]chan ipc.FetchQueueResp{},
		retranscribes:    map[string]chan ipc.RetranscribeResp{},
		AskRegistrations: map[string]chan ipc.AskRegisteredMsg{},
		AskAnswers:       map[string]chan ipc.AskResultMsg{},
	}
}

// RememberAttach keeps req to be sent again after a reconnect.
func (s *Session) RememberAttach(req ipc.AttachReq) {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	s.RememberAttachLocked(req)
}

// RememberAttachLocked is RememberAttach under RouteMu.
func (s *Session) RememberAttachLocked(req ipc.AttachReq) {
	cp := req
	// A steal is a one-shot human confirmation, not a standing property.
	// Replaying steal=true after a broker bounce would silently force-evict
	// whoever holds the route by then. On a fresh broker the route table is
	// empty, so a plain replay claims fine; and a route genuinely re-claimed by
	// another session must surface a force_steal proposal instead.
	cp.Steal = false
	s.LastAttach = &cp
}

// SetRouteState replaces the held routes and the output route; output is nil
// when nothing is held.
func (s *Session) SetRouteState(routes []ipc.RouteRef, output *ipc.RouteRef) {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	s.SetRouteStateLocked(routes, output)
}

// SetRouteStateLocked is SetRouteState under RouteMu.
func (s *Session) SetRouteStateLocked(routes []ipc.RouteRef, output *ipc.RouteRef) {
	s.Routes = CloneRouteRefs(routes)
	s.RouteNames = make(map[RouteKey]string, len(routes))
	for _, route := range routes {
		s.RouteNames[RouteKeyFor(route.Channel, route.ChatID, route.TopicID)] = route.Name
	}
	s.setOutputLocked(output)
}

func (s *Session) setOutputLocked(output *ipc.RouteRef) {
	s.OutputRoute = nil
	s.AttachedTopic = ""
	if output != nil {
		copy := cloneRouteRef(*output)
		s.OutputRoute = &copy
		s.AttachedTopic = ipc.FormatRouteRef(copy)
	}
}

// ClearRouteStateLocked forgets every held route, under RouteMu.
func (s *Session) ClearRouteStateLocked() {
	s.AttachedTopic = ""
	s.Routes = nil
	s.OutputRoute = nil
	s.RouteNames = nil
}

// OriginTag names the channel and topic a message came from, for a session that
// holds more than one route.
func (s *Session) OriginTag(in *c3types.Inbound) string {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	return s.OriginTagLocked(in)
}

// OriginTagLocked is OriginTag under RouteMu.
func (s *Session) OriginTagLocked(in *c3types.Inbound) string {
	if len(s.Routes) <= 1 {
		return ""
	}
	channel := strings.ToLower(in.Channel)
	if channel == "" {
		channel = "unknown"
	}
	if channel == "telegram" {
		if name := s.RouteNames[RouteKeyFor(in.Channel, in.ChatID, in.TopicID)]; name != "" {
			return "[telegram · " + name + "] "
		}
	}
	return "[" + channel + "] "
}

// CurrentTopicName names the output route, or is empty when nothing is held.
func (s *Session) CurrentTopicName() string {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	return s.AttachedTopic
}

// AttachedRoutes returns the held set an attached frame reports. An older
// broker names only the route it just attached.
func AttachedRoutes(msg ipc.AttachedMsg) ([]ipc.RouteRef, *ipc.RouteRef) {
	if len(msg.Routes) == 0 && msg.Channel != "" {
		legacy := ipc.RouteRef{Channel: msg.Channel, ChatID: msg.ChatID, TopicID: msg.TopicID, Name: msg.Name, Group: msg.Group}
		return []ipc.RouteRef{legacy}, &legacy
	}
	return msg.Routes, msg.Output
}

// expect registers a caller waiting for key; it must be done before the request
// is written, and the answer comes in the returned channel. An earlier caller
// that still waits for the same key is told so: no answer can reach it any more.
func (s *Session) expect(key string) chan ipc.ToolResultMsg {
	ch := make(chan ipc.ToolResultMsg, 1)
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	if earlier, ok := s.Pending[key]; ok {
		earlier <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: "superseded by a later call"}}
	}
	s.Pending[key] = ch
	return ch
}

func (s *Session) takePending(key string) (chan ipc.ToolResultMsg, bool) {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	ch, ok := s.Pending[key]
	delete(s.Pending, key)
	return ch, ok
}

// voidPending takes the caller waiting for key, whose answer is then nobody's.
func (s *Session) voidPending(key string) (chan ipc.ToolResultMsg, bool) {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	ch, ok := s.Pending[key]
	if ok {
		delete(s.Pending, key)
		s.void[key]++
	}
	return ch, ok
}

// takeAnswered returns the caller that the next answer for key is for, if any.
func (s *Session) takeAnswered(key string) (chan ipc.ToolResultMsg, bool) {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	if s.void[key] > 0 {
		s.void[key]--
		return nil, false
	}
	ch, ok := s.Pending[key]
	delete(s.Pending, key)
	return ch, ok
}

// AbandonPending removes the caller's own entry and reports whether it won the
// race with the answer; one that won is in ch, or on its way there. A caller that
// expect replaced has its answer too.
func (s *Session) AbandonPending(key string, ch chan ipc.ToolResultMsg) bool {
	s.PendingMu.Lock()
	defer s.PendingMu.Unlock()
	current, ok := s.Pending[key]
	if !ok {
		return false
	}
	if current == ch {
		delete(s.Pending, key)
	}
	return true
}

// FailPendingRouteResults answers the callers waiting for a changed route set
// with the broker's error, which names no request.
func (s *Session) FailPendingRouteResults(message string) {
	if message == "" {
		message = "broker error"
	}
	for _, op := range []ipc.Op{ipc.OpReleaseResult, ipc.OpSetOutputRouteResult} {
		if ch, ok := s.takeAnswered(string(op)); ok {
			ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: message}}
		}
	}
}

// WakePendingWithErr fails the callers in Pending and the open recoveries, once the connection their
// answers would have come on is gone. A fetch or a transcript waits out its own
// limit, and an ask stays open: a broker that stayed up still sends its answer.
func (s *Session) WakePendingWithErr(msg string) {
	s.RouteMu.Lock()
	s.attaches, s.attachesOlder, s.attachesVoid = nil, 0, 0
	for _, asked := range s.recoveries {
		asked.answer <- ipc.RecoverSessionResp{Err: msg}
	}
	s.recoveries = nil
	s.RouteMu.Unlock()
	s.PendingMu.Lock()
	pending := s.Pending
	s.Pending = map[string]chan ipc.ToolResultMsg{}
	clear(s.void)
	s.PendingMu.Unlock()
	if ch, ok := pending["attached"]; ok {
		delete(pending, "attached")
		// Unlike a sent message, an attach can be asked for twice.
		ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: "cut off by a broker reconnect before the answer came — call attach again"}}
	}
	for _, ch := range pending {
		select {
		case ch <- ipc.ToolResultMsg{Error: &ipc.ErrorPayload{Code: -32000, Message: msg}}:
		default:
		}
	}
}

// DispatchToolResult hands a tool's result to its caller.
func (s *Session) DispatchToolResult(raw []byte) {
	var msg ipc.ToolResultMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		return
	}
	if ch, ok := s.takePending(msg.ID); ok {
		ch <- msg
	}
}

// takeAttachLocked returns the caller that the next attach answer is for: none
// when it answers a replay, or an attach that a later one replaced. void says that
// the routes in it were released since it was asked for.
func (s *Session) takeAttachLocked() (ch chan ipc.ToolResultMsg, remember rememberAttach, void bool) {
	if len(s.attaches) > 0 {
		remember = s.attaches[0]
		s.attaches = s.attaches[1:]
	}
	if s.attachesVoid > 0 {
		s.attachesVoid--
		void = true
	}
	if s.attachesOlder > 0 {
		s.attachesOlder--
		return nil, remember, void
	}
	ch, _ = s.takePending("attached")
	return ch, remember, void
}

// DispatchAttached hands the answer to an attach to its caller, after holdLocked
// has stored what a successful one changed; it runs under RouteMu. A nil holdLocked
// stores the routes. The attach to replay is stored in the same hold.
func (s *Session) DispatchAttached(raw []byte, holdLocked func(ipc.AttachedMsg)) {
	var msg ipc.AttachedMsg
	if err := json.Unmarshal(raw, &msg); err != nil {
		msg = ipc.AttachedMsg{Err: "unreadable answer from the broker: " + err.Error()} // it still counts as one
	}
	ch, held := s.holdAttached(msg, holdLocked)
	if ch != nil {
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_attached": msg}}
	} else if !held && msg.Err != "" {
		log.Printf("%s: replay attach rejected by broker: %s", s.Name, msg.Err)
	}
}

func (s *Session) holdAttached(msg ipc.AttachedMsg, holdLocked func(ipc.AttachedMsg)) (ch chan ipc.ToolResultMsg, held bool) {
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	ch, remember, void := s.takeAttachLocked()
	switch {
	case !msg.OK || void:
		return ch, false
	case holdLocked != nil:
		holdLocked(msg)
	default:
		s.SetRouteStateLocked(AttachedRoutes(msg))
	}
	// A board is never replayed: only the broker's record of a conversation brings it back.
	if remember != nil && msg.Channel != channel.BoardChannelName {
		remember(msg)
	}
	s.keepCapabilities(msg.Capabilities)
	return ch, true
}

// DispatchReleaseResult hands the answer to a targeted release to its caller,
// after holdLocked has stored the surviving set; it runs under RouteMu. An answer
// that came too late changes nothing. A nil holdLocked stores the routes. The attach
// to replay is forgotten when no route but boards is left.
func (s *Session) DispatchReleaseResult(raw []byte, holdLocked func(ipc.ReleaseResp)) {
	var resp ipc.ReleaseResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	ch, ok := s.takeAnswered("release_result")
	if !ok {
		return
	}
	switch {
	case resp.OK && holdLocked != nil:
		holdLocked(resp)
	case resp.OK:
		s.SetRouteStateLocked(resp.Routes, resp.Output)
	}
	if resp.OK && !slices.ContainsFunc(resp.Routes, func(route ipc.RouteRef) bool { return route.Channel != channel.BoardChannelName }) {
		s.LastAttach = nil // a reconnect must not claim back the route just released
	}
	ch <- ipc.ToolResultMsg{Result: map[string]any{"_release": resp}}
}

// DispatchSetOutputRouteResult hands the answer to a changed output route to
// its caller. One that comes after its caller left still says where replies go.
func (s *Session) DispatchSetOutputRouteResult(raw []byte) {
	var resp ipc.SetOutputRouteResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	s.RouteMu.Lock()
	defer s.RouteMu.Unlock()
	ch, ok := s.takeAnswered("set_output_route_result")
	if !ok {
		return
	}
	if resp.OK && resp.Output != nil {
		s.setOutputLocked(resp.Output)
	}
	ch <- ipc.ToolResultMsg{Result: map[string]any{"_set_output": resp}}
}

// DispatchTopicsList hands the topics to their caller; a list that does not
// decode answers it with what did.
func (s *Session) DispatchTopicsList(raw []byte) {
	if ch, ok := s.takePending("topics_list"); ok {
		var list ipc.TopicsListMsg
		_ = json.Unmarshal(raw, &list)
		ch <- ipc.ToolResultMsg{Result: map[string]any{"_topics_list": list}}
	}
}

// DispatchFetchQueueResult hands fetched messages to their caller.
func (s *Session) DispatchFetchQueueResult(raw []byte) {
	var resp ipc.FetchQueueResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	s.FetchMu.Lock()
	ch, ok := s.Fetches[resp.ID]
	delete(s.Fetches, resp.ID)
	s.FetchMu.Unlock()
	if ok {
		ch <- resp
	}
}

// DispatchRetranscribeResult hands a transcript to its caller.
func (s *Session) DispatchRetranscribeResult(raw []byte) {
	var resp ipc.RetranscribeResp
	if err := json.Unmarshal(raw, &resp); err != nil {
		return
	}
	s.retranscribeMu.Lock()
	ch, ok := s.retranscribes[resp.ID]
	delete(s.retranscribes, resp.ID)
	s.retranscribeMu.Unlock()
	if ok {
		ch <- resp
	}
}

// PeekPendingCount asks how many messages are queued on the held routes,
// without taking them; ok is false when the broker did not say.
func (s *Session) PeekPendingCount(conn *ipc.Conn, timeout time.Duration) (count int, ok bool) {
	if conn == nil {
		return 0, false
	}
	fq := ipc.FetchQueueReq{Op: ipc.OpFetchQueue, ID: strconv.FormatUint(s.NextID.Add(1), 10), Ack: false}
	ch := make(chan ipc.FetchQueueResp, 1)
	s.FetchMu.Lock()
	s.Fetches[fq.ID] = ch
	s.FetchMu.Unlock()
	defer func() { s.FetchMu.Lock(); delete(s.Fetches, fq.ID); s.FetchMu.Unlock() }()
	if err := conn.WriteJSON(fq); err != nil {
		return 0, false
	}
	select {
	case <-time.After(timeout):
		return 0, false
	case resp := <-ch:
		if resp.Err != "" {
			return 0, false
		}
		return len(resp.Messages) + resp.Remaining, true
	}
}
