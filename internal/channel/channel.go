// Package channel defines the contract every transport implements.
// Spec §4.1.
package channel

import (
	"context"
	"errors"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
)

// ErrAttachmentTooLarge marks a failure whose cause is SIZE: the attachment is
// over the transport's download ceiling, so the bot cannot fetch it at all —
// not now, not on retry, and not through any C3 recovery path. Callers use
// errors.Is to tell this apart from a transient fetch failure and say so to the
// human ("resend it in shorter parts") instead of offering a retry that is
// guaranteed to fail. (2026-07-27 incident: a 21 MB voice note failed STT twice
// and surfaced "the audio is saved and recoverable", which was false on every
// clause.)
var ErrAttachmentTooLarge = errors.New("attachment over the channel's download limit")

// ErrRefused marks what the chat doesn't take, so that trying again won't help: a new message, which then isn't there, or a
// change of one. After any other failure it can have arrived, or arrive with the next try.
var ErrRefused = errors.New("the chat refused the message")

// ErrEmitBusy reports that a route worker could not accept or durably store an
// inbound right now (saturated queue, stopped worker, or expired wait context),
// so the caller should ask its client to retry with the same client id.
var ErrEmitBusy = errors.New("route worker busy")

// DurableEmitter is an optional Host extension for channels whose acceptance
// cannot be acknowledged until the message is durably stored in the broker's
// inbound queue (e.g. web chat and boards).
//
// SubmitDurable separates worker-queue admission from durable storage
// completion so a channel never treats an already-enqueued job as unsubmitted
// when an HTTP request disconnects or its wait deadline expires:
//   - If SubmitDurable returns a non-nil error (matching ErrEmitBusy when the
//     worker queue is full, stopped, or ctx expires before enqueue; another
//     error for an invalid inbound), the job was NOT enqueued and will not be
//     stored.
//   - If SubmitDurable returns (storedCh, nil), the job IS enqueued on the
//     route worker. storedCh receives exactly one result once the worker
//     finishes durable storage (nil once persisted, observed already stored,
//     or handled by sleep gating; an error matching ErrEmitBusy if the worker
//     stops before storing it; or a non-busy error if durable persistence
//     itself fails, such as a disk error or disabled queue), without waiting
//     for debounce or downstream adapter delivery. Callers waiting on storedCh
//     should also select on Host.Done() in case the broker shuts down while a
//     worker is blocked.
//
// Note: synthesized channel events (Inbound.IsEvent()) bypass b.Queue and are
// routed through flushEvent rather than durable message storage; SubmitDurable
// reports nil on storedCh once an event job has been handled (or once an agent
// tap is persisted during worker shutdown).
type DurableEmitter interface {
	SubmitDurable(ctx context.Context, in *c3types.Inbound, sources ...*intake.Source) (<-chan error, error)
}

// AttachmentTransientError marks a fetch failure worth retrying: a network or
// deadline failure, a server 5xx, or a rate limit. After is the wait the server
// asked for (429 retry_after), or zero. Any other fetch error is permanent.
type AttachmentTransientError struct {
	After time.Duration
	Err   error
}

func (e *AttachmentTransientError) Error() string { return e.Err.Error() }
func (e *AttachmentTransientError) Unwrap() error { return e.Err }

// Channel is the contract every transport implements. Methods are called by
// the broker on its own goroutine — implementations must be safe for
// concurrent use, except Start/Stop which are sequenced.
type Channel interface {
	Name() string
	Start(ctx context.Context, host Host) error
	Stop() error

	// Capabilities returns this channel's static capability manifest. No
	// argument in v1 — RouteKey lives only in internal/broker; a RouteKey
	// arg would introduce a channel→broker import cycle.
	Capabilities() c3types.Capabilities

	SendReply(args c3types.ReplyArgs) (sentMessageID int64, err error)
	SendTyping(chatID int64, threadID *int64) error
	EditMessage(args c3types.EditArgs) (*c3types.EditResult, error)
	React(args c3types.ReactArgs) error
	DownloadAttachment(fileID string) (path string, err error)

	// StopPoll force-closes a bot-sent poll and returns its final aggregate
	// tally. The deterministic read path for poll results (the passive `poll`
	// update arrives only on close). Telegram-specific in v1 (like CreateTopic);
	// future channels may stub it with an unsupported error.
	StopPoll(chatID, messageID int64) (*c3types.PollResult, error)

	// Topic management (Telegram-specific in v1; future channels may stub).
	CreateTopic(chatID int64, name string) (topicID int64, err error)
	ValidateTopic(chatID int64, threadID int64) error
}

// PrivateTopics is implemented by a channel whose private chats can have topics, as its groups have.
type PrivateTopics interface {
	// PrivateTopics makes links to topics while they are on. Else err says, for the owner to read, how to switch them on.
	PrivateTopics() (link func(chatID, topicID int64) string, err error)
}

// ReadbackSender is the optional voice-transcript renderer implemented by a
// channel that wants a channel-native readback after STT succeeds. The broker
// discovers it with a type assertion; it is intentionally not required by
// Channel.
type ReadbackSender interface {
	SendReadback(c3types.ReadbackArgs) (sentMessageID int64, err error)
}

// VoiceStatusSender is the optional renderer of a channel that shows C3's
// notices about a voice note (no speech, failed, slow) on the note itself. The
// broker sends them through it instead of SendReply, so a session's reply,
// which always goes through SendReply, can never pose as one.
type VoiceStatusSender interface {
	SendVoiceStatus(c3types.VoiceStatusArgs) error
}

// HeldReadbackSender can include a queue count without changing transcript data.
type HeldReadbackSender interface {
	SendReadbackWithHeld(c3types.ReadbackArgs, int) (int64, error)
}

// ErrNotNow is WorkShower's and TranscribingShower's answer when the chat has had enough for the moment. Nothing was sent.
var ErrNotNow = errors.New("not now")

// TranscribingShower is for a channel whose voice notes can't show a status
// themselves. Message 0 sends the message, else it changes. Returns its number.
// ErrNotNow: the chat is busy, nothing was sent.
type TranscribingShower interface {
	ShowTranscribing(c3types.TranscribingArgs) (int64, error)
}

// WorkShower is the optional list of what an agent does now: a silent message that grows line by line and is deleted when it is
// over. It decides how the list looks and how often it changes; without it a chat shows typing. The broker decides what is on it.
type WorkShower interface {
	// ShowWork shows a new list (message 0) or replaces one, and always returns the number of a real message. minutes is for
	// how long the agent has been at work, and model names what runs it, if known.
	ShowWork(chatID int64, topicID *int64, message int64, lines []WorkLine, minutes int, model string) (int64, error)
	// RemoveWork deletes a list's message. A message that is gone already counts as deleted (nil).
	// On either call, ErrNotNow means the broker comes again; ErrRefused means the message is lost for good.
	RemoveWork(chatID int64, message int64) error
	// LastMessage is the newest message there that the channel knows, whoever wrote it.
	LastMessage(chatID int64, topicID *int64) int64
}

// WorkLine is one line of the list. Neighbouring steps can share one.
type WorkLine struct {
	Kind, Status string // of a c3types.Step
	Text         string // plain
}

// LoginLinker is the optional authenticated-web-session bridge implemented by
// a channel that can mint single-use login links. The broker type-asserts it
// after a successful claim and from the local `c3-broker web link` admin path;
// channels without browser sessions do not implement it.
type LoginLinker interface {
	HasLiveSession(userID int64) bool
	MintLoginLink(userID int64) (string, error)
}

// RouteHolder describes the CLI session currently driving one channel route.
// Since is the time at which that route claim was established. Role is
// "output" for the holder's outbound default and "input" for every other held
// route.
type RouteHolder struct {
	CLI       string
	PID       int
	CWD       string
	SessionID string
	Since     time.Time
	Role      string
}

// PresenceNotifier is the optional live-route bridge implemented by a channel
// that shows its operator which CLI session currently drives a route. The
// broker calls it asynchronously after ownership changes; holder == nil means
// the route was released.
type PresenceNotifier interface {
	SetRouteHolder(chatID int64, topicID *int64, holder *RouteHolder)
}

// BoardOwner is the one session that may claim a board. Stored with the board,
// and changed only by the owner's tap (HandOverBoard).
type BoardOwner struct {
	CLI       string `json:"cli"`
	SessionID string `json:"session_id"` // stable session id
	CWD       string `json:"cwd"`
}

// Board is one stored board. Its route is (board, Number, no topic).
type Board struct {
	Number   int64 // assigned once by the board channel, never reused
	Name     string
	Owner    BoardOwner
	Link     string // the shell URL a viewer opens
	IsClosed bool   // made read-only from the shell: never claimed again
}

// BoardKeeper is implemented by the board channel (internal/channel/web) and
// called by the broker to create, find and name boards.
type BoardKeeper interface {
	// CreateBoard stores a new board for owner. A taken name returns the
	// stored board unchanged with isCreated false, whoever owns it.
	CreateBoard(name string, owner BoardOwner) (board Board, isCreated bool, err error)
	BoardByName(name string) (Board, bool)
	BoardByNumber(number int64) (Board, bool)
	Boards() []Board
	// HandOverBoard makes to the owner of an open board, if it still is from's.
	HandOverBoard(number int64, from, to BoardOwner) error
	// StarterHTML is the embedded starter page a new board's attach result carries.
	StarterHTML() (string, error)
}

// BoardHost is the host extension the board channel calls on the broker
// (broker.BrokerHost). Boards are keyed by number.
type BoardHost interface {
	// CloseBoardRoute releases the board's route, re-picks the holder's
	// output, drops the route from its session record and tells the session.
	CloseBoardRoute(number int64) error
	// HeldCount is how many inbound messages wait in the board's queue.
	HeldCount(number int64) (int, error)
}

// BoardProvider is implemented by a channel that serves boards on its own
// listener and login (web). The broker registers BoardChannel's result right
// after that channel starts, and never when it fails to start. Never nil.
type BoardProvider interface {
	BoardChannel() Channel
}

// LocalAudioProvider is the optional retained-audio bridge implemented by a
// channel whose voice file IDs resolve to files on the broker's local disk.
// Implementations must accept only channel-minted IDs and fail closed for
// paths, unknown IDs, symlinks, and files outside their private audio store.
type LocalAudioProvider interface {
	LocalAudioPath(fileID string) (path string, err error)
}

// CertificateProvider is the optional private-CA export implemented by a
// channel that terminates TLS itself. The broker uses it only to deliver the
// public CA certificate and fingerprint to the configured operator.
type CertificateProvider interface {
	CACertificatePEM() (pem []byte, sha256Fingerprint string, err error)
}

// AddressWaiter is implemented by a channel that can start before this host has
// the address it listens on. MissingAddress is that address, or "" once it is
// served.
type AddressWaiter interface {
	MissingAddress() string
}

// ChatFrontProvider is the optional bridge implemented by a web channel that
// can serve its chat through an authenticated front. ChatFrontOrigin is that
// front's origin as the running channel enforces it, or "" when it serves none.
type ChatFrontProvider interface {
	ChatFrontOrigin() string
}

// Host is what the broker passes to a Channel. Subset of plugin.Host scoped
// to channel concerns (config + emit + log + done + gate).
type Host interface {
	Config(name string, target any) error
	// Emit submits an inbound to the broker's per-route worker pool. It returns
	// true when the inbound was accepted onto a worker queue. Acceptance is not
	// durability: the worker persists it later, so a crash between true and that
	// append can lose it. False means it was not accepted or persisted; the
	// channel remains the retry authority and must leave the source available for
	// redelivery (an HTTP channel should return a retryable failure).
	Emit(in *c3types.Inbound, sources ...*intake.Source) bool
	Logf(format string, args ...any)
	Done() <-chan struct{}

	// NotifyHealth reports a channel fetch-health transition (UP->DOWN /
	// DOWN->UP). The broker updates the `c3-broker status` health cache, logs
	// the edge, retries parked voice work on UP, and writes `health.json` for
	// the ambient status line (no desktop popups or CLI broadcasts). MUST be
	// called only on an edge (not per attempt) and MUST NOT block.
	NotifyHealth(ev c3types.HealthEvent)

	// GateInbound runs an inbound through the allowlist + pairing gate.
	// Channels MUST call this before Emit and act on the decision:
	//   - GateInboundAllow:        forward to Emit.
	//   - GateInboundDrop:         silently discard (do NOT log content).
	//   - GateInboundPairConsumed: silently discard; the broker has
	//     already mutated state (allowlist + pairing window).
	// See internal/broker/pairing.go for the policy.
	GateInbound(in *c3types.Inbound) GateInboundDecision

	// HandleCommand lets the channel hand a recognized bot command (e.g.
	// "/status") to the broker for direct handling. Returns the reply text and
	// handled=true when the broker owns the command — the channel then sends the
	// reply itself and MUST NOT gate, emit, queue, or route the message. Returns
	// ("", false) for anything the broker does not handle (the channel proceeds
	// with normal gating/routing). The command is broker-handled, not agent
	// input.
	HandleCommand(in *c3types.Inbound) (reply string, handled bool)
}

// GateInboundDecision mirrors broker.GateDecision but lives at the channel
// boundary so internal/channel doesn't import internal/broker.
type GateInboundDecision int

const (
	GateInboundAllow GateInboundDecision = iota
	GateInboundDrop
	GateInboundPairConsumed
)
