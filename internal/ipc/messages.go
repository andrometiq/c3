package ipc

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/mappings"
)

// RouteRef is the additive wire description of one held route. The canonical
// definition lives with SessionAttachment so persistence and IPC cannot drift.
type RouteRef = mappings.RouteRef

// RouteID names a route in one string. A tool call with it in only_route is refused once the session has another one.
func RouteID(channel string, chatID int64, topicID *int64) string {
	if topicID == nil {
		return fmt.Sprintf("%s/%d", channel, chatID)
	}
	return fmt.Sprintf("%s/%d/%d", channel, chatID, *topicID)
}

// InboundMsg is the broker → adapter push for a single normalized inbound
// message. The adapter translates this into its host CLI's notification
// dialect (Claude Code: notifications/claude/channel; Codex: log + inbox).
type InboundMsg struct {
	Op      Op              `json:"op"` // = OpInbound
	Inbound c3types.Inbound `json:"inbound"`

	// Pending is the number of messages STILL queued for this route AFTER the
	// lines this push covered (i.e. backlog the live push did not cover). The
	// Claude adapter appends a "(N pending — call fetch_queue)" recovery nudge to
	// the push when Pending > 0, so a stuck backlog item is surfaced on the next
	// successful push — not only at the next re-attach.
	Pending int `json:"pending,omitempty"`
	// Covered is the number of durable queue lines this (possibly MERGED) push
	// covers. A debounced batch of N stored lines is delivered as ONE merged
	// notification; the adapter echoes Covered back in InboundDeliveredMsg.Count
	// so the broker Consumes exactly those N lines on ack (not just 1, which
	// would orphan N-1 as phantom backlog). Defaults to 1 (single-message push /
	// older brokers).
	Covered int `json:"covered,omitempty"`
	// DeliveryToken is a broker-minted, per-push correlation token. Adapters
	// echo it in InboundDeliveredMsg so the broker can identify the exact route
	// and durable records this ack covers even when two outstanding pushes share
	// one MessageID. Empty is the legacy wire shape.
	DeliveryToken string `json:"delivery_token,omitempty"`
	// RecordIDs identifies the durable rows covered by this push.
	RecordIDs []string `json:"record_ids,omitempty"`
}

// ToolCallReq is the adapter → broker forward of an MCP tool call. The broker
// dispatches to the channel module identified by Inbound.Channel-or-claim.
type ToolCallReq struct {
	Op   Op             `json:"op"` // = OpToolCall
	ID   string         `json:"id"`
	Name string         `json:"name"`
	Args map[string]any `json:"args"`
}

// ToolResultMsg is the broker → adapter response to a ToolCallReq.
type ToolResultMsg struct {
	Op     Op             `json:"op"` // = OpToolResult
	ID     string         `json:"id"`
	Result map[string]any `json:"result,omitempty"`
	Error  *ErrorPayload  `json:"error,omitempty"`
}

// CodeNoAnswer is the ErrorPayload.Code of a call that the broker passed on and heard no more of: it may have been
// done, or be done yet.
const CodeNoAnswer = -32001

// ErrorPayload carries a tool call's error.
type ErrorPayload struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// FetchQueueReq is the adapter → broker pull of held inbound for the stub's
// held routes. Without Channel it visits output first and then claim order;
// Channel restricts it to one held route. Limit caps the combined batch
// (default applied by the adapter: 3, max 50); All=true overrides Limit and
// drains everything. Ack=true consumes; Ack=false peeks.
type FetchQueueReq struct {
	Op Op     `json:"op"` // = OpFetchQueue
	ID string `json:"id"`
	// Channel optionally restricts the pull to one held route, selected by
	// channel name or held Telegram topic name. Absent drains all held routes.
	// Additive + omitempty: older callers retain the broker's default behavior.
	Channel string `json:"channel,omitempty"`
	Mode    string `json:"mode,omitempty"`
	Limit   int    `json:"limit,omitempty"`
	All     bool   `json:"all,omitempty"`
	Ack     bool   `json:"ack"`
	// Identities (with Ack=false) asks for Members beside Messages, so that the
	// caller can then take exactly those with a FetchTakeMsg. A broker that doesn't
	// know the field sends none.
	Identities bool `json:"identities,omitempty"`
	// Raw preserves legacy unknown-field decoding, including non-boolean values.
	Lease json.RawMessage `json:"lease,omitempty"`
}

// FetchTakeMsg takes messages from the queue that a fetch with Identities brought.
// It gets no answer. Of the routes that the session holds, the broker removes the
// rows that are still as they were; a row that changed since stays queued.
type FetchTakeMsg struct {
	Op      Op                   `json:"op"` // = OpFetchTake
	Members []FetchReceiptMember `json:"members"`
}

// FetchQueueResp is the broker → adapter response to FetchQueueReq. Messages
// are the oldest up-to-Limit (or all) held inbound with full content; Remaining
// is the count still queued after this batch. Err is set (and Messages nil) on
// failure (e.g. no route claimed).
type FetchQueueResp struct {
	Op             Op                   `json:"op"` // = OpFetchQueueResult
	ID             string               `json:"id"`
	Messages       []c3types.Inbound    `json:"messages,omitempty"`
	Remaining      int                  `json:"remaining"`
	Err            string               `json:"err,omitempty"`
	LeaseToken     string               `json:"lease_token,omitempty"`
	Members        []FetchReceiptMember `json:"members,omitempty"`
	ReceiptTrailer string               `json:"receipt_trailer,omitempty"`
	BlockedOn      *BlockedOn           `json:"blocked_on,omitempty"`
}

type BlockedOn struct {
	RecordID string `json:"record_id"`
	Reason   string `json:"reason"`
}

type IntakeMetadata struct {
	Source           *intake.Source          `json:"source"`
	AttachmentsState intake.AttachmentsState `json:"attachments_state"`
}

// ObserveReq is the adapter → broker READ-ONLY peek of a topic's held inbound,
// resolved by Name / Target="dm" / TopicID(+Group) exactly like attach, but
// WITHOUT claiming the route. It is the panel's "Watch" primitive: it never
// consumes and never steals, so a Claude Code session can keep the exclusive
// claim (and keep replying) while the panel displays the same inbox. Limit/All
// mirror FetchQueueReq; Ack is implicitly false (there is no consuming observe).
type ObserveReq struct {
	Op      Op     `json:"op"` // = OpObserve
	ID      string `json:"id"`
	Channel string `json:"channel,omitempty"` // "" → broker default channel
	Name    string `json:"name,omitempty"`
	Target  string `json:"target,omitempty"` // "dm"
	TopicID *int64 `json:"topic_id,omitempty"`
	Group   string `json:"group,omitempty"`
	Limit   int    `json:"limit,omitempty"`
	All     bool   `json:"all,omitempty"`
}

// ObserveResp is the broker → adapter response to ObserveReq: the peeked
// Messages (oldest up-to-Limit/all, full content — same shape as
// FetchQueueResp) PLUS the resolved topic identity and its current Holder.
//
// Status distinguishes a clean peek ("ok") from a resolution outcome the panel
// renders differently: "not_found" (offer take-over-creates), "ambiguous",
// "dm_unconfigured", "no_channel". Holder is nil when the topic is unclaimed
// (or held only by a dead session); HeldByYou is true when the CALLING stub is
// the live holder (so the panel can enable the owner-only consume affordances).
// Err carries a transient peek failure (worker busy/stopped) without changing
// the resolved identity.
type ObserveResp struct {
	Op        Op                `json:"op"` // = OpObserveResult
	ID        string            `json:"id"`
	OK        bool              `json:"ok"`
	Status    string            `json:"status"` // "ok" | "not_found" | "ambiguous" | "dm_unconfigured" | "no_channel"
	Channel   string            `json:"channel,omitempty"`
	ChatID    int64             `json:"chat_id,omitempty"`
	TopicID   *int64            `json:"topic_id,omitempty"`
	Name      string            `json:"name,omitempty"`
	Group     string            `json:"group,omitempty"`
	Holder    *Holder           `json:"holder,omitempty"`      // nil = unclaimed (or dead holder)
	HeldByYou bool              `json:"held_by_you,omitempty"` // the calling stub is the live holder
	Messages  []c3types.Inbound `json:"messages,omitempty"`
	Remaining int               `json:"remaining,omitempty"`
	Err       string            `json:"err,omitempty"`
}

// InboundDeliveredMsg is the Claude adapter → broker live-push ack. The broker
// Consumes the queued line(s) the push covered only after OK=true, so a push the
// adapter never accepted stays queued (backlog + recovery nudge). OK=false is a
// reported failure (the broker leaves it queued and may retry). Count is the
// number of durable queue lines this (possibly merged) push covered — the
// adapter echoes InboundMsg.Covered back so the broker Consumes exactly that many
// lines. DeliveryToken echoes InboundMsg.DeliveryToken and identifies the exact
// pushed route + durable records; empty invokes the fail-toward-duplicate legacy
// MessageID fallback.
type InboundDeliveredMsg struct {
	Op            Op     `json:"op"` // = OpInboundDelivered
	UpdateID      int64  `json:"update_id"`
	OK            bool   `json:"ok"`
	Count         int    `json:"count,omitempty"`
	DeliveryToken string `json:"delivery_token,omitempty"`
}

// RetranscribeReq is the adapter → broker request to re-run the STT chain over a
// cached voice attachment by FileID. MessageID is optional: when the matching
// message is still queued, its stored Text is refreshed in place.
type RetranscribeReq struct {
	Op        Op     `json:"op"` // = OpRetranscribe
	ID        string `json:"id"`
	FileID    string `json:"file_id"`
	MessageID int64  `json:"message_id,omitempty"`
}

// RetranscribeResp is the broker → adapter response to RetranscribeReq. Text is
// the fresh transcript; Err is set (Text empty) when the provider chain still
// fails.
type RetranscribeResp struct {
	Op   Op     `json:"op"` // = OpRetranscribeResult
	ID   string `json:"id"`
	Text string `json:"text,omitempty"`
	Err  string `json:"err,omitempty"`
}

// AskRegisterReq is the adapter → broker registration of a blocking, correlated
// `ask`. It carries NO route field — the broker derives the route from the
// stub's current claim (mirroring how OpToolCall is routed). AskID is generated
// adapter-side (8-char base32) and used to correlate the later OpAskResult back
// to the waiting tool call. Multi and AllowSkip are implemented by the broker;
// AllowOther and FreeText are reserved, not read.
type AskRegisterReq struct {
	Op         Op       `json:"op"` // = OpAskRegister
	AskID      string   `json:"ask_id"`
	Question   string   `json:"question"`
	Options    []string `json:"options,omitempty"`
	Multi      bool     `json:"multi,omitempty"`
	AllowOther bool     `json:"allow_other,omitempty"` // reserved, not read
	AllowSkip  bool     `json:"allow_skip,omitempty"`
	FreeText   bool     `json:"free_text,omitempty"` // reserved, not read

	// Waits: see PermissionReq.Waits.
	Waits bool `json:"waits,omitempty"`

	// NotForGuests has a guest chat refuse the question, with IsGuestChat in the answer.
	NotForGuests bool `json:"not_for_guests,omitempty"`

	// OwnerOnly has the owner's tap count alone, not another operator's. Without a known owner it is refused. A broker
	// from before this field lets any operator answer.
	OwnerOnly bool `json:"owner_only,omitempty"`

	// OnlyRoute has the question refused once the session has another chat, as only_route does for a tool call.
	OnlyRoute string `json:"only_route,omitempty"`
}

// ToolFullAccess is C3's own question, by a tool call without arguments, whether a T3 thread keeps full access in the
// chat that the session holds. No agent is offered it.
const ToolFullAccess = "full_access"

// The answers to it.
const (
	FullAccessKeep  = "keep"  // the owner trusts the chat
	FullAccessAsk   = "ask"   // the owner may allow it for the thread
	FullAccessNever = "never" // guests read the chat, or C3 doesn't know its owner
)

// AskSettledMsg is the adapter → broker report of how a question ended.
// Fire-and-forget, and owner-checked like PermissionSettledMsg.
type AskSettledMsg struct {
	Op    Op     `json:"op"` // = OpAskSettled
	AskID string `json:"ask_id"`
	// Outcome: "accepted" (the tapped answer counts), "answered" (in the host),
	// "chat" (by a message in the chat), "closed" (no answer).
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"` // why it closed
}

// SessionIdleMsg is the adapter's report on when a thread's last work ended.
// Send it whenever that changes, and before the first look at the queue: a
// broker that hasn't heard keeps the thread awake.
type SessionIdleMsg struct {
	Op Op `json:"op"` // = OpSessionIdle
	// Since is zero while something is at work or waits for the user, and when
	// the end isn't known.
	Since time.Time `json:"since,omitzero"`
}

// WorkUpdateMsg is what the turn at work, or the last one, looks like for one of
// the connection's chats. Send it when that changes, at most once a second, and
// every 30 seconds while something runs: a broker that hears nothing for two
// minutes ends the list.
type WorkUpdateMsg struct {
	Op   Op           `json:"op"` // = OpWorkUpdate
	Work c3types.Work `json:"work"`
}

// SessionAwakeMsg is the broker's word that the operator woke a thread. Look at
// the queue before you hand over any push that comes after it.
type SessionAwakeMsg struct {
	Op    Op        `json:"op"` // = OpSessionAwake
	Since time.Time `json:"since"`
}

// AskRegisteredMsg is the broker → adapter SYNCHRONOUS ack to AskRegisterReq.
// OK=true means the question + inline keyboard was sent (MessageID is the sent
// message's id); OK=false means a fast failure (ask before attach, oversized
// keyboard, channel/send error) carried in Err so the tool call bails fast
// instead of blocking the full answer timeout.
type AskRegisteredMsg struct {
	Op          Op     `json:"op"` // = OpAskRegistered
	AskID       string `json:"ask_id"`
	OK          bool   `json:"ok"`
	Err         string `json:"err,omitempty"`
	MessageID   int64  `json:"message_id,omitempty"`
	IsGuestChat bool   `json:"is_guest_chat,omitempty"` // refused for AskRegisterReq.NotForGuests, in OnlyRoute
	OnlyRoute   string `json:"only_route,omitempty"`    // refused for AskRegisterReq.OnlyRoute, which was this
}

// AskResultMsg is the broker → adapter UNSOLICITED push of a human's answer to a
// previously-registered ask. Correlated to the waiting tool call by AskID;
// delivered to the route holder exactly like OpInbound. Err is set (Answer zero)
// only on an internal resolution failure.
type AskResultMsg struct {
	Op     Op        `json:"op"` // = OpAskResult
	AskID  string    `json:"ask_id"`
	Answer AskAnswer `json:"answer"`
	Err    string    `json:"err,omitempty"`
}

// AskAnswer is the channel-neutral answer payload. Phase 1 only ever sets
// Selected (one element, the tapped option) or TimedOut. Text / Skipped are
// reserved for the Phase 2 taxonomy (free-text / Other / Skip).
type AskAnswer struct {
	Selected []string `json:"selected,omitempty"`
	Text     string   `json:"text,omitempty"`
	Skipped  bool     `json:"skipped,omitempty"`
	TimedOut bool     `json:"timed_out,omitempty"`
}

// PermissionReq is the adapter → broker relay of a Claude Code tool-use
// permission prompt. Like AskRegisterReq it carries NO route — the broker derives
// it from the stub's current claim. RequestID is the harness-minted id (5 letters
// [a-km-z]) used to correlate the later OpPermissionVerdict back to the prompt.
// ToolName names the tool awaiting approval; Preview is a short, already-truncated
// input snippet (input_preview, falling back to the description) — never a secret
// body. Fire-and-forget: the broker sends no synchronous ack.
type PermissionReq struct {
	Op        Op     `json:"op"` // = OpPermissionRequest
	RequestID string `json:"request_id"`
	ToolName  string `json:"tool_name,omitempty"`
	Preview   string `json:"preview,omitempty"`

	// Waits keeps the prompt open without a time limit, for a host that waits as
	// long as it takes. It closes when its session leaves the chat, and an
	// adapter whose process is replaced posts what its host still has open again.
	// A tap then shows as sent, no more: the adapter says how the prompt ended,
	// with PermissionSettledMsg (or AskSettledMsg), always.
	Waits bool `json:"waits,omitempty"`
	// MessageDeclines has the open card say that a message in the chat counts
	// as Deny, for a host whose turn takes in no message while it waits.
	MessageDeclines bool `json:"message_declines,omitempty"`

	// Input is the whole input of the call, as it would run. The broker then
	// writes the card itself: every field by its name, and in a file that the
	// card replies to when that is too long. Folder and MCPServer say where the
	// call runs and whose tool it is. Preview holds only what else there is to
	// say, such as the agent's reason. For a prompt that Waits only.
	Input     json.RawMessage `json:"input,omitempty"`
	Folder    string          `json:"folder,omitempty"`
	MCPServer *MCPServer      `json:"mcp_server,omitempty"`

	// AllowSession asks the broker to show an owner-only "Allow for session"
	// button alongside Allow/Deny when the host explicitly offered a
	// session-scoped approval (e.g. T3's acceptForSession). Only honored for
	// waiting prompts in non-guest chats when the owner (master_user_id) is
	// configured.
	AllowSession bool `json:"allow_session,omitempty"`
}

// PermissionSettledMsg is the adapter → broker report that a relayed prompt
// was resolved in the CLI. Outcome is "allow" when the transcript tool_result
// is not an error and "unknown" otherwise. A prompt that waits also ends as
// "deny", "answered" (in the host, the verdict not known) or "not_run", with a
// Reason such as "T3 restarted", or as "timed_out" when its adapter denied it
// because nobody answered (see CapabilityT3Config), with a Reason such as "Owner
// unavailable". Fire-and-forget: there is no reply.
type PermissionSettledMsg struct {
	Op        Op     `json:"op"` // = OpPermissionSettled
	RequestID string `json:"request_id"`
	Outcome   string `json:"outcome"`
	Reason    string `json:"reason,omitempty"`
}

// PermissionUnsent stands in a verdict's place when the card of a prompt that waits couldn't be sent.
const PermissionUnsent = "unsent"

// PermissionRefused is the same for a card that is never sent, because it would show one of C3's own keys.
const PermissionRefused = "refused"

// PermissionVerdictMsg is the broker → adapter UNSOLICITED push of a human's
// Allow/Deny verdict for a previously-relayed permission_request. Behavior is the
// STRING "allow" | "deny" (matching the reference Telegram plugin's contract);
// the adapter emits it into Claude Code as notifications/claude/channel/permission
// {request_id, behavior}. Correlated to the prompt by RequestID; delivered to the
// route holder exactly like OpInbound.
type PermissionVerdictMsg struct {
	Op        Op     `json:"op"` // = OpPermissionVerdict
	RequestID string `json:"request_id"`
	Behavior  string `json:"behavior"`
}

// QueuedItem is one compact backlog-summary row carried in AttachedMsg. Preview
// is a short, truncated text snippet (never the full body); Unix is the
// message's timestamp.
type QueuedItem struct {
	MessageID int64  `json:"message_id"`
	Sender    string `json:"sender,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Unix      int64  `json:"unix,omitempty"`
	Preview   string `json:"preview,omitempty"`
}

// HelloMsg is sent by the adapter on connect.
type UpgradeHint struct {
	Path  string `json:"path"`
	Build string `json:"build"`
}

type HelloMsg struct {
	ReceiptShapeDrift string          `json:"receipt_shape_drift,omitempty"`
	Build             string          `json:"build,omitempty"`
	ResumeContract    string          `json:"resume_contract,omitempty"`
	UpgradeDisabled   bool            `json:"upgrade_disabled,omitempty"`
	Delivery          json.RawMessage `json:"delivery,omitempty"`
	Op                Op              `json:"op"` // = OpHello
	CLI               string          `json:"cli"`
	PID               int             `json:"pid"`
	CWD               string          `json:"cwd"`
	Capabilities      []string        `json:"capabilities,omitempty"`

	// CannotRenderChannels is the legacy delivery gate. New adapters set it true
	// for both queue_only and probing, so old brokers safely hold unproven routes.
	// Absent fields retain the old adapter default. RenderState/RenderReason are
	// additive; a new broker permits exactly one probing push pending confirmation.
	CannotRenderChannels bool   `json:"cannot_render_channels,omitempty"`
	RenderState          string `json:"render_state,omitempty"`
	RenderReason         string `json:"render_reason,omitempty"`

	// ProtocolVersion is the IPC wire-protocol version this adapter speaks (see
	// ipc.ProtocolVersion for the bump rule). Additive + omitempty: an adapter
	// that predates versioning omits it, and absence means version 1 — the
	// broker normalizes with PeerProtocolVersion. A mismatch keeps safe operations
	// live but sensitive state changes are refused outside the explicit
	// compatibility window; `c3 update` can therefore be diagnosed without
	// allowing an unknown dialect to mutate claims or queues.
	ProtocolVersion int `json:"protocol_version,omitempty"`

	// Thread names the session within the process, for an adapter that serves
	// several sessions from one PID and holds one connection for each. It is part
	// of the session's identity, and an empty thread never equals a named one. A
	// broker that predates it takes all threads of a process for one session, so
	// such an adapter offers CapabilityThreads and stops when it is not accepted.
	Thread string `json:"thread,omitempty"`
}

// CapabilityThreads is the hello capability of a broker that keeps the threads
// of one process apart.
const CapabilityThreads = "threads:1"

// CapabilityRoutes is the hello capability of a broker that tells a thread the
// whole set of routes it holds: every answer to recover_session names it, and a
// system event says when any of them is lost.
const CapabilityRoutes = "routes:1"

// CapabilityWork is the hello capability of a broker that takes OpWorkUpdate.
const CapabilityWork = "work:1"

// CapabilityT3Queued is the hello capability of a broker that takes OpT3Queued.
const CapabilityT3Queued = "t3_queued:1"

// CapabilityPermSession is the hello capability of a broker that supports
// AllowSession on PermissionReq, "allow_session" verdicts, and "allow_session"
// outcomes on PermissionSettledMsg.
const CapabilityPermSession = "perm_session:1"

// CapabilityT3Policy is the hello capability of a broker that takes OpT3Policy
// (with OpT3PolicyAck) to gate T3 Antigravity PreToolUse policy evaluation
// (agy_allow_commands and agy_allow_read_roots) and sends OpT3HookReply when a
// T3 Antigravity hook auto-approves c3_t3.reply.
const CapabilityT3Policy = "t3_policy:1"

// CapabilityT3Config is the hello capability of a T3 thread's connection that
// takes OpT3Config, and of a broker that sends it and that shows a "timed_out"
// outcome on PermissionSettledMsg.
const CapabilityT3Config = "t3_config:1"

// CapabilityTurns is the hello capability of an adapter that says when its
// session is in a turn, and of a broker that then keeps taps back.
const CapabilityTurns = "turns:1"

// RecoverSessionReq is the adapter → broker request to re-attach a resumed
// session to its last topic, keyed on the STABLE session id (the transcript /
// --resume id) which the adapter learned from the SessionStart-hook handoff.
// Sent shortly after hello on the adapter's existing connection (NOT at hello —
// the SessionStart hook fires ~2s after the adapter spawns, so recovery cannot
// happen during the handshake). The broker maps the stub→stable-id directly
// from this request, so it never needs the ephemeral instance-id.
type RecoverSessionReq struct {
	Op              Op     `json:"op"` // = OpRecoverSession
	StableSessionID string `json:"stable_session_id"`
	CWD             string `json:"cwd,omitempty"`
}

// RecoverSessionResp is the broker → adapter response to RecoverSessionReq.
// Recovered=true means the broker claimed the session's last route for the
// stub; the adapter surfaces this via a post-hello notification (with the held
// backlog count). Recovered=false (no/expired/tombstoned attachment, route held
// by another live session, or the stub was already attached) is silent — today's
// behavior, zero regression.
type RecoverSessionResp struct {
	Op          Op     `json:"op"` // = OpRecoverSessionResult
	Recovered   bool   `json:"recovered"`
	Channel     string `json:"channel,omitempty"`
	ChatID      int64  `json:"chat_id,omitempty"`
	TopicID     *int64 `json:"topic_id,omitempty"`
	Name        string `json:"name,omitempty"`
	Group       string `json:"group,omitempty"`
	QueuedCount int    `json:"queued_count,omitempty"`
	// QueuedSummary is a compact preview of the oldest held messages (up to
	// backlogSummaryMax) on the recovered route — the same shape a normal
	// attach's AttachedMsg carries. The adapter surfaces these into the resumed
	// session (sender + kind + preview + total) and instructs the agent to drain
	// the rest via fetch_queue. Additive + omitempty: nil for an empty queue and
	// for older brokers.
	QueuedSummary []QueuedItem `json:"queued_summary,omitempty"`
	// Routes and Output describe the complete held set, whether or not this
	// request recovered any of it; a broker that accepts CapabilityRoutes never
	// leaves them out. Additive + omitempty keeps older adapters wire-compatible.
	Routes []RouteRef `json:"routes,omitempty"`
	Output *RouteRef  `json:"output,omitempty"`
	// ChannelCaps: see AttachedMsg.ChannelCaps.
	ChannelCaps map[string]*c3types.Capabilities `json:"channel_caps,omitempty"`
	// Notice carries a short reason when a remembered route was not re-attached
	// on resume (another live session holds it, board closed or given away, record too old,
	// or auto-attach is off). Additive + omitempty.
	Notice string `json:"notice,omitempty"`
	Err    string `json:"err,omitempty"`
	// AwakeSince is when the operator last woke a T3 thread, which may not have got its SessionAwakeMsg. What was
	// written before answers no question.
	AwakeSince time.Time `json:"awake_since,omitzero"`
	// InTerminals, for a T3 thread, are the sessions that terminals have open now. Only T3 knows if it is the thread's own.
	InTerminals []T3Session `json:"in_terminals,omitempty"`
}

// HelloAckMsg is the broker's response to HelloMsg.
type HelloAckMsg struct {
	AcceptedCapabilities []string            `json:"accepted_capabilities,omitempty"`
	Build                string              `json:"build,omitempty"`
	Upgrade              *UpgradeHint        `json:"upgrade,omitempty"`
	Delivery             *DeliveryAcceptance `json:"delivery,omitempty"`
	Op                   Op                  `json:"op"` // = OpHelloAck
	ConnID               uint64              `json:"conn_id"`
	AutoAttached         bool                `json:"auto_attached"`
	Mapping              *Mapping            `json:"mapping,omitempty"`
	ClaimHolder          *Holder             `json:"claim_holder,omitempty"`
	NoConfig             bool                `json:"no_config,omitempty"`
	NoMapping            bool                `json:"no_mapping,omitempty"`

	// Capabilities carries the resolvable channel's static capability
	// manifest so the adapter can fold GuidanceFor(caps) into the agent's
	// MCP-initialize instructions (Claude) / AGENTS.md surface (Codex).
	// Additive + omitempty: nil for older brokers that predate the CMG
	// build, and nil when no channel is resolvable for the connection's
	// route (the adapter falls back to a sensible default in that case).
	// Additive-omitempty is what makes that safe across builds; the handshake
	// now ALSO carries an explicit ProtocolVersion (below) for the changes
	// additive-omitempty cannot cover.
	Capabilities *c3types.Capabilities `json:"capabilities,omitempty"`

	// ProtocolVersion is the IPC wire-protocol version the BROKER speaks (see
	// ipc.ProtocolVersion for the bump rule). Additive + omitempty: a broker
	// that predates versioning omits it, and absence means version 1. The
	// adapter logs a mismatch; the handshake and safe operations continue, while
	// sensitive state changes may be refused until versions match.
	ProtocolVersion int `json:"protocol_version,omitempty"`
}

// Holder identifies a claim holder for diagnostic responses.
type Holder struct {
	CLI    string `json:"cli"`
	PID    int    `json:"pid"`
	CWD    string `json:"cwd"`
	Thread string `json:"thread,omitempty"`
}

// Label names the holder in one line: "claude pid 42".
func (h Holder) Label() string {
	label := fmt.Sprintf("%s pid %d", h.CLI, h.PID)
	if h.Thread != "" {
		label += fmt.Sprintf(" thread %q", h.Thread)
	}
	return label
}

// Mapping is the wire-shape mirror of mappings.Mapping (avoiding a circular
// import). Populated by the broker on hello_ack when an auto-attach is
// possible.
type Mapping struct {
	Channel string `json:"channel"`
	ChatID  int64  `json:"chat_id"`
	TopicID *int64 `json:"topic_id,omitempty"`
	Name    string `json:"name"`
	Group   string `json:"group,omitempty"`
}

// ReleaseReq is sent by the adapter to drop claims without disconnecting.
// Target selects one held route by channel or Telegram topic name; absent
// preserves the legacy detach-all behavior. Additive + omitempty, so no
// protocol-version bump is required.
type ReleaseReq struct {
	Op     Op     `json:"op"` // = OpRelease
	Target string `json:"target,omitempty"`
}

// ReleaseResp reports the complete held set after a targeted release. Bare
// release remains fire-and-forget for backward compatibility. This response
// and op are additive, so no protocol-version bump is required.
type ReleaseResp struct {
	Op     Op         `json:"op"` // = OpReleaseResult
	OK     bool       `json:"ok,omitempty"`
	Routes []RouteRef `json:"routes,omitempty"`
	Output *RouteRef  `json:"output,omitempty"`
	Err    string     `json:"err,omitempty"`
}

// ByeReq is sent by the adapter for clean disconnect.
type ByeReq struct {
	Op Op `json:"op"` // = OpBye
}

// ListTopicsReq is sent by the adapter to fetch the topics registry.
type ListTopicsReq struct {
	Op Op `json:"op"` // = OpListTopics
}

// TopicsListMsg is the broker's response to ListTopicsReq. It also includes a
// registered channel's named non-topic route (currently web).
type TopicsListMsg struct {
	Op     Op           `json:"op"` // = OpTopicsList
	Topics []TopicEntry `json:"topics"`
}

// ListClaimsReq is sent by a status-style client (CLI subcommand or any
// adapter) to fetch a snapshot of the broker's live route-claim table.
type ListClaimsReq struct {
	Op Op `json:"op"` // = OpListClaims
}

// ClaimsListMsg is the broker's response to ListClaimsReq. Each entry is a
// (route, holder) pair as the broker currently sees it. Renders into
// `c3-broker status` output for the operator.
type ClaimsListMsg struct {
	Op     Op           `json:"op"` // = OpClaimsList
	Claims []ClaimEntry `json:"claims"`
}

// ClaimEntry is one row of ClaimsListMsg.Claims. Includes the topic name
// when the route corresponds to a known topic in mappings.json (lookup is
// best-effort; empty when the route is a DM or a yet-unregistered topic).
type ClaimEntry struct {
	HolderBuild        string    `json:"holder_build,omitempty"`
	AcceptedBy         string    `json:"accepted_by,omitempty"`
	ConfirmedTransport string    `json:"confirmed_transport,omitempty"`
	ConfirmedAt        time.Time `json:"confirmed_at,omitzero"`
	RenderState        string    `json:"render_state,omitempty"`
	RenderReason       string    `json:"render_reason,omitempty"`
	Channel            string    `json:"channel"`
	ChatID             int64     `json:"chat_id"`
	HasTopic           bool      `json:"has_topic"`
	TopicID            int64     `json:"topic_id,omitempty"`
	TopicName          string    `json:"topic_name,omitempty"`
	GroupName          string    `json:"group_name,omitempty"`
	HolderCLI          string    `json:"holder_cli"`
	HolderPID          int       `json:"holder_pid"`
	HolderCWD          string    `json:"holder_cwd,omitempty"`
	HolderThread       string    `json:"holder_thread,omitempty"`
	ConnID             uint64    `json:"conn_id"`
	Connected          bool      `json:"connected"`
	// IsOutput marks the holder's outbound-default route. It is additive and
	// omitted for input-only routes and older brokers.
	IsOutput bool `json:"is_output,omitempty"`
}

// ListHealthReq is sent by a status-style client to fetch a snapshot of the
// broker's per-channel cached fetch-health (the last HealthEvent per channel).
type ListHealthReq struct {
	Op Op `json:"op"` // = OpListHealth
}

// WebLoginLinkReq asks the running broker to mint and deliver a fresh web
// login link through the configured Telegram operator DM.
type WebLoginLinkReq struct {
	Op Op `json:"op"` // = OpWebLoginLink
}

// WebLoginLinkReply reports whether the link was delivered. The link itself is
// never returned over IPC; it stays on the authenticated Telegram DM path.
type WebLoginLinkReply struct {
	Op  Op     `json:"op"` // = OpWebLoginLinkReply
	OK  bool   `json:"ok"`
	Err string `json:"err,omitempty"`
}

// WebCAReq asks the running broker to deliver the web private-CA certificate
// through the configured Telegram operator DM.
type WebCAReq struct {
	Op Op `json:"op"` // = OpWebCA
}

// WebCAReply reports whether the public CA certificate was delivered.
type WebCAReply struct {
	Op          Op     `json:"op"` // = OpWebCAReply
	OK          bool   `json:"ok"`
	Err         string `json:"err,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// HealthListMsg is the broker's response to ListHealthReq. One entry per channel
// that has reported at least one health edge. Renders into the `c3-broker
// status` "Channel health:" section.
type HealthListMsg struct {
	Op     Op            `json:"op"` // = OpHealthList
	Health []HealthEntry `json:"health"`
	// QueueDegraded is true when this broker failed to open its durable queue at
	// startup and kept running in loud-degrade mode. Additive + omitempty lets
	// an older status client ignore it and preserves the healthy/legacy frame.
	QueueDegraded bool `json:"queue_degraded,omitempty"`
	// WebCAFingerprint is present when the registered web channel terminates
	// TLS with its private CA. It lets status render the live trust anchor.
	WebCAFingerprint string `json:"web_ca_fingerprint,omitempty"`
	// WebMissingAddress is the web channel's listen address while this host
	// doesn't have it yet, so nothing is served there.
	WebMissingAddress string `json:"web_missing_address,omitempty"`
}

// HealthEntry is one channel's last-known fetch-health for status rendering.
// SinceUnix / DownForSec are wire-friendly encodings (the status client formats
// them). State is "up" | "down". LastSuccessAgoSec is the seconds since the last
// successful fetch (for the UP line); omitted (0) when unknown.
type HealthEntry struct {
	Channel    string `json:"channel"`
	State      string `json:"state"` // "up" | "down"
	SinceUnix  int64  `json:"since_unix,omitempty"`
	Consec     int    `json:"consec,omitempty"`
	Reason     string `json:"reason,omitempty"`
	DownForSec int64  `json:"down_for_sec,omitempty"`
}

// TopicEntry is one row in TopicsListMsg.Topics. RouteKind="dm" identifies a
// named non-topic route. Also reused by Proposal.Existing to describe a
// found-but-not-claimed topic (in which case ClaimedBy is nil).
type TopicEntry struct {
	Channel   string  `json:"channel"`
	ChatID    int64   `json:"chat_id"`
	TopicID   int64   `json:"topic_id"`
	Name      string  `json:"name"`
	Group     string  `json:"group,omitempty"`
	RouteKind string  `json:"route_kind,omitempty"` // "dm" for a non-topic route such as web
	ClaimedBy *Holder `json:"claimed_by,omitempty"`
}

// AttachStatus is a typed enum describing the outcome of an attach IPC
// op. Added 2026-05-19 so calling agents can distinguish "user must
// configure C3" (no_topics_configured) from "CLI host policy layer
// rejected the call before it reached the adapter" (policy_rejected)
// from "success" (ok). Pre-2026-05-19 messages omit the field;
// consumers treat absence as "interpret OK/Err/Proposal as before."
//
// See docs/plans/2026-05-19-codex-policy-3state.md for the full design.
type AttachStatus string

const (
	// AttachStatusOK indicates the attach succeeded; topic + welcome flow.
	AttachStatusOK AttachStatus = "ok"

	// AttachStatusNoTopicsConfigured indicates the broker's mappings has
	// no channels / DM / topics — the user hasn't run `c3-broker setup`
	// yet. Emitted by the broker directly.
	AttachStatusNoTopicsConfigured AttachStatus = "no_topics_configured"

	// AttachStatusPolicyRejected indicates the CLI host's policy layer
	// rejected the call. ONLY ever set in response to
	// AttachReq.PolicyRejected — the broker can't detect the underlying
	// signal (it lives upstream of the adapter in the CLI host). The
	// Codex adapter exposes a `policy_rejected` tool argument the agent
	// passes on a re-invoke after observing the rejection in the Codex
	// UI; the broker then short-circuits and surfaces this status so the
	// adapter formatter can render an actionable next-step (ask tenant
	// admin to approve the Telegram destination, then retry).
	AttachStatusPolicyRejected AttachStatus = "policy_rejected"

	// AttachStatusCwdDefaultCollision indicates a BARE (cwd-default, no
	// explicit name) attach resolved its saved cwd→topic mapping to a
	// topic that is ALREADY HELD by a DIFFERENT live session (SYMPTOM-3,
	// 2026-06-04). Multiple `claude` instances launched from the same
	// parent dir report identical os.Getwd(); a bare attach from a
	// session that meant a different sub-project would otherwise silently
	// race/steal a sibling's topic. Rather than silently claim — or show
	// only the raw force_steal y/n prompt — the broker returns this status
	// with the resolved topic Name, the colliding CWD, and the live
	// Holder so the formatter can render a guided message: "did you mean a
	// different topic? attach by name … or force this topic with --steal".
	// ONLY fires for the cwd-default case; an explicit `/c3:attach <name>`
	// to a held topic still gets the normal force_steal proposal.
	AttachStatusCwdDefaultCollision AttachStatus = "cwd_default_collision"
)

// AttachReq is the adapter → broker attach request. Spec §4.4.1.
//
// Two ways to specify the target:
//
//  1. Structured: any of Name / Target / TopicID (with optional Group/Channel).
//  2. Freeform: Expr — a single user-supplied string the broker parses.
//     Lets every CLI's slash-command wrapper be a one-liner —
//     `attach(expr=$ARGUMENTS)` — instead of duplicating arg-parsing logic.
//     Parsing rules in the broker:
//     ""                  → bare attach (idempotent / session's own recover /
//     picker; never a silent cwd-saved claim)
//     "dm" (any case)     → target=dm (with disambiguation if a topic
//     named "dm" also exists)
//     "web" / "telegram" → channel selector (case-insensitive)
//     "<int>"             → topic_id=<int>
//     "<name>" / "create <name>" / "-y <name>"
//     → name=<name> (create=true if prefix used)
type AttachReq struct {
	Op      Op     `json:"op"` // = OpAttach
	CWD     string `json:"cwd,omitempty"`
	Name    string `json:"name,omitempty"`
	Target  string `json:"target,omitempty"`
	TopicID *int64 `json:"topic_id,omitempty"`
	Group   string `json:"group,omitempty"`
	Channel string `json:"channel,omitempty"`
	Create  bool   `json:"create,omitempty"`
	Expr    string `json:"expr,omitempty"`

	// ChatID is an OPTIONAL cross-check for id-addressed replays. When an
	// adapter remembers a resolved topic identity for reconnect/fresh-broker
	// replay it records the topic's chat here; attachByTopicID then refuses if
	// the group named in the replay resolves to a DIFFERENT chat than this
	// value. This closes a fail-open hole: a remembered Group=="" for a topic
	// that actually lives in a non-default group would otherwise replay against
	// the DEFAULT group's chat, and if that chat happened to hold a live thread
	// with the same id, the broker would silently claim the wrong topic. Zero
	// (omitted) means "no cross-check" — preserves the behavior of callers that
	// don't set it. Only meaningful alongside TopicID.
	ChatID int64 `json:"chat_id,omitempty"`

	// Steal: when true, evict any existing alive holder of the target
	// route before claiming. Used in the force_steal proposal flow —
	// LLM asks the user for confirmation, then re-invokes with steal=true.
	// The "broker is authority" principle (claims survive PID-alive) is
	// preserved: only an explicit user-confirmed steal can displace a live
	// holder.
	Steal bool `json:"steal,omitempty"`

	// Add keeps the stub's existing routes and makes the newly claimed route
	// output. Absent/false preserves the legacy switch behavior. This additive,
	// omitempty field does not require a protocol-version bump.
	Add bool `json:"add,omitempty"`

	// Replay: set true by the adapter when this attach is being re-sent
	// after a broker reconnect (see replayLastAttach in
	// cmd/c3-claude-adapter/main.go). The broker uses this to suppress
	// the on-attach welcome message — a broker bounce or transient
	// disconnect shouldn't surface as "👋 Hi! I'm connected…" since the
	// user didn't initiate anything. User-typed attach calls leave this
	// false (default) and get the friendly welcome.
	Replay bool `json:"replay,omitempty"`

	// Confirm is reserved, not read.
	Confirm *Proposal `json:"confirm,omitempty"`

	// PolicyRejected: hint set true by the calling agent on a re-invoke
	// after observing the CLI host's policy layer reject a prior attach
	// (e.g. Codex's approvals_reviewer="auto_review" surfacing an
	// "unacceptable risk rejection"). The broker treats this as a pure
	// surface-state request: it short-circuits with
	// AttachStatusPolicyRejected so the adapter formatter can render
	// the actionable next-step (ask tenant admin to approve the Telegram
	// destination, then retry). The broker NEVER infers this on its own;
	// only the agent can observe the upstream rejection.
	PolicyRejected bool `json:"policy_rejected,omitempty"`
}

// AttachedMsg is the broker → adapter response.
type AttachedMsg struct {
	DeliveryRoute     *RenderRoute `json:"delivery_route,omitempty"`
	Op                Op           `json:"op"` // = OpAttached
	OK                bool         `json:"ok"`
	Channel           string       `json:"channel,omitempty"`
	ChatID            int64        `json:"chat_id,omitempty"`
	TopicID           *int64       `json:"topic_id,omitempty"`
	Name              string       `json:"name,omitempty"`
	Group             string       `json:"group,omitempty"`
	NeedsConfirmation bool         `json:"needs_confirmation,omitempty"`
	Proposal          *Proposal    `json:"proposal,omitempty"`
	Err               string       `json:"err,omitempty"`

	// Status disambiguates the outcome. See AttachStatus godoc. Omitted
	// for backward compat with pre-2026-05-19 consumers that switch on
	// OK / NeedsConfirmation / Err.
	Status AttachStatus `json:"status,omitempty"`

	// CWD is the colliding launch/working directory whose saved cwd→topic
	// mapping resolved to a held topic. Set only on
	// AttachStatusCwdDefaultCollision so the formatter can name the
	// directory in the guided message. Omitted otherwise (wire-additive).
	CWD string `json:"cwd,omitempty"`

	// Holder identifies the live session currently holding the resolved
	// topic. Set only on AttachStatusCwdDefaultCollision (cli + pid drive
	// the "already held by claude pid N" line). Omitted otherwise
	// (wire-additive; the force_steal holder still travels inside
	// Proposal.Holder).
	Holder *Holder `json:"holder,omitempty"`

	// Capabilities carries the just-attached channel's static capability
	// manifest. Set only on a successful attach (OK=true) where the channel
	// is resolvable; lets a multi-channel future refresh the agent surface
	// at attach-time (the turn-time-refresh seam — spec §L5). Additive +
	// omitempty: nil on failures and for older brokers.
	Capabilities *c3types.Capabilities `json:"capabilities,omitempty"`

	// Link is a board's own link, the one its notice names. Set only on a
	// successful board attach (additive + omitempty).
	Link string `json:"link,omitempty"`

	// QueuedCount is the number of held inbound waiting on the just-claimed
	// route at attach time; QueuedSummary is a compact preview of the oldest few
	// (the adapter renders it and instructs the agent to call fetch_queue).
	// Additive + omitempty: zero/nil for an empty queue and for older brokers.
	QueuedCount   int          `json:"queued_count,omitempty"`
	QueuedSummary []QueuedItem `json:"queued_summary,omitempty"`

	// Notice is additive post-attach guidance for a channel-specific next step.
	Notice string `json:"notice,omitempty"`

	// AlreadyAttached reports that the session already held this route as its
	// output route and nothing changed. Additive + omitempty.
	AlreadyAttached bool `json:"already_attached,omitempty"`

	// Routes and Output describe the complete held set after this attach while
	// the legacy fields above continue to describe the route just claimed.
	// Both are additive + omitempty and therefore require no version bump.
	Routes []RouteRef `json:"routes,omitempty"`
	Output *RouteRef  `json:"output,omitempty"`

	// ChannelCaps has the capabilities of each channel in Routes, by its name.
	// Capabilities above are the output route's alone.
	ChannelCaps map[string]*c3types.Capabilities `json:"channel_caps,omitempty"`
}

// SetOutputRouteReq selects which currently held route receives unqualified
// outbound calls. Target accepts a channel or held Telegram topic name. This is
// a brand-new additive op and does not require a protocol-version bump.
type SetOutputRouteReq struct {
	Op     Op     `json:"op"` // = OpSetOutputRoute
	Target string `json:"target,omitempty"`
}

// SetOutputRouteResp reports the validated output route. Output is omitted on
// failure. This response belongs to a brand-new additive op and does not
// require a protocol-version bump.
type SetOutputRouteResp struct {
	Op     Op        `json:"op"` // = OpSetOutputRouteResult
	OK     bool      `json:"ok,omitempty"`
	Output *RouteRef `json:"output,omitempty"`
	Err    string    `json:"err,omitempty"`
}

// Proposal describes what the broker would do if the agent confirms.
// Action is one of:
//   - "create" — create a new topic with the given Name in Group
//   - "use_existing_other_group" — adopt Existing topic from a different group
//   - "disambiguate_dm" — a topic named "dm" exists; agent asks user
//     whether they meant the topic or the actual Telegram DM (Existing
//     describes the topic; pass target="dm" to confirm DM, or topic_id to
//     confirm topic).
//   - "force_steal" — the requested route is held by Holder; agent asks
//     user for confirmation, then re-invokes attach with steal=true to
//     evict and claim.
//   - "pick_topic" — a BARE attach that resolved to neither an existing claim
//     nor the session's own recorded route. The broker claims NOTHING; it
//     returns Suggestions (ranked ≤3) + HasMore so the agent ASKS the user
//     which topic to attach. The chosen suggestion's exact re-invoke command
//     is rendered by FormatAttached; a claim happens only on that explicit
//     re-invoke. See §4 of the attach-redesign spec.
type Proposal struct {
	Action      string      `json:"action"`
	Channel     string      `json:"channel"`
	Group       string      `json:"group"`
	Name        string      `json:"name"`
	Existing    *TopicEntry `json:"existing,omitempty"`    // populated for use_existing_* / disambiguate_dm
	Alternative *Proposal   `json:"alternative,omitempty"` // recursion: e.g. "or create new in default group"
	Holder      *Holder     `json:"holder,omitempty"`      // populated for force_steal

	// pick_topic payload (bare-attach friendly picker, spec §4). Additive +
	// omitempty so every other proposal action and older brokers are byte-stable.
	Suggestions  []PickSuggestion `json:"suggestions,omitempty"`   // ≤3, ranked (current project, then recently used)
	Project      string           `json:"project,omitempty"`       // basename(cwd) — the label source for the create row
	HasMore      bool             `json:"has_more,omitempty"`      // registry holds more existing topics than shown → offer "See the full list"
	WebAvailable bool             `json:"web_available,omitempty"` // show the explicit attach-web picker row
}

// PickSuggestion is one ranked option in a "pick_topic" proposal (spec §4). The
// broker never claims when it emits these; FormatAttached renders each with its
// EXACT re-invoke command, and the claim happens only when the agent runs that
// command on the human's pick.
//
// Kind is "attach_existing" (an already-registered topic or the DM) or "create"
// (mint a new topic named Name). Group is set ONLY for an existing topic that
// lives in a NON-default group — its presence tells FormatAttached to add a
// group="…" arg to the re-invoke (a topic_id re-invoke otherwise validates
// against the default group's chat). TopicID is set iff Kind=="attach_existing"
// AND the suggestion is a real topic; a nil TopicID on an attach_existing row is
// the DM (rendered as target="dm"). ClaimedBy is set when the topic is held by a
// live session, so the human is warned — the re-invoke still goes through the
// normal force_steal confirmation, never a silent steal.
type PickSuggestion struct {
	Kind      string  `json:"kind"`                 // "attach_existing" | "create"
	Reason    string  `json:"reason,omitempty"`     // "current project" | "recently used" | "current project (new)"
	Name      string  `json:"name"`                 //
	Group     string  `json:"group,omitempty"`      // set only for a non-default-group existing topic
	ChatID    int64   `json:"chat_id,omitempty"`    //
	TopicID   *int64  `json:"topic_id,omitempty"`   // set iff attach_existing AND not the DM
	ClaimedBy *Holder `json:"claimed_by,omitempty"` // live holder, when the topic is held (ranking rule 3)
}

// PairModeStartReq is the adapter → broker request to arm a pairing
// window. Target is "dm" or "group". For "group", ChatID must be set
// (the Telegram group's chat_id, typically a -100… supergroup id).
//
// On success the broker returns a PairModeReplyMsg carrying the freshly
// generated 4-digit code and TTL. The CLI displays the code so the
// human can type it into the bot.
type PairModeStartReq struct {
	Op     Op     `json:"op"`     // = OpPairModeStart
	Target string `json:"target"` // "dm" or "group"
	ChatID int64  `json:"chat_id,omitempty"`
}

// PairModeReplyMsg is the broker's response to PairModeStartReq.
type PairModeReplyMsg struct {
	Op     Op     `json:"op"` // = OpPairModeReply
	OK     bool   `json:"ok"`
	Code   string `json:"code,omitempty"`
	Target string `json:"target,omitempty"` // echoed: "dm" or "group"
	ChatID int64  `json:"chat_id,omitempty"`
	TTLSec int    `json:"ttl_sec,omitempty"`
	// Text is what to print when there is no Code yet: the owner was asked, and
	// the code shows on that card.
	Text string `json:"text,omitempty"`
	Err  string `json:"err,omitempty"`
}

// GuestReq is what `c3-broker guest` and `pair group --guests` ask of the
// broker. "add" only posts a card to the owner, and so does "group" for a group
// that is paired already; for another it gives a code.
type GuestReq struct {
	Op     Op     `json:"op"`                // = OpGuest
	Action string `json:"action"`            // "add", "group", "list" or "remove"
	Name   string `json:"name,omitempty"`    // add: the guest's name; remove: a key or a group's chat id
	ChatID int64  `json:"chat_id,omitempty"` // group
}

// GuestReply carries what to print, or why not.
type GuestReply struct {
	Op   Op     `json:"op"` // = OpGuestReply
	Text string `json:"text,omitempty"`
	Err  string `json:"err,omitempty"`
}

// PingThisSessionReq is sent by the `c3-broker ping` transient client
// (slash command `/c3:ping`) to ask the broker to send a one-shot
// identification message to whichever Telegram route the calling
// session currently holds. The transient client itself doesn't hold a
// route — the broker matches the user's actual session against the live
// adapter stubs.
//
// Matching is PID-primary, CWD-fallback (mirrors ListSessionsReq):
//
// PID: the calling CLI session's best-effort PID, walked up the PPID
// chain from the slash command's shell-out (see bestEffortSessionPID in
// cmd/c3-broker/sessions.go). When set (!=0) the broker matches the stub
// whose PID equals this — the stable identity that survives the CWD
// collapse that happens when `claude` is launched from a parent dir and
// the slash command runs from a project subdir.
//
// CWD: the calling client's working directory (typically inherited
// from the user's shell / slash-command invocation). Used only as a
// fallback when PID==0 (PPID walk failed — non-Linux / missing /proc /
// ancestors exited). The broker scans live stubs for one whose CWD
// matches AND which holds at least one route; that stub's output claim is the
// target of the ping reply.
//
// Thread: the T3 thread that the client runs for, if any. Its live session is
// the target then, before PID, and CWD is no fallback: T3's threads share one
// process and often a folder.
type PingThisSessionReq struct {
	Op     Op     `json:"op"` // = OpPingThisSession
	PID    int    `json:"pid,omitempty"`
	CWD    string `json:"cwd"`
	Thread string `json:"thread,omitempty"`
}

// PingThisSessionReplyMsg is the broker's response to PingThisSessionReq.
// On success: OK=true and the broker has already dispatched a one-shot
// reply to the matched route via the channel's SendReply. On failure
// (no matching attached stub, channel send error, etc.): OK=false and
// Err carries the cause for the CLI to surface.
type PingThisSessionReplyMsg struct {
	Op       Op     `json:"op"` // = OpPingThisSessionReply
	OK       bool   `json:"ok"`
	Channel  string `json:"channel,omitempty"`
	Topic    string `json:"topic,omitempty"`     // human label ("dm", "<name>", "topic-<id>")
	SentText string `json:"sent_text,omitempty"` // text the broker actually sent
	Err      string `json:"err,omitempty"`
}

// ListSessionsReq is sent by the `c3-broker sessions` transient client
// (slash command `/c3:sessions`) to fetch a snapshot of every live
// adapter the broker is currently tracking. The CLI passes its
// best-effort guess at the calling CLI session's PID (walked up the
// PPID chain from the slash command's shell-out) so the broker can
// tag the matching stub with IsThisSession=true; if the walk fails
// (non-Linux / missing /proc / parents already exited) PID==0 and
// no entry will be flagged.
//
// CWD: the calling client's working directory. Plumbed but not
// currently consumed by the broker — included for parity with the
// other transient-client requests and for future
// "match by cwd when PID walk fails" extensions.
//
// Thread: the T3 thread that the client runs for, if any. Its live session is
// tagged then, and no other.
type ListSessionsReq struct {
	Op     Op     `json:"op"` // = OpListSessions
	PID    int    `json:"pid,omitempty"`
	CWD    string `json:"cwd,omitempty"`
	Thread string `json:"thread,omitempty"`
}

// ListSessionsReplyMsg is the broker's response to ListSessionsReq.
// Sessions is ordered descending by ConnID (most-recently-registered
// first). The transient client stub itself (CLI=="c3-broker-cli") is
// filtered out — we never want to list ourselves.
type ListSessionsReplyMsg struct {
	Op       Op             `json:"op"` // = OpListSessionsReply
	Sessions []SessionEntry `json:"sessions"`
}

// SessionEntry is one row of ListSessionsReplyMsg.Sessions. Mirrors
// what the user would see in the rendered table.
type SessionEntry struct {
	ReceiptShapeDrift  string    `json:"receipt_shape_drift,omitempty"`
	Build              string    `json:"build,omitempty"`
	Stale              bool      `json:"stale,omitempty"`
	ConfirmedTransport string    `json:"confirmed_transport,omitempty"`
	ConfirmedAt        time.Time `json:"confirmed_at,omitzero"`
	RenderState        string    `json:"render_state,omitempty"`
	RenderReason       string    `json:"render_reason,omitempty"`
	CLI                string    `json:"cli"`
	PID                int       `json:"pid"`
	CWD                string    `json:"cwd"`
	Thread             string    `json:"thread,omitempty"`
	ConnID             uint64    `json:"conn_id"`
	// AttachedTo is the human-formatted topic label — "<name> (<group>)"
	// for a regular topic, "dm" for a DM route, "topic-<id>" when the
	// route refers to an unknown topic id, or "" when the stub holds no routes.
	AttachedTo string `json:"attached_to,omitempty"`
	// IsThisSession is true when the stub serves the T3 thread that the
	// calling client named, or its PID matches the client's PPID-walk seed —
	// i.e. the user pressed enter on `/c3:sessions` from THIS terminal.
	IsThisSession bool `json:"is_this_session,omitempty"`
}

// ErrorMsg is sent by either side on an unrecoverable error.
type ErrorMsg struct {
	Op  Op     `json:"op"` // = OpError
	Err string `json:"err"`
}

// PeekOp parses the "op" field from a raw JSON envelope without unmarshaling
// the full payload. Used by the dispatcher to route to the right handler.
func PeekOp(raw []byte) (Op, error) {
	var env struct {
		Op Op `json:"op"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return "", fmt.Errorf("ipc: parse envelope: %w", err)
	}
	if env.Op == "" {
		return "", fmt.Errorf("ipc: missing op field")
	}
	return env.Op, nil
}

// HookHelloMsg opens a transient hook connection (OpHookHello). The broker
// never registers such a connection as an adapter or lets it claim a route; it
// serves exactly one op (auto_denied, grant_check or ask_report). It is
// a distinct first frame, not a hello, so a broker that predates it answers
// "expected hello first" and registers nothing.
type HookHelloMsg struct {
	Op              Op     `json:"op"` // = OpHookHello
	CLI             string `json:"cli"`
	PID             int    `json:"pid"`
	ProtocolVersion int    `json:"protocol_version"`
}

// AutoCallContext identifies one tool call for auto-mode approval: the
// CLI-namespaced session, the sub-agent when there is one, the working
// directory and the tool. The broker adds the adapter incarnation and route
// itself; a hook can never name them.
type AutoCallContext struct {
	CLI       string `json:"cli"`
	SessionID string `json:"session_id"`
	AgentID   string `json:"agent_id,omitempty"`
	CWD       string `json:"cwd"`
	ToolName  string `json:"tool_name"`
}

// MCPServer is the server of a tool as Claude Code names it to its hooks. Source says who added it: "dynamic" for the
// host, "project" for the folder's own settings, "agent" for an agent's file.
type MCPServer struct {
	Name   string `json:"name"`
	Source string `json:"source"`
}

// AutoDeniedReq reports an auto-mode classifier denial. ToolInput is the raw
// tool_input from the hook payload; the broker validates it strictly
// (CanonicalToolInput) and keys any grant on its SHA-256. BudgetMS is what is
// left of the hook's end-to-end budget; the broker gives up 5 s before it runs
// out.
//
// ToolUseID, like GrantCheckReq's, identifies the tool call but is not part of
// the grant key: it only lets the broker see that Claude Code denied a retry
// it had just allowed.
type AutoDeniedReq struct {
	Op Op `json:"op"` // = OpAutoDenied
	AutoCallContext
	ToolUseID string          `json:"tool_use_id,omitempty"`
	ToolInput json.RawMessage `json:"tool_input"`
	Reason    string          `json:"reason"`
	BudgetMS  int64           `json:"budget_ms"`
	// T3Thread is set only when the hook runs inside a T3 Code agent process
	// (such as Antigravity ACP). The broker evaluates T3 policy against that
	// live thread's stub and never opens standalone Telegram approval cards.
	T3Thread string `json:"t3_thread,omitempty"`
}

// AutoDecision states carried by AutoDecisionMsg.
const (
	// AutoDecisionApproved: the operator tapped Allow. The hook must answer
	// with AutoAckMsg; nothing is armed until it does.
	AutoDecisionApproved = "approved"
	// AutoDecisionArmed: the grant is armed and the hook may print
	// retry:true. A waiter that joined a deduplicated request can receive
	// armed without seeing approved first.
	AutoDecisionArmed = "armed"
	// AutoDecisionNone: no grant. The hook prints nothing (or, when Outcome is
	// set for a pre-execution CLI such as agy, acts on the terminal outcome).
	AutoDecisionNone = "none"
)

// AutoDecisionOutcome values optionally carried on AutoDecisionMsg when
// State == AutoDecisionNone for pre-execution CLIs (such as agy). Left empty
// for Claude Code so its wire frames stay byte-identical.
const (
	AutoOutcomeDenied       = "denied"
	AutoOutcomeTimedOut     = "timed_out"
	AutoOutcomeCancelled    = "cancelled"
	AutoOutcomeAutoApproved = "auto_approved"
	AutoOutcomeRedirectToC3 = "redirect_to_c3"
)

// AutoDecisionMsg is the broker's answer on an auto_denied connection.
type AutoDecisionMsg struct {
	Op        Op     `json:"op"` // = OpAutoDecision
	RequestID string `json:"request_id,omitempty"`
	State     string `json:"state"`
	Outcome   string `json:"outcome,omitempty"`
}

// AutoAckMsg acknowledges an "approved" decision on the same connection.
type AutoAckMsg struct {
	Op        Op     `json:"op"` // = OpAutoAck
	RequestID string `json:"request_id"`
}

// GrantCheckReq asks whether an armed grant matches this call, consuming it if
// so. InputHash is ToolInputHash of the call's tool_input. AttachmentPath is
// set only on a Read whose file_path is itself a regular file (not a link)
// directly in the hook's configured attachment cache dir: the resolved path,
// which the broker allows when download_attachment returned it to this
// session (it re-checks the path itself). T3Thread is set only where T3 Code
// runs the agent: the thread's id there, which T3's stubs go by. A broker that
// predates a field ignores it and allows nothing for it.
type GrantCheckReq struct {
	Op Op `json:"op"` // = OpGrantCheck
	AutoCallContext
	ToolUseID      string `json:"tool_use_id,omitempty"`
	InputHash      string `json:"input_hash"`
	AttachmentPath string `json:"attachment_path,omitempty"`
	T3Thread       string `json:"t3_thread,omitempty"`
}

// GrantCheckResp answers a GrantCheckReq. Allow is true for a grant this
// request consumed, or, with Attachment, for a Read of an attachment this
// session downloaded, which consumes nothing.
type GrantCheckResp struct {
	Op         Op   `json:"op"` // = OpGrantCheckResult
	Allow      bool `json:"allow"`
	Attachment bool `json:"attachment,omitempty"`
}

// GrantDeliveredMsg follows an allowed GrantCheckResp on the same connection
// once the hook has printed the allow. ToolUseID repeats the check's. Best
// effort: without it, a later denial of the same call is reported as an
// unconfirmed allow (allow-unconfirmed), not as a veto.
type GrantDeliveredMsg struct {
	Op        Op     `json:"op"` // = OpGrantDelivered
	ToolUseID string `json:"tool_use_id"`
}

// MaxAskReport bounds an ask_report frame as it is sent, so that what is made
// of it stays far below MaxFrameSize. Nobody reads more on a phone.
const MaxAskReport = 1 << 20

// AskReportReq tells what Claude Code in T3 Code asks permission for: the call
// as it would run, after other hooks changed it. Claude Code doesn't say its id
// here, so the broker finds that by the grant_check of the same call.
type AskReportReq struct {
	Op Op `json:"op"` // = OpAskReport
	AutoCallContext
	T3Thread  string          `json:"t3_thread"`
	ToolInput json.RawMessage `json:"tool_input"`
	MCPServer *MCPServer      `json:"mcp_server,omitempty"`
}

// AskReportedMsg is a report on its way to the adapter of its thread. Several
// ids are those of calls that are the same in everything. Changed are calls whose input another hook may have changed:
// what any report says of them doesn't count. With no other ids, that is all the message says.
type AskReportedMsg struct {
	Op         Op              `json:"op"` // = OpAskReported
	ToolUseIDs []string        `json:"tool_use_ids"`
	Changed    []string        `json:"changed,omitempty"`
	ToolName   string          `json:"tool_name"`
	CWD        string          `json:"cwd"`
	ToolInput  json.RawMessage `json:"tool_input"`
	MCPServer  *MCPServer      `json:"mcp_server,omitempty"`
}

// SessionAlertMsg notifies the human on the stub's attached non-board route
// about an out-of-band host condition (such as model quota exhaustion) without
// requiring a model turn or tool call. Fire-and-forget.
type SessionAlertMsg struct {
	Op      Op     `json:"op"` // = OpSessionAlert
	Kind    string `json:"kind,omitempty"`
	Message string `json:"message"`
}
