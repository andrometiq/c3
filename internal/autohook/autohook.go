// Package autohook is the client side of auto-mode approval: the Claude Code
// PreToolUse and PermissionDenied hooks (`c3-broker pretooluse-hook` and
// `c3-broker permission-denied-hook`), and of what T3's cards show: the
// PermissionRequest hook (`c3-broker permission-request-hook`). Each runs as a short-lived process,
// reads the hook payload on stdin, makes one op on a transient broker
// connection and prints a decision only when the broker grants one. The
// broker also allows a Read of an attachment download_attachment returned to
// the same session. In T3 Code, the hook itself allows C3's own tools.
//
// Every failure is silent: no output and exit 0, which leaves Claude Code's
// normal permission flow (or the denial) in place. The hooks never print
// updatedInput, so what they allow is exactly the call the operator saw.
package autohook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/peercred"
	"github.com/Andrometiq/c3/internal/proctree"
)

// CLI is the CLI namespace the hooks report. The broker ops are CLI-agnostic;
// these hooks are Claude Code's.
const CLI = "claude"

// t3ToolServer is C3's name in T3's settings, as in t3.ToolServer. That package is too big for a hook.
const t3ToolServer = "c3_t3"

// PreToolUseBudget bounds the PreToolUse hook's whole broker exchange
// (dial, handshake, write, read). It runs on every tool call. Var so cross-
// package tests on a busy machine can raise it without timing out.
var PreToolUseBudget = 300 * time.Millisecond

const (
	// PermissionDeniedBudget bounds the denial hook from launch, handshake
	// included (§5.4). hooks.json gives the hook 330 s.
	PermissionDeniedBudget = 320 * time.Second
	// PermissionRequestBudget bounds the report of a question. Claude Code
	// asks without waiting for it.
	PermissionRequestBudget = 2 * time.Second
)

// The only outputs the hooks can print. They are constants so no input can
// reach them, and none carries updatedInput.
const (
	allowOutput = `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow",` +
		`"permissionDecisionReason":"C3: approved once on Telegram"}}` + "\n"
	attachmentReadOutput = `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow",` +
		`"permissionDecisionReason":"C3: attachment this session downloaded"}}` + "\n"
	ownToolOutput = `{"hookSpecificOutput":{"hookEventName":"PreToolUse","permissionDecision":"allow",` +
		`"permissionDecisionReason":"C3's own tool in this T3 thread"}}` + "\n"
	retryOutput = `{"hookSpecificOutput":{"hookEventName":"PermissionDenied","retry":true}}` + "\n"
)

// hookInput is the part of the hook payload the approval ops need. agent_id
// is present only inside a sub-agent.
type hookInput struct {
	SessionID string          `json:"session_id"`
	AgentID   string          `json:"agent_id"`
	CWD       string          `json:"cwd"`
	ToolName  string          `json:"tool_name"`
	ToolUseID string          `json:"tool_use_id"`
	ToolInput json.RawMessage `json:"tool_input"`
	Reason    string          `json:"reason"`

	PermissionMode string          `json:"permission_mode"`
	MCPServer      json.RawMessage `json:"mcp_server"` // raw: an unknown form must not cost the grant check
}

func (in hookInput) callContext() ipc.AutoCallContext {
	return ipc.AutoCallContext{CLI: CLI, SessionID: in.SessionID, AgentID: in.AgentID, CWD: in.CWD, ToolName: in.ToolName}
}

// hookEnv is what a hook run depends on besides its streams; tests replace it.
type hookEnv struct {
	budget         time.Duration
	now            func() time.Time
	verifyPeer     func(net.Conn) error
	attachmentDirs []string      // the attachment caches a Read's file is checked against
	ownerPresence  func() string // parent agy's active presence conversation id (Linux)
	t3Thread       string        // the thread of T3 Code that this agent works for; "" outside T3
	forceT3        bool          // true when invoked explicitly with --t3 by T3's c3-t3 plugin
}

// AgyOwnerPresenceTestHook overrides parent Antigravity presence-lock lookup in
// cross-package tests so running `go test` from inside a live Antigravity CLI
// session does not leak the developer's own conversation ID into test fixtures.
// Always nil in production.
var AgyOwnerPresenceTestHook func() string

func defaultEnv(budget time.Duration) hookEnv {
	ownerPresence := proctree.AgyCallerPresenceConversationID
	if AgyOwnerPresenceTestHook != nil {
		ownerPresence = AgyOwnerPresenceTestHook
	}
	return hookEnv{
		budget:        budget,
		now:           time.Now,
		verifyPeer:    peercred.VerifySameUser,
		ownerPresence: ownerPresence,
		t3Thread:      t3Thread(),
	}
}

// t3Thread is the thread's id as T3 gives it to its agents. A terminal in T3 has the variable too, so that alone
// doesn't count.
func t3Thread() string {
	if os.Getenv("CLAUDE_CODE_ENTRYPOINT") != "t3-code" {
		return ""
	}
	return os.Getenv("T3CODE_THREAD_ID")
}

// RunPreToolUse prints the allow decision only for one of C3's own tools in T3
// (isOwnTool), or when, within PreToolUseBudget, the broker consumed an armed
// grant for this exact call or allowed a Read of a file in one of
// attachmentDirs that this session downloaded. Any other outcome, a panic
// included, prints nothing.
func RunPreToolUse(stdin io.Reader, stdout io.Writer, socketPath string, attachmentDirs ...string) {
	defer func() { _ = recover() }()
	env := defaultEnv(PreToolUseBudget)
	env.attachmentDirs = attachmentDirs
	runPreToolUse(stdin, stdout, socketPath, env)
}

func runPreToolUse(stdin io.Reader, stdout io.Writer, socketPath string, env hookEnv) {
	deadline := env.now().Add(env.budget)
	in, ok := readHookInput(stdin, deadline)
	if !ok {
		return
	}
	// The broker keys grants on this hash; an input it would reject can't match.
	inputHash, err := ipc.ToolInputHash(in.ToolInput)
	if err != nil {
		return
	}
	if isOwnTool(in, env) {
		_, _ = io.WriteString(stdout, ownToolOutput)
		return
	}
	conn, err := dialHook(socketPath, deadline, env)
	if err != nil {
		return
	}
	defer conn.close()
	attachmentPath := attachmentReadPath(in, env.attachmentDirs)
	request := ipc.GrantCheckReq{Op: ipc.OpGrantCheck, AutoCallContext: in.callContext(), ToolUseID: in.ToolUseID,
		InputHash: inputHash, AttachmentPath: attachmentPath, T3Thread: env.t3Thread}
	if conn.WriteJSONContext(conn.ctx, request) != nil {
		return
	}
	frame, err := conn.ReadFrame()
	if err != nil {
		return
	}
	var response ipc.GrantCheckResp
	if ipc.DecodeStrict(frame, &response) != nil || response.Op != ipc.OpGrantCheckResult || !response.Allow {
		return
	}
	if !env.now().Before(deadline) {
		return
	}
	if response.Attachment { // consumes nothing, so nothing to confirm
		if attachmentPath != "" {
			_, _ = io.WriteString(stdout, attachmentReadOutput)
		}
		return
	}
	if _, err := io.WriteString(stdout, allowOutput); err != nil || in.ToolUseID == "" {
		return
	}
	// Tell the broker the allow reached Claude Code, so a denial of this same
	// call reads as a veto. Best effort: it changes nothing printed.
	conn.writeBestEffort(ipc.GrantDeliveredMsg{Op: ipc.OpGrantDelivered, ToolUseID: in.ToolUseID})
}

// isOwnTool says whether a call is of a tool that C3 itself gives a thread in T3, and needs no question. Such a tool
// reaches the thread's own chat only, and the broker and T3's adapter keep the limits of guests. Attach and detach
// change which chat that is, and with asked_to_send the agent says that the user wants something in a chat which they
// don't write from: there the question is the only check of the user's word.
//
// The source tells C3's server from one of the same name that a project or an agent's file defines: only a host's says
// "dynamic". The modes are the two in which Claude would ask. In Auto a yes from here would skip Claude's own check too,
// in dontAsk it would let through what is refused, and in Plan Claude asks all the same. A file asks no more than a text
// does (D058); the broker still refuses C3's own keys.
func isOwnTool(in hookInput, env hookEnv) bool {
	var server ipc.MCPServer
	tool, isOfC3 := strings.CutPrefix(in.ToolName, "mcp__"+t3ToolServer+"__")
	if !isOfC3 || tool == "" || tool == "attach" || tool == "detach" {
		return false
	}
	if env.t3Thread == "" || json.Unmarshal(in.MCPServer, &server) != nil || server != (ipc.MCPServer{Name: t3ToolServer, Source: "dynamic"}) {
		return false
	}
	if in.PermissionMode != "default" && in.PermissionMode != "acceptEdits" {
		return false
	}
	var input map[string]json.RawMessage
	if json.Unmarshal(in.ToolInput, &input) != nil || input == nil {
		return false
	}
	for key := range input {
		if strings.EqualFold(key, "asked_to_send") {
			return false
		}
	}
	return true
}

// attachmentReadPath is the resolved file of a Read whose file_path is itself
// a regular file (not a link) directly inside one of attachmentDirs as
// configured, the form download_attachment returns; else "". file_path is
// read by its exact key, as the host reads it. This only decides what to ask:
// the broker checks the path again and allows it only for the session that
// downloaded it.
func attachmentReadPath(in hookInput, attachmentDirs []string) string {
	var input map[string]json.RawMessage
	var filePath string
	if in.ToolName != "Read" || json.Unmarshal(in.ToolInput, &input) != nil || json.Unmarshal(input["file_path"], &filePath) != nil {
		return ""
	}
	if filePath == "" || strings.TrimSpace(filePath) != filePath {
		return ""
	}
	for _, attachmentDir := range attachmentDirs {
		if filepath.Dir(filepath.Clean(filePath)) != filepath.Clean(attachmentDir) {
			continue
		}
		if info, err := os.Lstat(filePath); err != nil || !info.Mode().IsRegular() {
			return ""
		}
		path, _ := channel.ResolveAttachment(attachmentDir, filePath)
		return path
	}
	return ""
}

// RunPermissionDenied reports the denial and holds the connection through the
// broker's handoff: "approved" (answered with an ack) then "armed", or a
// terminal "none". It prints retry:true only after "armed"; any other
// outcome, a panic included, prints nothing.
func RunPermissionDenied(stdin io.Reader, stdout io.Writer, socketPath string) {
	defer func() { _ = recover() }()
	runPermissionDenied(stdin, stdout, socketPath, defaultEnv(PermissionDeniedBudget))
}

func runPermissionDenied(stdin io.Reader, stdout io.Writer, socketPath string, env hookEnv) {
	deadline := env.now().Add(env.budget)
	in, ok := readHookInput(stdin, deadline)
	if !ok || !json.Valid(in.ToolInput) {
		return
	}
	conn, err := dialHook(socketPath, deadline, env)
	if err != nil {
		return
	}
	defer conn.close()
	request := ipc.AutoDeniedReq{
		Op:              ipc.OpAutoDenied,
		AutoCallContext: in.callContext(),
		ToolUseID:       in.ToolUseID,
		ToolInput:       in.ToolInput,
		Reason:          in.Reason,
		BudgetMS:        deadline.Sub(env.now()).Milliseconds(),
	}
	if conn.WriteJSONContext(conn.ctx, request) != nil {
		return
	}
	approvedID := ""
	for {
		frame, err := conn.ReadFrame()
		if err != nil {
			return
		}
		var decision ipc.AutoDecisionMsg
		if ipc.DecodeStrict(frame, &decision) != nil || decision.Op != ipc.OpAutoDecision {
			return
		}
		switch decision.State {
		case ipc.AutoDecisionApproved:
			if approvedID != "" || decision.RequestID == "" {
				return
			}
			approvedID = decision.RequestID
			// A failed ack is not the end: the broker may have armed the grant
			// through another waiter and still send "armed".
			conn.writeBestEffort(ipc.AutoAckMsg{Op: ipc.OpAutoAck, RequestID: approvedID})
		case ipc.AutoDecisionArmed:
			// A waiter that joined a deduplicated request can be told "armed"
			// without "approved" first.
			if approvedID != "" && decision.RequestID != approvedID {
				return
			}
			_, _ = io.WriteString(stdout, retryOutput)
			return
		default:
			return
		}
	}
}

// RunPermissionRequest reports to the broker what Claude Code in T3 asks
// permission for, so that the chat's card can show all of it. It prints nothing
// in any case: only T3 answers the question.
func RunPermissionRequest(stdin io.Reader, _ io.Writer, socketPath string) {
	defer func() { _ = recover() }()
	runPermissionRequest(stdin, socketPath, defaultEnv(PermissionRequestBudget))
}

func runPermissionRequest(stdin io.Reader, socketPath string, env hookEnv) {
	if env.t3Thread == "" {
		return
	}
	deadline := env.now().Add(env.budget)
	in, ok := readHookInput(stdin, deadline)
	if !ok || in.ToolName == "AskUserQuestion" || in.ToolName == "ExitPlanMode" { // T3 has all of these itself
		return
	}
	report := ipc.AskReportReq{Op: ipc.OpAskReport, AutoCallContext: in.callContext(), T3Thread: env.t3Thread, ToolInput: in.ToolInput}
	if json.Unmarshal(in.MCPServer, &report.MCPServer) != nil {
		report.MCPServer = nil
	}
	// As it is sent, because "<" takes six characters there.
	if frame, err := json.Marshal(report); err != nil || len(frame) > ipc.MaxAskReport {
		return
	}
	conn, err := dialHook(socketPath, deadline, env)
	if err != nil {
		return
	}
	defer conn.close()
	_ = conn.WriteJSONContext(conn.ctx, report)
}

// readHookInput strictly decodes the hook payload, capped at the IPC frame
// size since it is forwarded to the broker. The read obeys the hook's
// deadline: a stdin that never reaches EOF gets no answer, not a stalled hook.
// The reading goroutine is abandoned on expiry; the process exits right after.
func readHookInput(stdin io.Reader, deadline time.Time) (hookInput, bool) {
	type readResult struct {
		raw []byte
		err error
	}
	results := make(chan readResult, 1)
	go func() {
		raw, err := io.ReadAll(io.LimitReader(stdin, ipc.MaxFrameSize+1))
		results <- readResult{raw, err}
	}()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var result readResult
	select {
	case result = <-results:
	case <-timer.C:
		return hookInput{}, false
	}
	raw, err := result.raw, result.err
	if err != nil || len(raw) > ipc.MaxFrameSize {
		return hookInput{}, false
	}
	var in hookInput
	if ipc.DecodeStrict(raw, &in) != nil || in.SessionID == "" || in.CWD == "" || in.ToolName == "" {
		return hookInput{}, false
	}
	return in, true
}

// hookConn is a transient hook connection whose reads and writes all end at
// one deadline.
type hookConn struct {
	*ipc.Conn
	raw      net.Conn
	deadline time.Time
	ctx      context.Context // carries the deadline for ipc writes
	cancel   context.CancelFunc
}

// dialHook dials the broker, checks that the peer runs as this user, and
// completes the hook_hello handshake, all before deadline. Unlike dialBroker
// in cmd/c3-broker, the handshake read is bounded. An unverified peer gets
// nothing: the payload carries the tool input and the session identity.
func dialHook(socketPath string, deadline time.Time, env hookEnv) (*hookConn, error) {
	return dialHookCLI(socketPath, CLI, deadline, env)
}

func dialHookCLI(socketPath, cli string, deadline time.Time, env hookEnv) (*hookConn, error) {
	dialer := net.Dialer{Deadline: deadline}
	raw, err := dialer.Dial("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := env.verifyPeer(raw); err != nil {
		_ = raw.Close()
		return nil, err
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	conn := &hookConn{Conn: ipc.NewConn(raw), raw: raw, deadline: deadline, ctx: ctx, cancel: cancel}
	hello := ipc.HookHelloMsg{Op: ipc.OpHookHello, CLI: cli, PID: os.Getpid(), ProtocolVersion: ipc.ProtocolVersion}
	if err := raw.SetReadDeadline(deadline); err != nil {
		conn.close()
		return nil, err
	}
	if err := conn.WriteJSONContext(ctx, hello); err != nil {
		conn.close()
		return nil, err
	}
	frame, err := conn.ReadFrame()
	if err != nil {
		conn.close()
		return nil, err
	}
	if op, err := ipc.PeekOp(frame); err != nil || op != ipc.OpHelloAck {
		conn.close()
		return nil, errors.New("autohook: no hello ack")
	}
	return conn, nil
}

// writeBestEffort writes one frame straight to the socket and ignores the
// outcome. An ipc write that fails closes the connection, and a following
// frame may still need reading.
func (c *hookConn) writeBestEffort(message any) {
	frame, err := json.Marshal(message)
	if err != nil {
		return
	}
	_ = c.raw.SetWriteDeadline(c.deadline)
	_, _ = c.raw.Write(append(frame, '\n'))
}

func (c *hookConn) close() {
	c.cancel()
	_ = c.Close()
}
