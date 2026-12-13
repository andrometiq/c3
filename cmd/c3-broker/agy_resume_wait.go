package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Tunable timeouts for waiting on Antigravity's post-login experiment refresh
// and MCP server initialization before injecting the startup prompt. Vars (not
// consts) so unit tests can keep runs sub-second.
var (
	agyResumeMCPWaitTimeout    = 25 * time.Second
	agyResumeMCPPollInterval   = 150 * time.Millisecond
	agyResumeMCPSettleDelay    = 1200 * time.Millisecond
	agyResumeLegacySettleDelay = 1500 * time.Millisecond
	agyResumeEnterDelay        = 150 * time.Millisecond
	agyResumeUserInputGrace    = 1500 * time.Millisecond
)

const agyPushStatusMaxRespBytes = 64 * 1024

type agyPushStatusResp struct {
	OK             bool   `json:"ok"`
	ConversationID string `json:"conversation_id,omitempty"`
	MCPReady       bool   `json:"mcp_ready,omitempty"`
	PushArmed      bool   `json:"push_armed,omitempty"`
	PreInvSeen     bool   `json:"pre_inv_seen,omitempty"`
	Error          string `json:"error,omitempty"`
	LegacyReady    bool   `json:"-"`
}

// agyPushControlSocketPath returns the expected Unix socket path for a launched
// Antigravity CLI process without creating any directories.
func agyPushControlSocketPath(agyPID int) string {
	if override := strings.TrimSpace(os.Getenv("C3_AGY_PUSH_SOCK")); override != "" {
		return override
	}
	base := agyRuntimeDirReadOnly()
	if base == "" {
		return ""
	}
	return filepath.Join(base, "c3", fmt.Sprintf("agy-push-%d.sock", agyPID))
}

// probeAgyMCPStatus queries c3-agy-adapter's push control socket for MCP
// initialization and live-push readiness. Because Antigravity spawns plugin
// MCP servers only after post-login experiment refresh completes, a ready
// answer guarantees Turn 1 will not race MCP/plugin startup.
func probeAgyMCPStatus(ctx context.Context, sockPath string, expectedAgyPID int) (agyPushStatusResp, bool) {
	if sockPath == "" || ctx.Err() != nil {
		return agyPushStatusResp{}, false
	}
	if err := checkAgyPushSocketPath(sockPath); err != nil {
		return agyPushStatusResp{}, false
	}
	probeDeadline := time.Now().Add(500 * time.Millisecond)
	if dl, ok := ctx.Deadline(); ok && dl.Before(probeDeadline) {
		probeDeadline = dl
	}
	if !time.Now().Before(probeDeadline) {
		return agyPushStatusResp{}, false
	}
	d := net.Dialer{Deadline: probeDeadline}
	conn, err := d.DialContext(ctx, "unix", sockPath)
	if err != nil {
		return agyPushStatusResp{}, false
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	defer func() {
		close(done)
		_ = conn.Close()
	}()

	sameUser, listenerBelongsToAgy := verifyAgyPushServerPeer(conn, expectedAgyPID)
	if !sameUser {
		return agyPushStatusResp{}, false
	}
	_ = conn.SetDeadline(probeDeadline)
	// A legacy adapter that rejects non-descendant peers before reading writes
	// its JSON reply and closes at once, so Write can fail with EPIPE even
	// while the reply is queued to read (mirroring c3-agy-adapter/push.go).
	_, _ = conn.Write([]byte(`{"op":"status"}` + "\n"))
	line, err := bufio.NewReader(io.LimitReader(conn, agyPushStatusMaxRespBytes)).ReadBytes('\n')
	if err != nil && len(line) == 0 {
		return agyPushStatusResp{}, false
	}
	var resp agyPushStatusResp
	if err := json.Unmarshal(bytes.TrimSpace(line), &resp); err != nil {
		return agyPushStatusResp{}, false
	}
	if !resp.OK && (strings.Contains(resp.Error, "unsupported op") || (listenerBelongsToAgy && strings.Contains(resp.Error, "unauthorized peer"))) {
		resp.LegacyReady = true
	}
	return resp, true
}

// waitForAgyMCPReady blocks until the launched Antigravity session's C3 MCP
// adapter finishes MCP initialization (plus a short settle delay for sibling
// local MCP servers and secondary experiment refreshes), or until the process
// exits, ctx is canceled, or agyResumeMCPWaitTimeout elapses.
func waitForAgyMCPReady(ctx context.Context, agyPID int) (ready bool, alreadyArmed bool) {
	if agyPID <= 0 {
		return false, false
	}
	waitCtx, cancel := context.WithTimeout(ctx, agyResumeMCPWaitTimeout)
	defer cancel()

	sleepCtx := func(d time.Duration) bool {
		if d <= 0 {
			return waitCtx.Err() == nil
		}
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-waitCtx.Done():
			return false
		case <-t.C:
			return true
		}
	}

	tick := time.NewTicker(agyResumeMCPPollInterval)
	defer tick.Stop()

	for {
		if !processAlive(agyPID) {
			return false, false
		}
		sockPath := agyPushControlSocketPath(agyPID)
		if st, ok := probeAgyMCPStatus(waitCtx, sockPath, agyPID); ok {
			if st.OK && st.PushArmed {
				return true, true
			}
			if st.OK && st.MCPReady {
				if !sleepCtx(agyResumeMCPSettleDelay) || !processAlive(agyPID) {
					return false, false
				}
				// Re-check once after settle in case live push armed in the meantime.
				if st2, ok2 := probeAgyMCPStatus(waitCtx, sockPath, agyPID); ok2 && st2.OK && st2.PushArmed {
					return true, true
				}
				return true, false
			}
			if st.LegacyReady {
				if !sleepCtx(agyResumeLegacySettleDelay) || !processAlive(agyPID) {
					return false, false
				}
				return true, false
			}
		}
		select {
		case <-waitCtx.Done():
			return false, false
		case <-tick.C:
		}
	}
}
