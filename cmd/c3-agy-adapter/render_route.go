package main

import (
	"context"
	"log"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	agyRenderReasonAwaitingHook = "awaiting Antigravity session hook"
	agyRenderReasonPushFailed   = "live push failed; awaiting Antigravity session hook refresh"
)

// agyRenderRoute describes whether this adapter currently has a live
// Antigravity agentapi endpoint ready to accept inbound pushes.
// Reasons never include secrets or session details.
func (a *adapter) agyRenderRoute() ipc.RenderRoute {
	a.liveMu.Lock()
	target := a.liveTarget
	failed := a.liveFailed
	failReason := a.liveFailReason
	a.liveMu.Unlock()

	if target == nil || target.ConversationID == "" || target.LSAddress == "" || target.CSRFToken == "" {
		return ipc.RenderRoute{State: ipc.RenderQueueOnly, Reason: agyRenderReasonAwaitingHook}
	}
	if failed {
		reason := failReason
		if reason == "" {
			reason = agyRenderReasonPushFailed
		}
		return ipc.RenderRoute{State: ipc.RenderQueueOnly, Reason: reason}
	}
	return ipc.RenderRoute{State: ipc.RenderCapable}
}

// publishAgyRenderRoute publishes render-route transitions to the broker.
// Serialized with hello() under renderPublishMu so an async update can never
// overtake the startup snapshot.
func (a *adapter) publishAgyRenderRoute() {
	a.renderPublishMu.Lock()
	defer a.renderPublishMu.Unlock()
	conn := a.currentConn()
	if conn == nil {
		return // hello will carry the state on reconnect
	}
	route := a.agyRenderRoute()
	if route == a.publishedRoute {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := conn.WriteJSONContext(ctx, ipc.RenderStateMsg{Op: ipc.OpRenderState, RenderRoute: route}); err != nil {
		log.Printf("agy route update failed: %v", err)
		// Force a new hello instead of leaving the broker with stale capability.
		_ = conn.Close()
		return
	}
	a.publishedRoute = route
}
