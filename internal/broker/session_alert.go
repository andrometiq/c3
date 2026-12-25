package broker

import (
	"encoding/json"
	"log"
	"strings"
	"time"
	"unicode"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

const (
	sessionAlertMaxRunes    = 400
	sessionAlertMinInterval = 10 * time.Second
)

// handleSessionAlert relays an out-of-band host session alert (for example
// model quota exhaustion detected by an adapter while no model turn can run)
// directly to the stub's confirmed non-board chat route. Fire-and-forget and
// asynchronous so slow outbound channel I/O never blocks HandleConn.
func (b *Broker) handleSessionAlert(stub *Stub, raw []byte) {
	if b == nil || stub == nil || b.prompts.draining.Load() || b.ctx.Err() != nil {
		return
	}
	var req ipc.SessionAlertMsg
	if err := json.Unmarshal(raw, &req); err != nil {
		return
	}
	msg := sanitizeSessionAlertMessage(req.Message)
	if msg == "" {
		return
	}
	kind := sanitizeSessionAlertKind(req.Kind)
	key, ok := b.sessionAlertRoute(stub)
	if !ok {
		return
	}
	if _, err := b.Channel(key.Channel); err != nil {
		log.Printf("session-alert: channel %s lookup failed: %v", key.Channel, err)
		return
	}
	if !b.allowSessionAlert(stub, kind, time.Now()) {
		return
	}
	var topicID *int64
	if key.HasTopic {
		t := key.TopicID
		topicID = &t
	}
	go func() {
		defer recoverGoroutine("session-alert")
		if b.ctx.Err() != nil {
			return
		}
		if _, sendErr := b.sendNotice(c3types.ReplyArgs{
			Channel:            key.Channel,
			ChatID:             key.ChatID,
			TopicID:            topicID,
			Text:               msg,
			Markup:             c3types.MarkupNone,
			DisableLinkPreview: true,
			Notice:             c3types.NoticeWarning,
		}); sendErr != nil {
			log.Printf("session-alert: send failed route=%s cli=%s pid=%d kind=%s: %v",
				routeKeyStr(key), stub.CLI, stub.PID, kind, sendErr)
			return
		}
		log.Printf("session-alert: sent route=%s cli=%s pid=%d kind=%s",
			routeKeyStr(key), stub.CLI, stub.PID, kind)
	}()
}

// sessionAlertRoute selects the target chat route for a session alert: the
// stub's confirmed non-board output route first, else its first confirmed
// non-board route that it still holds in the routing table.
func (b *Broker) sessionAlertRoute(stub *Stub) (RouteKey, bool) {
	if b == nil || stub == nil || b.Routes == nil {
		return RouteKey{}, false
	}
	usable := func(key RouteKey) bool {
		if key.Channel == "" || key.Channel == channel.BoardChannelName {
			return false
		}
		if !stub.RouteConfirmed(key) {
			return false
		}
		holder, claimed := b.Routes.Holder(key)
		return claimed && holder == stub
	}
	routes, output := stub.RouteSnapshot()
	if output != nil && usable(*output) {
		return *output, true
	}
	for _, r := range routes {
		if usable(r) {
			return r, true
		}
	}
	return RouteKey{}, false
}

func (b *Broker) allowSessionAlert(stub *Stub, kind string, now time.Time) bool {
	key := stub.identity().String() + ":" + kind
	b.sessionAlertMu.Lock()
	defer b.sessionAlertMu.Unlock()
	if b.sessionAlertLast == nil {
		b.sessionAlertLast = map[string]time.Time{}
	}
	if prev, ok := b.sessionAlertLast[key]; ok && now.Sub(prev) < sessionAlertMinInterval {
		return false
	}
	if len(b.sessionAlertLast) >= 64 {
		cutoff := now.Add(-5 * sessionAlertMinInterval)
		for k, ts := range b.sessionAlertLast {
			if ts.Before(cutoff) {
				delete(b.sessionAlertLast, k)
			}
		}
	}
	b.sessionAlertLast[key] = now
	return true
}

func sanitizeSessionAlertKind(s string) string {
	var sb strings.Builder
	for _, r := range strings.TrimSpace(strings.ToLower(s)) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			sb.WriteRune(r)
			if sb.Len() >= 32 {
				break
			}
		}
	}
	if sb.Len() == 0 {
		return "generic"
	}
	return sb.String()
}

func sanitizeSessionAlertMessage(s string) string {
	var sb strings.Builder
	prevSpace := false
	count := 0
	for _, r := range strings.TrimSpace(s) {
		if unicode.IsControl(r) && r != '\n' && r != '\t' {
			continue
		}
		if unicode.IsSpace(r) {
			if prevSpace {
				continue
			}
			prevSpace = true
			r = ' '
		} else {
			prevSpace = false
		}
		if count >= sessionAlertMaxRunes {
			sb.WriteRune('…')
			break
		}
		sb.WriteRune(r)
		count++
	}
	return strings.TrimSpace(sb.String())
}
