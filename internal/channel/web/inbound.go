package web

import (
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
)

// clientMessageKey names one client message. Scope is "" for the web chat and
// the board name for a board's act.
type clientMessageKey struct {
	scope     string
	sessionID string
	clientID  string
}

type clientMessage struct {
	mu            sync.Mutex
	messageID     int64
	textHash      [32]byte
	kind          string
	status        int
	created       time.Time
	voiceFileID   string
	voiceSize     int64
	voiceDuration float64
}

var errClientIDConflict = errors.New("client_id was already used for different content")

// inboundRoute is everything acceptInbound stamps that differs between the web
// chat and a board: the route, the dedup records and whether they persist, the
// message-id source, the line the session reads, and the sender's own copy.
type inboundRoute struct {
	host    channel.Host
	channel string
	chatID  int64
	records map[clientMessageKey]*clientMessage // guarded by clientMu
	persist func(reason string)
	nextID  func() int64
	line    func(*c3types.Inbound) // sets Text (and ReplyTo) once MessageID is known; nil sends the content as is
	// checkOpen tells whether the route still takes a voice note once its audio
	// is transcoded, just before it is emitted; nil always does.
	checkOpen func() error
	echo      func(inbound *c3types.Inbound, clientID string)
	// source is the intake source a queue-only session fetches with the row;
	// nil emits none.
	source func(*c3types.Inbound) *intake.Source
}

// emit hands the inbound to the broker with its intake source, if any.
func (r inboundRoute) emit(inbound *c3types.Inbound) bool {
	if r.source == nil {
		return r.host.Emit(inbound)
	}
	return r.host.Emit(inbound, r.source(inbound))
}

func (c *Channel) webChatInbound() inboundRoute {
	return inboundRoute{
		host: c.host, channel: Name, chatID: c.operatorID,
		records: c.clientMessages, persist: c.persistSessions, nextID: c.nextInboundMessageID,
		echo: c.echoOwnMessage,
	}
}

// claimClientMessage prunes expired entries from records, looks up or inserts
// key, locks record.mu, and checks kind and hash.
// When record != nil, record.mu is held by the caller and record.status == 0.
// When record == nil, record.mu is not held and (messageID, status, err) is the
// conflict or earlier outcome. When nextID != nil it runs outside clientMu so
// it may take locks ordered before clientMu; when nil (board pencil), the
// caller assigns messageID under record.mu only once the write succeeds.
func (c *Channel) claimClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey, kind string, hash [32]byte, now time.Time, nextID func() int64) (record *clientMessage, pruned bool, messageID int64, status int, err error) {
	c.clientMu.Lock()
	for existingKey, existing := range records {
		if now.Sub(existing.created) >= clientMessageTTL {
			delete(records, existingKey)
			pruned = true
		}
	}
	record = records[key]
	if record == nil && nextID == nil {
		record = &clientMessage{textHash: hash, kind: kind, created: now}
		records[key] = record
	}
	c.clientMu.Unlock()
	if record == nil {
		candidate := &clientMessage{messageID: nextID(), textHash: hash, kind: kind, created: now}
		c.clientMu.Lock()
		record = records[key]
		if record == nil {
			record = candidate
			records[key] = record
		}
		c.clientMu.Unlock()
	}

	record.mu.Lock()
	if record.kind != kind || record.textHash != hash {
		messageID = record.messageID
		record.mu.Unlock()
		return nil, pruned, messageID, http.StatusConflict, errClientIDConflict
	}
	if record.status != 0 {
		messageID, status = record.messageID, record.status
		record.mu.Unlock()
		return nil, pruned, messageID, status, nil
	}
	return record, pruned, 0, 0, nil
}

// acceptInbound serializes one client id across retries and stamps every trust-
// boundary field from the authenticated sender and the route.
func (c *Channel) acceptInbound(route inboundRoute, key clientMessageKey, sender c3types.Sender, content string) (int64, int, error) {
	now := c.now()
	record, pruned, messageID, status, err := c.claimClientMessage(route.records, key, "", textHash(content), now, route.nextID)
	if record == nil {
		if pruned {
			route.persist("stale client-message pruning")
		}
		return messageID, status, err
	}
	inbound := &c3types.Inbound{
		Channel: route.channel, ChatID: route.chatID, TopicID: nil,
		MessageID: record.messageID,
		Sender:    sender,
		Text:      content,
		Timestamp: now,
		ConvKind:  c3types.ConvKindDM,
		Kind:      c3types.InboundMessage,
		V:         c3types.InboundRecordVersion,
	}
	if route.line != nil {
		route.line(inbound)
	}
	switch route.host.GateInbound(inbound) {
	case channel.GateInboundAllow:
		if !route.emit(inbound) {
			record.mu.Unlock()
			if pruned {
				route.persist("stale client-message pruning")
			}
			return record.messageID, http.StatusServiceUnavailable, nil
		}
		record.status = http.StatusAccepted
		record.mu.Unlock()
		if pruned || !strings.HasPrefix(key.sessionID, frontViewerPrefix) {
			route.persist("client-message insert")
		}
		route.echo(inbound, key.clientID)
		return record.messageID, http.StatusAccepted, nil
	default:
		// Gate drops are final. Retrying cannot turn a denied identity into an
		// allowed one and would create a busy loop.
		record.status = http.StatusForbidden
		messageID, status := record.messageID, record.status
		record.mu.Unlock()
		if pruned || !strings.HasPrefix(key.sessionID, frontViewerPrefix) {
			route.persist("client-message insert")
		}
		return messageID, status, nil
	}
}

// hasClientMessage reports whether key already names a message inside the
// dedup window, so acceptInbound will treat it as a retry, not a new message.
func (c *Channel) hasClientMessage(records map[clientMessageKey]*clientMessage, key clientMessageKey) bool {
	c.clientMu.Lock()
	defer c.clientMu.Unlock()
	record := records[key]
	return record != nil && c.now().Sub(record.created) < clientMessageTTL
}

// echoOwnMessage is the web chat's copy of what the operator sent.
func (c *Channel) echoOwnMessage(inbound *c3types.Inbound, clientID string) {
	c.publish(streamEvent{
		kind: "own",
		payload: streamPayload{
			MessageID: inbound.MessageID,
			ClientID:  clientID,
			Text:      c3types.WithTestInjectionMarker(inbound, inbound.Text),
			Timestamp: streamTimestamp(inbound.Timestamp),
		},
	})
}

func (c *Channel) nextInboundMessageID() int64 {
	return c.nextID(&c.nextInboundFloor, &c.savedInboundID)
}

func validSendText(text string) bool {
	return strings.TrimSpace(text) != ""
}
