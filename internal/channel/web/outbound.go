package web

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
)

type streamPayload struct {
	MessageID       int64       `json:"message_id,omitempty"`
	ReplyTo         int64       `json:"reply_to,omitempty"`
	ClientID        string      `json:"client_id,omitempty"`
	Text            string      `json:"text,omitempty"`
	Timestamp       *time.Time  `json:"timestamp,omitempty"`
	Active          bool        `json:"active,omitempty"`
	Voice           *bool       `json:"voice,omitempty"`
	DurationSeconds float64     `json:"duration_seconds,omitempty"`
	URL             string      `json:"url,omitempty"`
	Bytes           int         `json:"bytes,omitempty"`
	Provider        string      `json:"provider,omitempty"`
	Replay          bool        `json:"replay,omitempty"`
	Attached        *bool       `json:"attached,omitempty"`
	CLI             string      `json:"cli,omitempty"`
	CWD             string      `json:"cwd,omitempty"`
	PID             int         `json:"pid,omitempty"`
	SessionID       string      `json:"session_id,omitempty"`
	Since           string      `json:"since,omitempty"`
	Attachment      *attachment `json:"attachment,omitempty"`
	// A voice note's place in a longer recording, why a part of it never
	// reached C3 (voiceUnsent*), and C3's status for it (c3types.VoiceStatus*).
	Segment     int    `json:"segment,omitempty"`
	HasMore     bool   `json:"has_more,omitempty"`
	Unsent      string `json:"unsent,omitempty"`
	VoiceStatus string `json:"voice_status,omitempty"`
	// Notice is a status event's kind; a page of an older version goes by the
	// first characters of the text.
	Notice c3types.NoticeKind `json:"notice,omitempty"`
	// IsFrontViewer tells the page it was signed in by the authenticated
	// front, which signs the operator out too: C3's logout isn't there.
	IsFrontViewer bool `json:"front_viewer,omitempty"`
}

type attachment struct {
	Kind  string `json:"kind"`
	URL   string `json:"url"`
	Name  string `json:"name"`
	Bytes int    `json:"bytes"`
}

type streamEvent struct {
	sequence int64
	kind     string
	payload  streamPayload
}

type streamClient struct {
	events chan streamEvent
	done   chan struct{}
	once   sync.Once
}

func (client *streamClient) close() {
	client.once.Do(func() { close(client.done) })
}

func (c *Channel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if err := c.checkDestination(args.Channel, args.ChatID, args.TopicID); err != nil {
		return 0, err
	}
	if args.Poll != nil || len(args.Buttons) != 0 {
		return 0, fmt.Errorf("%w: rich outbound content", errUnsupported)
	}
	if len(args.Media) != 0 {
		return c.sendDocument(args)
	}
	messageID := c.nextReplyMessageID()
	payload := streamPayload{MessageID: messageID, Text: args.Text, Timestamp: streamTimestamp(c.now())}
	if args.ReplyTo != nil && *args.ReplyTo > 0 {
		payload.ReplyTo = *args.ReplyTo
	}
	if args.Notice != "" {
		payload.Notice = args.Notice
		c.publish(streamEvent{kind: "status", payload: payload})
		return messageID, nil
	}
	if err := c.publishSaved(streamEvent{kind: "message", payload: payload}); err != nil {
		return 0, err
	}
	if c.hasVoiceSession() {
		c.enqueueSpeech(speechJob{messageID: messageID, text: args.Text})
	}
	return messageID, nil
}

func (c *Channel) sendDocument(args c3types.ReplyArgs) (int64, error) {
	if len(args.Media) != 1 {
		return 0, errors.New("web: exactly one document may be sent per reply")
	}
	item := args.Media[0]
	if item.Kind != c3types.MediaFile {
		return 0, fmt.Errorf("web: media kind %q is not supported; send an HTML file", item.Kind)
	}
	if item.Path == "" {
		return 0, errors.New("web: document requires a local path; URL-only media is not supported")
	}
	if item.URL != "" {
		return 0, errors.New("web: document must use a local path, not a URL")
	}
	name := cmp.Or(item.Name, filepath.Base(item.Path))
	token, byteCount, err := c.storeDocument(item.Path, name)
	if err != nil {
		return 0, err
	}
	messageID := c.nextReplyMessageID()
	payload := streamPayload{
		MessageID: messageID,
		Text:      item.Caption,
		Timestamp: streamTimestamp(c.now()),
		Attachment: &attachment{
			Kind: "html", URL: "/files/" + token, Name: name, Bytes: byteCount,
		},
	}
	if args.ReplyTo != nil && *args.ReplyTo > 0 {
		payload.ReplyTo = *args.ReplyTo
	}
	if err := c.publishSaved(streamEvent{kind: "message", payload: payload}); err != nil {
		return 0, err
	}
	return messageID, nil
}

func (c *Channel) SendTyping(chatID int64, threadID *int64) error {
	if err := c.checkDestination(Name, chatID, threadID); err != nil {
		return err
	}
	c.publish(streamEvent{kind: "typing", payload: streamPayload{Active: true}})
	return nil
}

func (c *Channel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	if err := c.checkDestination(args.Channel, args.ChatID, nil); err != nil {
		return nil, err
	}
	if args.MessageID <= 0 {
		return nil, errors.New("web: edit requires a positive message id")
	}
	if len(args.Buttons) != 0 {
		return nil, fmt.Errorf("%w: buttons", errUnsupported)
	}
	if err := c.publishSaved(streamEvent{
		kind:    "edit",
		payload: streamPayload{MessageID: args.MessageID, Text: args.Text, Timestamp: streamTimestamp(c.now())},
	}); err != nil {
		return nil, err
	}
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}

func (c *Channel) React(c3types.ReactArgs) error { return fmt.Errorf("%w: reactions", errUnsupported) }

// OwnsAttachment implements channel.AttachmentOwner: a voice note's id is 32
// lowercase hex characters, a shape no Telegram file id has. Some of a board's
// file ids look the same, none of its voice notes'.
func (c *Channel) OwnsAttachment(fileID string) bool { return isBoardFileID(fileID) }

// DownloadAttachment returns a voice note's retained recording, the only
// attachment a web chat message has.
func (c *Channel) DownloadAttachment(fileID string) (string, error) {
	return c.LocalAudioPath(fileID)
}

func (c *Channel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return nil, fmt.Errorf("%w: polls", errUnsupported)
}

func (c *Channel) CreateTopic(int64, string) (int64, error) {
	return 0, fmt.Errorf("%w: topics", errUnsupported)
}

func (c *Channel) ValidateTopic(int64, int64) error {
	return fmt.Errorf("%w: topics", errUnsupported)
}

func (c *Channel) checkDestination(channelName string, chatID int64, topicID *int64) error {
	if channelName != "" && channelName != Name {
		return fmt.Errorf("web: destination channel %q does not match %q", channelName, Name)
	}
	if chatID != c.operatorID || topicID != nil {
		return errors.New("web: destination is not the claimed operator route")
	}
	return nil
}

func streamTimestamp(value time.Time) *time.Time { return &value }

func (c *Channel) nextReplyMessageID() int64 {
	c.idMu.Lock()
	c.nextReplyID++
	messageID := c.nextReplyID
	c.idMu.Unlock()
	c.persistSessions("reply-id advance")
	return messageID
}

// publish shows an event on the open pages. What the operator sent and what C3
// says about it shows even when it can't be saved: the session has it already.
func (c *Channel) publish(event streamEvent) {
	if event.kind == "message" || event.kind == "own" || event.kind == "edit" {
		_ = c.publishKept(event, true)
		return
	}
	c.broadcast(event)
}

// publishSaved publishes what a session sends, but only once it is saved. On an
// error no page has it, so the session can send it again and it shows once.
func (c *Channel) publishSaved(event streamEvent) error {
	if err := c.publishKept(event, false); err != nil {
		return fmt.Errorf("web: not saved, so no page shows it: %w", err)
	}
	return nil
}

func (c *Channel) publishKept(event streamEvent, isShownUnsaved bool) error {
	c.replayMu.Lock()
	defer c.replayMu.Unlock()
	c.idMu.Lock()
	c.nextEventID++
	event.sequence = c.nextEventID
	c.idMu.Unlock()
	c.persistSessions("event-id advance")
	err := c.appendReplay(event)
	if err != nil {
		if c.host != nil {
			c.host.Logf("web: persist replay event %d: %v", event.sequence, err)
		}
		if !isShownUnsaved {
			return err
		}
	}
	c.replay = append(c.replay, event)
	if len(c.replay) > replayLimit {
		c.replay = append([]streamEvent(nil), c.replay[len(c.replay)-replayLimit:]...)
	}
	c.compactReplay()
	c.broadcastLocked(event)
	return err
}

// replayMu must be held so an SSE connect cannot fall into the gap between a
// replay snapshot and registration for live events.
func (c *Channel) broadcastLocked(event streamEvent) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	c.broadcastToClientsLocked(event)
}

func (c *Channel) broadcast(event streamEvent) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	c.broadcastToClientsLocked(event)
}

func (c *Channel) broadcastSession(sessionID string, event streamEvent) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	for client := range c.streams[sessionID] {
		select {
		case client.events <- event:
		default:
			client.close()
			delete(c.streams[sessionID], client)
		}
	}
	if len(c.streams[sessionID]) == 0 {
		delete(c.streams, sessionID)
	}
}

func (c *Channel) broadcastVoiceSessions(event streamEvent) {
	enabled := c.voiceViewers()
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	for sessionID, clients := range c.streams {
		if !enabled[sessionID] {
			continue
		}
		for client := range clients {
			select {
			case client.events <- event:
			default:
				client.close()
				delete(clients, client)
			}
		}
		if len(clients) == 0 {
			delete(c.streams, sessionID)
		}
	}
}

func (c *Channel) broadcastToClientsLocked(event streamEvent) {
	for sessionID, clients := range c.streams {
		for client := range clients {
			select {
			case client.events <- event:
			default:
				client.close()
				delete(clients, client)
			}
		}
		if len(clients) == 0 {
			delete(c.streams, sessionID)
		}
	}
}

func (c *Channel) connectStream(sessionID, lastEventID string) (*streamClient, []streamEvent, bool) {
	client := &streamClient{events: make(chan streamEvent, 64), done: make(chan struct{})}
	c.replayMu.Lock()
	defer c.replayMu.Unlock()
	replay, incomplete := replayAfter(c.replay, lastEventID)
	c.streamMu.Lock()
	if c.streams[sessionID] == nil {
		c.streams[sessionID] = make(map[*streamClient]struct{})
	}
	c.streams[sessionID][client] = struct{}{}
	c.streamMu.Unlock()
	return client, replay, incomplete
}

func replayAfter(events []streamEvent, lastEventID string) ([]streamEvent, bool) {
	if lastEventID == "" {
		incomplete := len(events) > 0 && events[0].sequence > 1
		return append([]streamEvent(nil), events...), incomplete
	}
	var last int64
	if _, err := fmt.Sscan(lastEventID, &last); err != nil || last < 0 {
		return nil, true
	}
	if len(events) == 0 {
		return nil, true
	}
	if last < events[0].sequence {
		return append([]streamEvent(nil), events...), true
	}
	for index := range events {
		if events[index].sequence > last {
			return append([]streamEvent(nil), events[index:]...), false
		}
	}
	return nil, false
}

func (c *Channel) removeStream(sessionID string, client *streamClient) {
	c.streamMu.Lock()
	defer c.streamMu.Unlock()
	clients := c.streams[sessionID]
	delete(clients, client)
	if len(clients) == 0 {
		delete(c.streams, sessionID)
	}
	client.close()
}

func (c *Channel) closeSessionStreams(sessionID string) {
	c.streamMu.Lock()
	clients := c.streams[sessionID]
	delete(c.streams, sessionID)
	for client := range clients {
		client.close()
	}
	c.streamMu.Unlock()
}

func (c *Channel) closeAllStreams() {
	c.streamMu.Lock()
	for sessionID, clients := range c.streams {
		for client := range clients {
			client.close()
		}
		delete(c.streams, sessionID)
	}
	c.streamMu.Unlock()
}

func marshalStreamEvent(event streamEvent) ([]byte, error) {
	return json.Marshal(event.payload)
}
