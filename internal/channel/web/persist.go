package web

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/osutil"
)

const (
	sessionsFile              = "sessions.json"
	corruptMark               = ".corrupt-" // and the time, after the name of a file that couldn't be read
	stateVersion              = 1
	sessionTouchWriteInterval = 5 * time.Minute
	replayCompactLineLimit    = 5 * replayLimit
	maxReplayLineBytes        = 1 << 20
	idReserve                 = 64
)

type persistedState struct {
	Version        int                      `json:"version"`
	NextReplyID    int64                    `json:"next_reply_id"`
	NextInboundID  int64                    `json:"next_inbound_id"`
	NextEventID    int64                    `json:"next_event_id"`
	Sessions       []persistedSession       `json:"sessions"`
	ClientMessages []persistedClientMessage `json:"client_messages"`
}

type persistedSession struct {
	Key      string    `json:"key"`
	UserID   int64     `json:"user_id"`
	Username string    `json:"username"`
	Created  time.Time `json:"created"`
	LastSeen time.Time `json:"last_seen"`
	Voice    bool      `json:"voice"`
}

type persistedClientMessage struct {
	Session    string    `json:"session"`
	ClientID   string    `json:"client_id"`
	MessageID  int64     `json:"message_id"`
	TextSHA256 string    `json:"text_sha256"`
	Kind       string    `json:"kind,omitempty"`
	Outcome    string    `json:"outcome"`
	At         time.Time `json:"at"`
}

type persistedReplayEvent struct {
	Sequence int64         `json:"sequence"`
	Kind     string        `json:"kind"`
	Payload  streamPayload `json:"payload"`
}

type stateLogger interface {
	Logf(format string, args ...any)
}

func stateDir() (string, error) {
	state, err := c3dir.State()
	if err != nil {
		return "", fmt.Errorf("web: resolve home directory: %w", err)
	}
	return filepath.Join(state, "web"), nil
}

func sessionKey(cookieValue string) string {
	sum := sha256.Sum256([]byte(cookieValue))
	return hex.EncodeToString(sum[:])
}

func textHash(text string) [sha256.Size]byte {
	return sha256.Sum256([]byte(text))
}

func (c *Channel) loadState(logger stateLogger) error {
	directory, err := stateDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return fmt.Errorf("web: create state directory: %w", err)
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return fmt.Errorf("web: protect state directory: %w", err)
	}

	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	c.stateDirectory = directory
	c.stateReady = false
	c.authMu.Lock()
	c.sessions = make(map[string]*session)
	c.authMu.Unlock()
	c.clientMu.Lock()
	c.clientMessages = make(map[clientMessageKey]*clientMessage)
	c.clientMu.Unlock()
	c.replay = nil
	c.replayLineCount = 0
	c.idMu.Lock()
	c.nextReplyID = 0
	c.nextInboundFloor = 0
	c.nextEventID = 0
	c.savedReplyID = 0
	c.savedInboundID = 0
	c.savedEventID = 0
	c.idMu.Unlock()
	replayPath := filepath.Join(directory, "replay.jsonl")
	pruned, err := c.loadSessions(filepath.Join(directory, sessionsFile), logger)
	needCompact := false
	if err == nil {
		needCompact, err = c.loadReplay(replayPath, logger)
	}
	if err != nil {
		return err
	}
	c.stateReady = true
	c.idMu.Lock()
	countersRaised := c.nextReplyID > c.savedReplyID || c.nextInboundFloor > c.savedInboundID || c.nextEventID > c.savedEventID
	c.idMu.Unlock()
	if pruned || countersRaised {
		// Save recovered counter floors before compacting replay.jsonl so
		// dropping old lines can never lower a floor after a crash.
		if err := c.saveSessionsLocked(0); err != nil {
			c.stateReady = false
			return fmt.Errorf("web: save loaded state: %w", err)
		}
	}
	if needCompact {
		if err := c.rewriteReplay(replayPath, c.replay); err != nil {
			c.stateReady = false
			return fmt.Errorf("web: compact replay state: %w", err)
		}
		c.replayLineCount = len(c.replay)
	}
	return nil
}

func (c *Channel) loadSessions(path string, logger stateLogger) (bool, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("web: read sessions state: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		return false, fmt.Errorf("web: protect sessions state: %w", err)
	}

	var stored persistedState
	if err := decodeState(data, &stored); err != nil {
		c.ignoreCorruptFile(path, err, logger)
		return false, nil
	}

	now := c.now()
	sessions := make(map[string]*session, len(stored.Sessions))
	pruned := false
	for _, saved := range stored.Sessions {
		if now.Sub(saved.LastSeen) >= sessionIdleTTL {
			pruned = true
			continue
		}
		sessions[saved.Key] = &session{
			userID: saved.UserID, username: saved.Username,
			created: saved.Created, lastSeen: saved.LastSeen, savedLastSeen: saved.LastSeen,
			voice: saved.Voice,
		}
	}

	clientMessages := make(map[clientMessageKey]*clientMessage, len(stored.ClientMessages))
	inboundFloor := stored.NextInboundID
	for _, saved := range stored.ClientMessages {
		if saved.MessageID > inboundFloor {
			inboundFloor = saved.MessageID
		}
		if now.Sub(saved.At) >= clientMessageTTL {
			pruned = true
			continue
		}
		if sessions[saved.Session] == nil {
			pruned = true
			continue
		}
		hashBytes, decodeErr := hex.DecodeString(saved.TextSHA256)
		if decodeErr != nil {
			c.ignoreCorruptFile(path, fmt.Errorf("decode client-message text_sha256: %w", decodeErr), logger)
			return false, nil
		}
		var hash [sha256.Size]byte
		copy(hash[:], hashBytes)
		status := 0
		if saved.Outcome == "accepted" {
			status = http.StatusAccepted
		} else {
			status = http.StatusForbidden
		}
		key := clientMessageKey{sessionID: saved.Session, clientID: saved.ClientID}
		msg := &clientMessage{
			messageID: saved.MessageID, textHash: hash, kind: saved.Kind, created: saved.At,
		}
		msg.status.Store(int32(status))
		clientMessages[key] = msg
	}

	c.authMu.Lock()
	c.sessions = sessions
	c.authMu.Unlock()
	c.clientMu.Lock()
	c.clientMessages = clientMessages
	c.clientMu.Unlock()
	c.idMu.Lock()
	c.nextReplyID = stored.NextReplyID
	c.nextInboundFloor = inboundFloor
	c.nextEventID = stored.NextEventID
	c.savedReplyID = stored.NextReplyID
	c.savedInboundID = stored.NextInboundID
	c.savedEventID = stored.NextEventID
	c.idMu.Unlock()
	return pruned, nil
}

func decodeState(data []byte, stored *persistedState) error {
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(stored); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	if stored.Version != stateVersion || stored.NextReplyID < 0 || stored.NextInboundID < 0 || stored.NextEventID < 0 {
		return errors.New("unsupported or invalid state version")
	}
	seenSessions := make(map[string]bool, len(stored.Sessions))
	for _, saved := range stored.Sessions {
		if !validSHA256(saved.Key) || seenSessions[saved.Key] || saved.UserID <= 0 || saved.Created.IsZero() || saved.LastSeen.IsZero() {
			return errors.New("invalid session record")
		}
		seenSessions[saved.Key] = true
	}
	seenClients := make(map[clientMessageKey]bool, len(stored.ClientMessages))
	for _, saved := range stored.ClientMessages {
		key := clientMessageKey{sessionID: saved.Session, clientID: saved.ClientID}
		if !validSHA256(saved.Session) || saved.ClientID == "" || saved.MessageID <= 0 || !validSHA256(saved.TextSHA256) || saved.At.IsZero() || saved.Kind != "" && saved.Kind != "voice" || saved.Outcome != "accepted" && saved.Outcome != "forbidden" || seenClients[key] {
			return errors.New("invalid client-message record")
		}
		seenClients[key] = true
	}
	return nil
}

func validSHA256(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size && value == strings.ToLower(value)
}

// trimTornTrailingLine cuts any partial line after the last newline so the
// next append lands on its own line rather than joining a fragment from a crash.
// A line that lacks only its newline is whole, and gets it instead.
func trimTornTrailingLine(file *os.File, path string, logger stateLogger) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}
	var last [1]byte
	if _, err := file.ReadAt(last[:], size-1); err != nil {
		return err
	}
	if last[0] == '\n' {
		return nil
	}
	validSize := int64(0)
	buf := make([]byte, 64<<10)
	for end := size; end > 0; {
		start := max(int64(0), end-int64(len(buf)))
		chunk := buf[:end-start]
		if _, err := file.ReadAt(chunk, start); err != nil {
			return err
		}
		if idx := bytes.LastIndexByte(chunk, '\n'); idx >= 0 {
			validSize = start + int64(idx) + 1
			break
		}
		end = start
	}
	if size-validSize > maxReplayLineBytes {
		return nil // leave oversize non-JSONL blobs for the scanner's corrupt-file rename
	}
	tail := make([]byte, size-validSize)
	if _, err := file.ReadAt(tail, validSize); err != nil {
		return err
	}
	if json.Valid(tail) {
		return endLastLine(path)
	}
	if err := os.Truncate(path, validSize); err != nil {
		return err
	}
	logger.Logf("web: replay.jsonl ended in a torn line; cut %d bytes", size-validSize)
	return nil
}

// endLastLine writes the newline a crash kept from a file's last line.
func endLastLine(path string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		return err
	}
	_, err = file.WriteString("\n")
	return errors.Join(err, file.Close())
}

func (c *Channel) loadReplay(path string, logger stateLogger) (bool, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("web: read replay state: %w", err)
	}
	if err := os.Chmod(path, 0600); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("web: protect replay state: %w", err)
	}
	if err := trimTornTrailingLine(file, path, logger); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("web: cut torn replay line: %w", err)
	}

	var events []streamEvent
	var maxSequence, maxReplyID, maxInboundID int64
	lineCount := 0
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 64<<10), maxReplayLineBytes)
	for scanner.Scan() {
		lineCount++
		var saved persistedReplayEvent
		if err := json.Unmarshal(scanner.Bytes(), &saved); err != nil || saved.Sequence <= maxSequence || saved.Kind != "message" && saved.Kind != "own" && saved.Kind != "edit" {
			logger.Logf("web: skipping corrupt replay.jsonl line %d", lineCount)
			continue
		}
		maxSequence = saved.Sequence
		if (saved.Kind == "message" || saved.Kind == "edit") && saved.Payload.MessageID > maxReplyID {
			maxReplyID = saved.Payload.MessageID
		}
		if saved.Kind == "own" && saved.Payload.MessageID > maxInboundID {
			maxInboundID = saved.Payload.MessageID
		}
		events = append(events, streamEvent{sequence: saved.Sequence, kind: saved.Kind, payload: saved.Payload})
		if len(events) > replayLimit {
			events = append([]streamEvent(nil), events[len(events)-replayLimit:]...)
		}
	}
	scanErr := scanner.Err()
	closeErr := file.Close()
	if scanErr != nil {
		c.ignoreCorruptFile(path, scanErr, logger)
		c.replay = nil
		c.replayLineCount = 0
		return false, nil
	}
	if closeErr != nil {
		return false, fmt.Errorf("web: close replay state: %w", closeErr)
	}

	c.replay = events
	c.replayLineCount = lineCount
	c.idMu.Lock()
	if maxSequence > c.nextEventID {
		c.nextEventID = maxSequence
	}
	if maxReplyID > c.nextReplyID {
		c.nextReplyID = maxReplyID
	}
	if maxInboundID > c.nextInboundFloor {
		c.nextInboundFloor = maxInboundID
	}
	c.idMu.Unlock()
	return lineCount > replayCompactLineLimit, nil
}

// nextID gives out the next number of a counter. sessions.json is always ahead of all three by up to idReserve, so a save
// is due only every so often, and a number that a browser may have seen never comes twice, not even after a crash. After
// a restart some are left out.
func (c *Channel) nextID(counter, saved *int64) int64 {
	c.idMu.Lock()
	*counter++
	id := *counter
	isSaved := id <= *saved
	c.idMu.Unlock()
	if isSaved {
		return id
	}
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	c.idMu.Lock()
	isSaved = id <= *saved // by another one meanwhile
	c.idMu.Unlock()
	if !isSaved {
		if err := c.saveSessionsLocked(idReserve); err != nil && c.host != nil {
			c.host.Logf("web: persist ids: %v", err)
		}
	}
	return id
}

func (c *Channel) saveSessions() error {
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	return c.saveSessionsLocked(0)
}

// saveSessionsLocked writes the file, with counters that are ahead by so much. The caller holds persistMu.
func (c *Channel) saveSessionsLocked(ahead int64) error {
	if !c.stateReady {
		return nil
	}

	stored := persistedState{Version: stateVersion}
	c.idMu.Lock()
	stored.NextReplyID = max(c.nextReplyID+ahead, c.savedReplyID)
	stored.NextInboundID = max(c.nextInboundFloor+ahead, c.savedInboundID)
	stored.NextEventID = c.savedEventID
	if c.nextEventID > 0 { // else the first event wouldn't be 1, and a page would miss the ones before it
		stored.NextEventID = max(c.nextEventID+ahead, c.savedEventID)
	}
	c.idMu.Unlock()
	type sessionTouch struct {
		current  *session
		lastSeen time.Time
	}
	c.authMu.Lock()
	touches := make(map[string]sessionTouch, len(c.sessions))
	stored.Sessions = make([]persistedSession, 0, len(c.sessions))
	for key, current := range c.sessions {
		stored.Sessions = append(stored.Sessions, persistedSession{
			Key: key, UserID: current.userID, Username: current.username,
			Created: current.created, LastSeen: current.lastSeen, Voice: current.voice,
		})
		touches[key] = sessionTouch{current: current, lastSeen: current.lastSeen}
	}
	c.authMu.Unlock()
	sort.Slice(stored.Sessions, func(i, j int) bool { return stored.Sessions[i].Key < stored.Sessions[j].Key })

	c.clientMu.Lock()
	stored.ClientMessages = make([]persistedClientMessage, 0, len(c.clientMessages))
	for key, record := range c.clientMessages {
		if _, isSession := touches[key.sessionID]; !isSession {
			continue // a front viewer's ids, or a gone session's, are not reloadable
		}
		// Read atomic status without taking record.mu: messageID, textHash, kind,
		// and created are immutable after insertion into clientMessages, and
		// avoiding record.mu here prevents lock inversion with SendReply while
		// acceptInbound/acceptVoice waits for durable broker persistence.
		status := int(record.status.Load())
		outcome := ""
		if status == http.StatusAccepted {
			outcome = "accepted"
		} else if status == http.StatusForbidden {
			outcome = "forbidden"
		}
		if outcome != "" {
			stored.ClientMessages = append(stored.ClientMessages, persistedClientMessage{
				Session: key.sessionID, ClientID: key.clientID, MessageID: record.messageID,
				TextSHA256: hex.EncodeToString(record.textHash[:]), Kind: record.kind, Outcome: outcome, At: record.created,
			})
		}
	}
	c.clientMu.Unlock()
	sort.Slice(stored.ClientMessages, func(i, j int) bool {
		if stored.ClientMessages[i].Session == stored.ClientMessages[j].Session {
			return stored.ClientMessages[i].ClientID < stored.ClientMessages[j].ClientID
		}
		return stored.ClientMessages[i].Session < stored.ClientMessages[j].Session
	})

	data, err := json.Marshal(stored)
	if err != nil {
		return fmt.Errorf("web: marshal sessions state: %w", err)
	}
	data = append(data, '\n')
	if err := osutil.WriteFileAtomicNoFollow(filepath.Join(c.stateDirectory, sessionsFile), data, 0o600); err != nil {
		return err
	}
	c.idMu.Lock()
	c.savedReplyID = max(c.savedReplyID, stored.NextReplyID)
	c.savedInboundID = max(c.savedInboundID, stored.NextInboundID)
	c.savedEventID = max(c.savedEventID, stored.NextEventID)
	c.idMu.Unlock()
	c.authMu.Lock()
	for key, touch := range touches {
		if current := c.sessions[key]; current == touch.current && current.savedLastSeen.Before(touch.lastSeen) {
			current.savedLastSeen = touch.lastSeen
		}
	}
	c.authMu.Unlock()
	return nil
}

func (c *Channel) persistSessions(reason string) {
	if err := c.saveSessions(); err != nil && c.host != nil {
		c.host.Logf("web: persist %s: %v", reason, err)
	}
}

// replayMu must be held so file order, ring order, and sequence order agree.
func (c *Channel) appendReplay(event streamEvent) error {
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	if !c.stateReady {
		return nil
	}
	saved := persistedReplayEvent{Sequence: event.sequence, Kind: event.kind, Payload: event.payload}
	line, err := json.Marshal(saved)
	if err != nil {
		return fmt.Errorf("web: marshal replay event: %w", err)
	}
	line = append(line, '\n')
	path := filepath.Join(c.stateDirectory, "replay.jsonl")
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	created := false
	if errors.Is(err, os.ErrNotExist) {
		file, err = os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_APPEND|os.O_WRONLY, 0600)
		created = err == nil
		if errors.Is(err, os.ErrExist) {
			file, err = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
			created = false
		}
	}
	if err != nil {
		return fmt.Errorf("web: open replay state: %w", err)
	}
	if err := file.Chmod(0600); err != nil {
		_ = file.Close()
		return fmt.Errorf("web: protect replay state: %w", err)
	}
	if err := appendBoardLine(file, line); err != nil {
		_ = file.Close()
		return fmt.Errorf("web: append replay state: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("web: close replay state: %w", err)
	}
	if created {
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			return fmt.Errorf("web: sync replay state directory: %w", err)
		}
	}
	c.replayLineCount++
	return nil
}

// compactReplay cuts a grown replay.jsonl down to the ring. A failure loses
// nothing: the longer file stays, and the next event tries again. replayMu held.
func (c *Channel) compactReplay() {
	c.persistMu.Lock()
	defer c.persistMu.Unlock()
	if !c.stateReady || c.replayLineCount <= replayCompactLineLimit {
		return
	}
	if err := c.rewriteReplay(filepath.Join(c.stateDirectory, "replay.jsonl"), c.replay); err != nil {
		if c.host != nil {
			c.host.Logf("web: compact replay state: %v", err)
		}
		return
	}
	c.replayLineCount = len(c.replay)
}

func (c *Channel) rewriteReplay(path string, events []streamEvent) error {
	var data []byte
	for _, event := range events {
		line, err := json.Marshal(persistedReplayEvent{Sequence: event.sequence, Kind: event.kind, Payload: event.payload})
		if err != nil {
			return err
		}
		data = append(data, line...)
		data = append(data, '\n')
	}
	return osutil.WriteFileAtomicNoFollow(path, data, 0o600)
}

// syncDirectory fsyncs a directory so a renamed entry is durable; Windows
// cannot open directories for sync, so it is a no-op there.
func syncDirectory(directory string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	directoryFile, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer directoryFile.Close()
	return directoryFile.Sync()
}

func (c *Channel) ignoreCorruptFile(path string, reason error, logger stateLogger) {
	corruptPath := fmt.Sprintf("%s%s%d", path, corruptMark, c.now().Unix())
	if err := os.Rename(path, corruptPath); err != nil {
		logger.Logf("web: corrupt %s ignored (%v); rename failed: %v", filepath.Base(path), reason, err)
		return
	}
	if directory, err := os.Open(filepath.Dir(path)); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	logger.Logf("web: corrupt %s renamed to %s: %v", filepath.Base(path), filepath.Base(corruptPath), reason)
}
