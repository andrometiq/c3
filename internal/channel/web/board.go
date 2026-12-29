package web

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

// boardChannel is the board channel: every board is its own route (board,
// number, no topic) on the web listener. It shares web's operator, logins and
// front, never web's stream, replay or message ids.
type boardChannel struct {
	refusals refusalLog
	web      *Channel
	assets   fs.FS // board.html, board.js, board-sdk.js, board-starter.html

	mu         sync.Mutex
	host       channel.Host // nil until Start
	directory  string
	key        []byte
	boards     map[string]*boardState
	lastNumber int64

	heldCountFailure sync.Once // a held-count error is logged once per run

	after func(wait time.Duration, fire func()) (stop func() bool) // time.AfterFunc; tests fake it
}

// A recording's parts come one part length apart (board.js VOICE.segmentMs);
// C3 ends one with no further part after a part length and grace.
const boardVoiceWait = 5*time.Minute + 2*time.Minute

// The queue tells no one when the session takes a waiting action, so while some
// wait for a live session the count is read again this often.
const boardWaitingRecheck = 2 * time.Second

// boardGeneralPart is the shell's own chat ("Talk to the agent"), of no part of
// the page (board.js: GENERAL).
const boardGeneralPart = "general"

// boardRecording is a recording waiting for its next part.
type boardRecording struct {
	part, id, from string
	segment        int // the part it waits after
	stop           func() bool
}

// boardState is one board in memory, guarded by boardChannel.mu.
type boardState struct {
	name    string
	record  boardRecord
	log     []boardLogEntry // the newest BoardLogHistoryEntries lines
	lastSeq int64
	lastID  int64 // one message-id counter for both directions
	holder  *channel.RouteHolder
	waiting int
	acts    []time.Time // when each owner's act with a new client_id came, in the last minute
	spoken  []time.Time // when each reply C3 synthesized for this board was asked for, in the last minute
	streams map[*boardStream]struct{}

	recordings map[string]*boardRecording // waiting for a next part, by board part and the shell's recording id
	media      map[int64]boardMediaRef    // msgID -> stored raster image ref (media-index.json)
	// answeredPencils are the pencil entries a command answered in this run,
	// marked when C3 admits the command (its line is logged a moment later);
	// an entry's mark goes when the entry leaves the log.
	answeredPencils map[int64]bool

	isWaitingRechecked bool // a later read of the waiting count is scheduled

	versions []boardVersion // every page logged, oldest line first, each number once
	lastRev  int64          // the highest number of them
	putBack  *boardPutBack  // set while the current page is the owner's return

	// pageActs counts, as acts does, the acts the page's script sent: a script
	// that loops never spends the owner's own rate.
	pageActs []time.Time
}

type boardStream struct {
	viewer string
	events chan boardEvent
	done   chan struct{}
	once   sync.Once
}

type boardEvent struct {
	seq  int64 // the log seq; 0 for live-only events
	kind string
	data []byte
}

var (
	errBoardClosed   = errors.New("board: the board is closed")
	errBoardOwner    = errors.New("board: the board has another owner by now")
	errNoBoard       = errors.New("board: no such board")
	errBoardsStopped = errors.New("board: channel not started")
	errNotVoice      = errors.New("board: message is no voice act on this board")
	errVoiceSettled  = errors.New("board: the voice act already has its status")
)

var (
	_ channel.Channel            = (*boardChannel)(nil)
	_ channel.BoardKeeper        = (*boardChannel)(nil)
	_ channel.PresenceNotifier   = (*boardChannel)(nil)
	_ channel.ReadbackSender     = (*boardChannel)(nil)
	_ channel.VoiceStatusSender  = (*boardChannel)(nil)
	_ channel.LocalAudioProvider = (*boardChannel)(nil)
	_ channel.BoardProvider      = (*Channel)(nil)
)

func newBoardChannel(web *Channel) *boardChannel {
	return &boardChannel{web: web, assets: pages, boards: make(map[string]*boardState),
		after: func(wait time.Duration, fire func()) func() bool { return time.AfterFunc(wait, fire).Stop }}
}

func newBoardState(name string, record boardRecord) *boardState {
	return &boardState{
		name: name, record: record,
		streams:    make(map[*boardStream]struct{}),
		recordings: make(map[string]*boardRecording),
		media:      make(map[int64]boardMediaRef),
	}
}

// BoardChannel implements channel.BoardProvider.
func (c *Channel) BoardChannel() channel.Channel { return c.board }

func (b *boardChannel) Name() string { return channel.BoardChannelName }

func (b *boardChannel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{
		// RichText false: the shell and the SDK's threads show text as typed.
		Channel: channel.BoardChannelName, RichText: false, MaxMessageRunes: channel.BoardTextMaxRunes,
		EditMessages: true, Typing: true, Reactions: true, MediaKinds: []c3types.MediaKind{c3types.MediaFile},
		OriginalFile: true, MaxSendBytes: channel.BoardPageMaxBytes,
	}
}

// Start loads the boards from web's state directory, so web must have started.
func (b *boardChannel) Start(_ context.Context, host channel.Host) error {
	if host == nil {
		return errors.New("board: nil host")
	}
	if _, ok := host.(channel.BoardHost); !ok {
		return errors.New("board: host cannot close board routes or count held messages")
	}
	b.web.persistMu.Lock()
	stateDirectory := b.web.stateDirectory
	b.web.persistMu.Unlock()
	if stateDirectory == "" {
		return errors.New("board: the web channel has not loaded its state")
	}
	directory := filepath.Join(stateDirectory, boardsDirectoryName)
	boards, err := loadBoards(directory, host)
	if err != nil {
		return err
	}
	key, err := loadOrCreateBoardKey(filepath.Join(directory, boardKeyName))
	if err != nil {
		return err
	}
	var lastNumber int64
	for _, board := range boards {
		lastNumber = max(lastNumber, board.record.Number)
		if seed, ok := host.(queuedIDHost); ok {
			queued, err := seed.MaxQueuedMessageID(channel.BoardChannelName, board.record.Number, nil)
			if err != nil {
				return fmt.Errorf("board: read %q held queue for the id seed: %w", board.name, err)
			}
			board.lastID = max(board.lastID, queued)
		}
	}
	b.mu.Lock()
	b.host, b.directory, b.key, b.boards, b.lastNumber = host, directory, key, boards, lastNumber
	for _, board := range boards {
		b.resumeRecordingsLocked(board)
	}
	b.mu.Unlock()
	b.dropGoneMedia(filepath.Join(stateDirectory, boardFilesDirectory))
	host.Logf("board: serving %d boards", len(boards))
	return nil
}

// dropGoneMedia drops the media-index entries whose file the retention pruned
// or whose line left a board's kept log, so the index never outgrows what
// /media/<id> can serve; their log entries stop saying has_media. files is
// the board-files directory, resolved by the caller (never under a lock).
func (b *boardChannel) dropGoneMedia(files string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, board := range b.boards {
		kept := make(map[int64]bool, len(board.log))
		for _, entry := range board.log {
			kept[entry.ID] = true
		}
		isDropped := false
		for id, ref := range board.media {
			if _, err := os.Lstat(filepath.Join(files, ref.FileID)); kept[id] && err == nil {
				continue
			}
			delete(board.media, id)
			isDropped = true
		}
		if !isDropped {
			continue
		}
		for i := range board.log {
			if _, ok := board.media[board.log[i].ID]; !ok && board.log[i].HasMedia {
				board.log[i].HasMedia, board.log[i].MediaMIME = false, ""
			}
		}
		if err := saveBoardMediaIndex(filepath.Join(b.directory, board.name), board.media); err != nil {
			b.logLocked("board: save %q %s after a prune: %v", board.name, boardMediaIndexName, err)
		}
	}
}

func (b *boardChannel) Stop() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.host = nil
	for _, board := range b.boards {
		board.closeStreams(func(*boardStream) bool { return true })
		for _, recording := range board.recordings {
			recording.stop()
		}
	}
	return nil
}

// withBoard runs fn under the store lock on the started board numbered
// number. fn never calls the host, so it may hold the lock.
func (b *boardChannel) withBoard(number int64, fn func(*boardState) error) error {
	return b.with(func(board *boardState) bool { return board.record.Number == number }, fn)
}

// withOpenBoard is withBoard for the session's sends: a closed board takes none.
func (b *boardChannel) withOpenBoard(number int64, fn func(*boardState) error) error {
	return b.withBoard(number, func(board *boardState) error {
		if board.record.Closed {
			return errBoardClosed
		}
		return fn(board)
	})
}

func (b *boardChannel) withBoardNamed(name string, fn func(*boardState) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.host == nil {
		return errBoardsStopped
	}
	board := b.boards[name]
	if board == nil {
		return errNoBoard
	}
	return fn(board)
}

func (b *boardChannel) with(match func(*boardState) bool, fn func(*boardState) error) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.host == nil {
		return errBoardsStopped
	}
	for _, board := range b.boards {
		if match(board) {
			return fn(board)
		}
	}
	return errNoBoard
}

// boardHost is the started host's board extension, or nil.
func (b *boardChannel) boardHost() (channel.Host, channel.BoardHost) {
	b.mu.Lock()
	defer b.mu.Unlock()
	extension, _ := b.host.(channel.BoardHost)
	return b.host, extension
}

func (b *boardChannel) logf(format string, args ...any) {
	if host, _ := b.boardHost(); host != nil {
		host.Logf(format, args...)
	}
}

// logLocked is logf for a caller holding b.mu: logf would take it again, and
// Go's mutex is not reentrant.
func (b *boardChannel) logLocked(format string, args ...any) {
	if b.host != nil {
		b.host.Logf(format, args...)
	}
}

// SendReply takes the session's text, or one HTML file as the board's next
// page. A notice of C3's own shows in the shell only and isn't logged.
func (b *boardChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if args.Channel != "" && args.Channel != channel.BoardChannelName || args.TopicID != nil {
		return 0, errors.New("board: destination is not a board route")
	}
	if args.Poll != nil || len(args.Buttons) != 0 {
		return 0, fmt.Errorf("%w: rich outbound content", errUnsupported)
	}
	if len(args.Media) != 0 {
		return b.sendPage(args)
	}
	if strings.TrimSpace(args.Text) == "" {
		return 0, errors.New("board: empty message")
	}
	if args.Notice != "" {
		err := b.withBoard(args.ChatID, func(board *boardState) error {
			board.broadcast(jsonEvent("notice", map[string]string{"text": args.Text}))
			return nil
		})
		if err == nil {
			go b.refreshWaiting(args.ChatID)
		}
		return 0, err
	}
	var id int64
	err := b.withOpenBoard(args.ChatID, func(board *boardState) error {
		entry := boardLogEntry{Dir: "out", ID: board.nextID(), Op: "message", Text: args.Text, ReplyTo: replyToID(args.ReplyTo)}
		if _, isLogged := board.entry(entry.ReplyTo); args.ReplyTo != nil && !isLogged {
			entry.Part = boardGeneralPart // an answer to a line that left the log would show in no thread
		}
		if err := b.appendLocked(board, entry); err != nil {
			return err
		}
		id = entry.ID
		return nil
	})
	return id, err
}

func (b *boardChannel) sendPage(args c3types.ReplyArgs) (int64, error) {
	page, err := readBoardPage(args.Media)
	if err != nil {
		return 0, err
	}
	warnings := lintBoardPage(page)
	var entry boardLogEntry
	err = b.withOpenBoard(args.ChatID, func(board *boardState) error {
		if err := b.refuseUnaware(board, replyToID(args.ReplyTo)); err != nil {
			return err
		}
		entry, err = b.publishLocked(board, page, boardLogEntry{Text: args.Media[0].Caption, ReplyTo: replyToID(args.ReplyTo)})
		if err == nil && len(warnings) != 0 {
			board.broadcast(jsonEvent("notice", map[string]string{"text": fmt.Sprintf("⚠️ Page %d: %s.", entry.Rev, strings.Join(warnings, "; "))}))
		}
		return err
	})
	if err != nil {
		return 0, err
	}
	if len(warnings) != 0 {
		b.logf("board: page %d lint (stored anyway): %v", entry.Rev, warnings)
	}
	return entry.ID, nil
}

func (b *boardChannel) SendTyping(chatID int64, threadID *int64) error {
	if threadID != nil {
		return errors.New("board: boards have no topics")
	}
	return b.withOpenBoard(chatID, func(board *boardState) error {
		board.broadcast(board.statusEvent(true))
		return nil
	})
}

// EditMessage edits only the session's own text messages, never a viewer's.
func (b *boardChannel) EditMessage(args c3types.EditArgs) (*c3types.EditResult, error) {
	if args.Channel != "" && args.Channel != channel.BoardChannelName {
		return nil, errors.New("board: destination is not a board route")
	}
	if len(args.Buttons) != 0 {
		return nil, fmt.Errorf("%w: buttons", errUnsupported)
	}
	err := b.withOpenBoard(args.ChatID, func(board *boardState) error {
		original, ok := board.entry(args.MessageID)
		if !ok || original.Dir != "out" || original.Op != "message" {
			return fmt.Errorf("board: message %d is not one of the session's messages on this board", args.MessageID)
		}
		return b.appendLocked(board, boardLogEntry{Dir: "out", ID: args.MessageID, Op: "edit", Part: original.Part, Text: args.Text})
	})
	if err != nil {
		return nil, err
	}
	return &c3types.EditResult{MessageID: args.MessageID}, nil
}

func (b *boardChannel) React(args c3types.ReactArgs) error {
	if args.Channel != "" && args.Channel != channel.BoardChannelName {
		return errors.New("board: destination is not a board route")
	}
	if !isBoardEmoji(args.Emoji) {
		return fmt.Errorf("board: %q is not one emoji", args.Emoji)
	}
	return b.withOpenBoard(args.ChatID, func(board *boardState) error {
		target, ok := board.entry(args.MessageID)
		if !ok {
			return fmt.Errorf("board: no message %d on this board", args.MessageID)
		}
		return b.appendLocked(board, boardLogEntry{Dir: "out", Op: "reaction", Part: target.Part, Text: args.Emoji, Ref: args.MessageID})
	})
}

// SendReadback lands a voice act's transcript as an edit of that act. Only
// the broker calls it, as it alone calls SendVoiceStatus.
func (b *boardChannel) SendReadback(args c3types.ReadbackArgs) (int64, error) {
	if args.TopicID != nil || args.ReplyTo == nil {
		return 0, errors.New("board: a readback names a voice act on a board")
	}
	return *args.ReplyTo, b.setVoiceStatus(args.ChatID, *args.ReplyTo, c3types.VoiceStatusHeard, args.Transcript)
}

// SendVoiceStatus lands C3's notice about a voice act (no speech, failed,
// slow) as an edit of that act. A no-speech or slow edit carries C3's own
// wording, whatever the text.
func (b *boardChannel) SendVoiceStatus(args c3types.VoiceStatusArgs) error {
	if args.TopicID != nil {
		return errors.New("board: boards have no topics")
	}
	text := voiceStatusText(args.Status, args.Text)
	if strings.TrimSpace(text) == "" {
		return fmt.Errorf("board: no voice status %q with text %q", args.Status, args.Text)
	}
	return b.setVoiceStatus(args.ChatID, args.MessageID, args.Status, text)
}

// voiceStatusText is what a status edit keeps: C3's own wording for no speech
// and slow, the broker's notice for a failure, and "" for any other status.
func voiceStatusText(status, notice string) string {
	switch status {
	case c3types.VoiceStatusNoSpeech:
		return c3types.VoiceNoSpeechNotice
	case c3types.VoiceStatusSlow:
		return c3types.VoiceSlowNotice
	case c3types.VoiceStatusFailed:
		return notice
	}
	return ""
}

// setVoiceStatus logs a status edit of voice act id, also on a board made
// read-only since: it finishes the owner's own earlier act. An act takes one
// final status, and a slow one only before it.
func (b *boardChannel) setVoiceStatus(number, id int64, status, text string) error {
	return b.withBoard(number, func(board *boardState) error {
		voice, ok := board.entry(id)
		if !ok || voice.Dir != "in" || voice.Op != "voice" {
			return fmt.Errorf("%w: %d", errNotVoice, id)
		}
		if previous := board.voiceStatus(voice); previous != "" && (previous != c3types.VoiceStatusSlow || status == c3types.VoiceStatusSlow) {
			return fmt.Errorf("%w: %d is %s", errVoiceSettled, id, previous)
		}
		return b.appendLocked(board, boardLogEntry{Dir: "in", ID: id, Op: "edit", Part: voice.Part, Text: text, From: voice.From, Status: status})
	})
}

// voiceStatus is a voice act's latest status: its own for a part that was
// never sent, else its last status edit's, or "".
func (board *boardState) voiceStatus(voice boardLogEntry) string {
	status := voice.Status
	for _, entry := range board.log {
		if entry.ID == voice.ID && entry.Dir == "in" && entry.Op == "edit" && entry.Status != "" {
			status = entry.Status
		}
	}
	return status
}

// boardVoiceExtension ends the id a session gets for a board's voice note. The
// web channel stores it beside the web chat's, whose ids have no extension, so
// an id names the one it came from, also once the board is let go.
const boardVoiceExtension = ".oga"

// LocalAudioPath resolves a voice act's audio, which the web channel stores.
func (b *boardChannel) LocalAudioPath(fileID string) (string, error) {
	return b.web.LocalAudioPath(strings.TrimSuffix(fileID, boardVoiceExtension))
}

// OwnsAttachment implements channel.AttachmentOwner: the board mints its file
// ids as 32 lowercase hex characters, some followed by the owner's extension, a
// shape no Telegram file id has.
func (b *boardChannel) OwnsAttachment(fileID string) bool {
	id, _ := splitBoardFileID(fileID)
	return isBoardFileID(id)
}

// DownloadAttachment copies an owner's file act's stored file, by C3's id for
// it, into the board's attachment cache, where the c3 plugin lets the session
// it was returned to read it without a prompt. A voice act's id gets the
// recording itself, as Telegram's does.
func (b *boardChannel) DownloadAttachment(fileID string) (string, error) {
	id, extension := splitBoardFileID(fileID)
	stored, err := b.web.mintedFilePath(boardFilesDirectory, id, "", true)
	if err != nil {
		if audio, audioErr := b.LocalAudioPath(fileID); audioErr == nil {
			return audio, nil
		}
		return "", err
	}
	cache, err := channel.AttachmentCacheDir(channel.BoardChannelName)
	if err != nil {
		return "", err
	}
	return copyBoardFile(stored, cache, extension)
}

func (b *boardChannel) StopPoll(int64, int64) (*c3types.PollResult, error) {
	return nil, fmt.Errorf("%w: polls", errUnsupported)
}

func (b *boardChannel) CreateTopic(int64, string) (int64, error) {
	return 0, fmt.Errorf("%w: topics", errUnsupported)
}

func (b *boardChannel) ValidateTopic(int64, int64) error {
	return fmt.Errorf("%w: topics", errUnsupported)
}

// SetRouteHolder implements channel.PresenceNotifier; the broker calls it with
// no lock held, so the waiting count is read from the queue right here.
func (b *boardChannel) SetRouteHolder(chatID int64, topicID *int64, holder *channel.RouteHolder) {
	if topicID != nil {
		return
	}
	var current *channel.RouteHolder
	if holder != nil {
		copy := *holder
		current = &copy
	}
	err := b.withBoard(chatID, func(board *boardState) error {
		board.holder = current
		board.broadcast(board.statusEvent(false))
		return nil
	})
	if err == nil {
		b.refreshWaiting(chatID)
	}
}

// refreshWaiting reads the held count without the store lock (a BoardHost
// call), tells the board's viewers when it changed, and returns it; while some
// wait for a live session it reads it again after boardWaitingRecheck. Without
// a count (the durable queue is off for this run) the waiting count keeps its
// last value and ok is false.
func (b *boardChannel) refreshWaiting(number int64) (int, bool) {
	_, extension := b.boardHost()
	if extension == nil {
		return 0, false
	}
	count, err := extension.HeldCount(number)
	if err != nil {
		b.heldCountFailure.Do(func() { b.logf("board: no held counts, waiting counts keep their last value: %v", err) })
		return 0, false
	}
	b.applyWaiting(number, count)
	return count, true
}

func (b *boardChannel) applyWaiting(number int64, count int) {
	_ = b.withBoard(number, func(board *boardState) error {
		if board.waiting != count {
			board.waiting = count
			board.broadcast(board.statusEvent(false))
		}
		if count > 0 && board.holder != nil && !board.record.Closed && !board.isWaitingRechecked {
			board.isWaitingRechecked = true
			b.after(boardWaitingRecheck, func() { b.recheckWaiting(number) })
		}
		return nil
	})
}

// recheckWaiting reads the count again: the session may have taken what waited.
func (b *boardChannel) recheckWaiting(number int64) {
	_ = b.withBoard(number, func(board *boardState) error {
		board.isWaitingRechecked = false
		return nil
	})
	b.refreshWaiting(number)
}

// CreateBoard implements channel.BoardKeeper. A taken name returns the stored
// board unchanged, whoever owns it.
func (b *boardChannel) CreateBoard(name string, owner channel.BoardOwner) (channel.Board, bool, error) {
	if !channel.IsValidBoardName(name) || boardNameIsReserved(name) {
		return channel.Board{}, false, fmt.Errorf("board: %q is not a board name (%s, not %q)", name, channel.BoardNamePattern, "assets")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.host == nil {
		return channel.Board{}, false, errBoardsStopped
	}
	if board := b.boards[name]; board != nil {
		return b.view(board), false, nil
	}
	record := boardRecord{Number: b.lastNumber + 1, Owner: owner, Title: name}
	if err := createBoardDirectory(b.directory, name, record); err != nil {
		return channel.Board{}, false, err
	}
	b.lastNumber = record.Number
	b.boards[name] = newBoardState(name, record)
	return b.view(b.boards[name]), true, nil
}

func (b *boardChannel) BoardByName(name string) (channel.Board, bool) {
	var found channel.Board
	err := b.withBoardNamed(name, func(board *boardState) error { found = b.view(board); return nil })
	return found, err == nil
}

func (b *boardChannel) BoardByNumber(number int64) (channel.Board, bool) {
	var found channel.Board
	err := b.withBoard(number, func(board *boardState) error { found = b.view(board); return nil })
	return found, err == nil
}

func (b *boardChannel) Boards() []channel.Board {
	b.mu.Lock()
	defer b.mu.Unlock()
	boards := make([]channel.Board, 0, len(b.boards))
	for _, board := range b.boards {
		boards = append(boards, b.view(board))
	}
	sort.Slice(boards, func(i, j int) bool { return boards[i].Number < boards[j].Number })
	return boards
}

func (b *boardChannel) HandOverBoard(number int64, from, to channel.BoardOwner) error {
	return b.withOpenBoard(number, func(board *boardState) error {
		if board.record.Owner != from {
			return errBoardOwner
		}
		record := board.record
		record.Owner = to
		if err := saveBoardRecord(filepath.Join(b.directory, board.name), record); err != nil {
			return err
		}
		board.record = record
		return nil
	})
}

func (b *boardChannel) StarterHTML() (string, error) {
	starter, err := fs.ReadFile(b.assets, "board-starter.html")
	if err != nil {
		return "", fmt.Errorf("board: starter page unavailable in this build: %w", err)
	}
	return string(starter), nil
}

func (b *boardChannel) view(board *boardState) channel.Board {
	return channel.Board{
		Number: board.record.Number, Name: board.name, Owner: board.record.Owner,
		Link: b.web.boardLinkBase() + "/board/" + board.name, IsClosed: board.record.Closed,
	}
}

// capability is HMAC(key, board, viewer): it lets a frame load only its own
// board's page, for as long as the viewer it names stays valid.
func (b *boardChannel) capability(name, viewer string) string {
	b.mu.Lock()
	cap := b.capabilityLocked(name, viewer)
	b.mu.Unlock()
	return cap
}

func (b *boardChannel) capabilityLocked(name, viewer string) string {
	if len(b.key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, b.key)
	mac.Write([]byte(name + "\n" + viewer))
	return base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func (b *boardChannel) isCapabilityValid(name, capability string, viewers []string) bool {
	for _, viewer := range viewers {
		if want := b.capability(name, viewer); want != "" && hmac.Equal([]byte(want), []byte(capability)) {
			return true
		}
	}
	return false
}

// appendLocked logs one entry and sends it to the board's viewers. b.mu held.
func (b *boardChannel) appendLocked(board *boardState, entry boardLogEntry) error {
	entry.Seq, entry.At = board.lastSeq+1, b.web.now().UTC()
	if entry.From == "" {
		entry.From = "agent"
	}
	if entry.Part == "" && entry.ReplyTo > 0 {
		if answered, ok := board.entry(entry.ReplyTo); ok {
			entry.Part = answered.Part
		}
	}
	if err := appendBoardLog(filepath.Join(b.directory, board.name), entry); err != nil {
		return err
	}
	board.remember(entry)
	board.broadcast(entryEvent(entry))
	if entry.Op == "voice" && entry.Segment > 0 {
		b.waitForNextPartLocked(board, entry)
	}
	return nil
}

// waitForNextPartLocked restarts the wait of a part's recording while more
// follows, and ends it at the last part (or the line saying it was cancelled
// or refused). b.mu held.
func (b *boardChannel) waitForNextPartLocked(board *boardState, part boardLogEntry) {
	if part.HasMore && part.Recording != "" {
		// An earlier part that comes again after a later or the last one of its
		// recording changes nothing.
		for _, existing := range board.log {
			if existing.Op == "voice" && existing.Part == part.Part && existing.Recording == part.Recording && (!existing.HasMore || existing.Segment > part.Segment) {
				return
			}
		}
	}
	key, segment := part.Part+" "+part.Recording, part.Segment
	if previous := board.recordings[key]; previous != nil {
		previous.stop()
		segment = max(segment, previous.segment)
		delete(board.recordings, key)
	}
	if part.HasMore {
		recording, number := &boardRecording{part: part.Part, id: part.Recording, from: part.From, segment: segment}, board.record.Number
		over := max(0, b.web.now().Sub(part.At)) // none of the wait for a new part, any of it for one from the log
		recording.stop = b.after(boardVoiceWait-over, func() { b.endRecording(number, key, recording) })
		board.recordings[key] = recording
	}
}

// resumeRecordingsLocked reads a loaded board's log again as it was written, so
// that a recording a restart cut gets its end, unless it has one. b.mu held.
func (b *boardChannel) resumeRecordingsLocked(board *boardState) {
	if board.record.Closed {
		return
	}
	for _, entry := range board.log {
		switch {
		case entry.Op == "voice" && entry.Segment > 0:
			b.waitForNextPartLocked(board, entry)
		case entry.Op == "voice_ended":
			for key, recording := range board.recordings {
				// An older broker's line names no recording.
				if recording.part == entry.Part && recording.segment == entry.Segment && (entry.Recording == "" || recording.id == entry.Recording) {
					recording.stop()
					delete(board.recordings, key)
				}
			}
		}
	}
}

// endRecording sends C3's line ending a recording to the session, then logs
// it; on a board made read-only it only logs it (the route is gone, and the
// session was told the board closed).
func (b *boardChannel) endRecording(number int64, key string, recording *boardRecording) {
	var entry boardLogEntry
	var inbound *c3types.Inbound
	err := b.withBoard(number, func(board *boardState) error {
		if board.recordings[key] != recording {
			return nil // a later part restarted the wait after this timer went off
		}
		delete(board.recordings, key)
		entry = boardLogEntry{Dir: "in", ID: board.nextID(), Op: "voice_ended", Part: recording.part, Segment: recording.segment, Recording: recording.id, From: "C3",
			Text: fmt.Sprintf("Voice note ended after part %d: no further part arrived.", recording.segment)}
		if board.record.Closed {
			return b.appendLocked(board, entry)
		}
		var note string
		note, entry.Told = b.putBackLine(board)
		inbound = &c3types.Inbound{Channel: channel.BoardChannelName, ChatID: number, MessageID: entry.ID, Timestamp: b.web.now(),
			Sender: c3types.Sender{UserID: b.web.operatorID, Username: recording.from}, ConvKind: c3types.ConvKindDM, Kind: c3types.InboundMessage,
			V: c3types.InboundRecordVersion, Text: fmt.Sprintf("[board %s · %s · msg %d] %s", board.name, recording.part, entry.ID, entry.Text) + note}
		return nil
	})
	if host, _ := b.boardHost(); err == nil && inbound != nil && host != nil {
		if host.GateInbound(inbound) != channel.GateInboundAllow {
			err = errors.New("the session's route did not take it")
		} else if durable, ok := host.(channel.DurableEmitter); ok {
			ctx, cancel := withEmitWaitTimeout(context.Background())
			storedCh, submitErr := durable.SubmitDurable(ctx, inbound)
			cancel()
			if submitErr != nil {
				err = submitErr
			} else {
				select {
				case err = <-storedCh:
				case <-host.Done():
					select {
					case err = <-storedCh:
					default:
						err = channel.ErrEmitBusy
					}
				}
			}
		} else if !host.Emit(inbound) {
			err = errors.New("the session's route did not take it")
		}
		if err == nil {
			err = b.withBoard(number, func(board *boardState) error { return b.appendLocked(board, entry) })
			b.refreshWaiting(number)
		}
	}
	if err != nil && !errors.Is(err, errBoardsStopped) {
		b.logf("board: end recording on board %d part %q: %v", number, recording.part, err)
	}
}

func (board *boardState) remember(entry boardLogEntry) {
	if entry.ID > 0 && entry.Op != "edit" && entry.Op != "reaction" {
		ref, ok := board.media[entry.ID] // the index decides, not a has_media an older log line kept
		entry.HasMedia, entry.MediaMIME = ok, ref.MIME
	}
	if entry.Op == "page" {
		if entry.Rev <= board.lastRev { // an older broker gave the number out again; the file is this page's now
			board.versions = slices.DeleteFunc(board.versions, func(version boardVersion) bool { return version.Rev == entry.Rev })
		}
		board.versions, board.lastRev = append(board.versions, board.version(entry)), max(board.lastRev, entry.Rev)
		board.putBack = nil
		if entry.BackTo > 0 {
			board.putBack = &boardPutBack{rev: entry.Rev, backTo: entry.BackTo}
		}
	}
	board.lastSeq = entry.Seq
	board.lastID = max(board.lastID, entry.ID)
	board.log = append(board.log, entry)
	if extra := len(board.log) - channel.BoardLogHistoryEntries; extra > 0 {
		for _, gone := range board.log[:extra] {
			if gone.Op == "pencil" {
				delete(board.answeredPencils, gone.ID) // a crop for an entry gone from the log is refused anyway
			}
		}
		board.log = board.log[extra:]
	}
}

func (board *boardState) nextID() int64 {
	board.lastID++
	return board.lastID
}

// markPencilAnswered notes that a command answers pencil entry id.
func (board *boardState) markPencilAnswered(id int64) {
	if board.answeredPencils == nil {
		board.answeredPencils = make(map[int64]bool)
	}
	board.answeredPencils[id] = true
}

// isPencilAnswered: a command answered pencil entry id, in this run or in the
// log, so the selection's crop can no longer change.
func (board *boardState) isPencilAnswered(id int64) bool {
	if board.answeredPencils[id] {
		return true
	}
	for _, entry := range board.log {
		if entry.Dir == "in" && entry.Ref == id && boardReplyOps[entry.Op] {
			return true
		}
	}
	return false
}

// entry finds the message an id names; edits and reactions carry no new id.
func (board *boardState) entry(id int64) (boardLogEntry, bool) {
	for _, entry := range board.log {
		if id > 0 && entry.ID == id && entry.Op != "edit" {
			return entry, true
		}
	}
	return boardLogEntry{}, false
}

func (board *boardState) statusEvent(isTyping bool) boardEvent {
	var holder any
	if board.holder != nil {
		holder = map[string]string{"cli": board.holder.CLI, "cwd": board.holder.CWD}
	}
	return jsonEvent("status", map[string]any{
		"live": board.holder != nil, "waiting": board.waiting, "closed": board.record.Closed,
		"typing": isTyping, "holder": holder,
	})
}

// entryEvent names a viewer's action "action" and every other entry by op,
// so a voice act's transcript is an "edit" like the session's own edits.
func entryEvent(entry boardLogEntry) boardEvent {
	event := jsonEvent(entry.Op, entry)
	if entry.Dir == "in" && entry.Op != "edit" {
		event.kind = "action"
	}
	event.seq = entry.Seq
	return event
}

func jsonEvent(kind string, payload any) boardEvent {
	data, _ := json.Marshal(payload)
	return boardEvent{kind: kind, data: data}
}

// broadcast never blocks: a stream too slow to take an event is closed and
// catches up by Last-Event-ID. b.mu held.
func (board *boardState) broadcast(event boardEvent) {
	for stream := range board.streams {
		select {
		case stream.events <- event:
		default:
			stream.close()
			delete(board.streams, stream)
		}
	}
}

func (board *boardState) closeStreams(match func(*boardStream) bool) {
	for stream := range board.streams {
		if match(stream) {
			stream.close()
			delete(board.streams, stream)
		}
	}
}

func (stream *boardStream) close() { stream.once.Do(func() { close(stream.done) }) }

// closeViewerStreams ends a signed-out viewer's board streams.
func (b *boardChannel) closeViewerStreams(viewer string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, board := range b.boards {
		board.closeStreams(func(stream *boardStream) bool { return stream.viewer == viewer })
	}
}

func replyToID(replyTo *int64) int64 {
	if replyTo == nil || *replyTo < 0 {
		return 0
	}
	return *replyTo
}
