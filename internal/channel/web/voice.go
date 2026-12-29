package web

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const (
	voiceBodyLimit        = 12 << 20
	voiceTranscodeTimeout = 90 * time.Second
)

var errVoiceDecode = errors.New("could not decode audio")

func (c *Channel) handleVoiceNote(w http.ResponseWriter, r *http.Request) {
	extendVoiceDeadline(w)
	if !c.sameOrigin(r) {
		writeJSONError(w, http.StatusForbidden, "not allowed")
		return
	}
	viewer, status := c.boardViewer(r, true)
	if status != 0 {
		writeJSONError(w, status, "sign in again")
		return
	}
	clientID := strings.TrimSpace(r.Header.Get("X-Client-Id"))
	if clientID == "" {
		writeJSONError(w, http.StatusBadRequest, "missing client id")
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.HasPrefix(strings.ToLower(mediaType), "audio/") {
		writeJSONError(w, http.StatusUnsupportedMediaType, "audio content type required")
		return
	}
	part, badReason := readVoicePart(r.Header)
	if badReason != "" {
		writeJSONError(w, http.StatusBadRequest, "invalid voice part")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, voiceBodyLimit)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "voice note too large")
		} else {
			writeJSONError(w, http.StatusBadRequest, "invalid voice note")
		}
		return
	}
	if part.unsent != "" && len(body) != 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid voice part")
		return
	}

	messageID, status, err := c.acceptVoiceInbound(r.Context(), viewer, clientID, mediaType, part, body)
	switch {
	case errors.Is(err, errClientIDConflict):
		writeJSONError(w, http.StatusConflict, err.Error())
		return
	case errors.Is(err, errVoiceDecode):
		writeJSONError(w, http.StatusUnprocessableEntity, errVoiceDecode.Error())
		return
	case errors.Is(err, context.DeadlineExceeded):
		if c.host != nil {
			c.host.Logf("web: voice-note transcode timed out: %v", err)
		}
		w.Header().Set("Retry-After", "2")
		writeJSONError(w, http.StatusServiceUnavailable, "voice upload timed out")
		return
	case err != nil:
		if c.host != nil {
			c.host.Logf("web: voice-note storage failed: %v", err)
		}
		writeJSONError(w, http.StatusInternalServerError, "voice upload unavailable")
		return
	case status == http.StatusForbidden:
		writeJSONError(w, status, "not allowed")
		return
	}
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "2")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "{\"message_id\":%d}\n", messageID)
}

// extendVoiceDeadline gives a voice upload time to arrive, be transcoded, and
// wait up to emitWaitTimeout for durable storage with headroom to write 503.
func extendVoiceDeadline(w http.ResponseWriter) {
	deadline := time.Now().Add(voiceTranscodeTimeout + emitWaitTimeout + 5*time.Second)
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
}

// voicePart is a web chat voice note's place in a longer recording: its
// number (1, 2, …; 0 for a note that is the whole recording), whether more
// follows, and for a part whose audio never reached C3 why (unsent).
type voicePart struct {
	segment int
	hasMore bool
	unsent  string
}

// readVoicePart reads a voice note's place in a longer recording from the
// headers a board voice act uses (parseVoiceAct): X-Voice-Segment (1, 2, …)
// with X-Voice-More: 1 on all but the last, and X-Voice-Unsent (cancelled: the
// last part; refused: any) for a part whose audio never reached C3. On failure
// it returns the refusal reason code.
func readVoicePart(header http.Header) (voicePart, string) {
	var part voicePart
	if segment := header.Get("X-Voice-Segment"); segment != "" {
		number, err := strconv.Atoi(segment)
		if err != nil || number < 1 || number > boardVoiceMaxSegment || strconv.Itoa(number) != segment {
			return voicePart{}, "bad_segment"
		}
		part.segment = number
	}
	switch more := header.Get("X-Voice-More"); {
	case more == "1" && part.segment > 0:
		part.hasMore = true
	case more != "":
		return voicePart{}, "bad_more"
	}
	part.unsent = header.Get("X-Voice-Unsent")
	isUnsentValid := part.unsent == "" || part.segment > 0 &&
		(part.unsent == voiceUnsentRefused || part.unsent == voiceUnsentCancelled && !part.hasMore)
	if !isUnsentValid {
		return voicePart{}, "bad_unsent"
	}
	return part, ""
}

// line is what the session reads for a part before its transcript, as a
// board says it: "Voice note (part 2; more follows):", or that the part was
// not sent. A whole note has none.
func (part voicePart) line() string {
	if part.segment == 0 {
		return ""
	}
	return voiceLine(boardAct{Segment: part.segment, HasMore: part.hasMore, Unsent: part.unsent})
}

// fields are the part's own fields, which a retry of its client id must repeat
// with the audio; a whole note has none, as its persisted records hash only
// the audio.
func (part voicePart) fields() string {
	if part.segment == 0 {
		return ""
	}
	return fmt.Sprintf("voice segment=%d more=%t", part.segment, part.hasMore)
}

// acceptVoiceInbound takes a web chat voice note: its audio, transcribed by
// the broker under the part's line, or for a part that never reached C3 the
// line saying so, so the session sees every part of a recording.
func (c *Channel) acceptVoiceInbound(ctx context.Context, viewer boardViewer, clientID, mediaType string, part voicePart, body []byte) (int64, int, error) {
	key := clientMessageKey{sessionID: viewer.id, clientID: clientID}
	route := c.webChatInbound()
	route.echo = func(inbound *c3types.Inbound, _ string) { c.echoOwnVoice(inbound, clientID, 0, part) }
	if part.unsent != "" {
		return c.acceptInbound(ctx, route, key, viewer.sender, part.line())
	}
	if line := part.line(); line != "" {
		route.line = func(inbound *c3types.Inbound) { inbound.Text = line }
	}
	return c.acceptVoice(ctx, route, key, viewer.sender, mediaType, part.fields(), body, func(inbound *c3types.Inbound, duration float64) {
		c.echoOwnVoice(inbound, clientID, duration, part)
	})
}

// echoOwnVoice is the web chat's row for a voice note the operator sent, with
// its place in a longer recording.
func (c *Channel) echoOwnVoice(inbound *c3types.Inbound, clientID string, duration float64, part voicePart) {
	voice := true
	c.publish(streamEvent{kind: "own", payload: streamPayload{
		MessageID: inbound.MessageID, ClientID: clientID, Timestamp: streamTimestamp(inbound.Timestamp),
		Voice: &voice, DurationSeconds: duration, Text: c3types.WithTestInjectionMarker(inbound, ""),
		Segment: part.segment, HasMore: part.hasMore, Unsent: part.unsent,
	}})
}

// acceptVoice is acceptInbound for a voice note: it stores and transcodes the
// audio once per client id, emits it as a voice attachment on the route, and
// gives the sender's copy to echo with the note's duration. A client id names
// the audio together with fields, the note's own fields ("" in the web chat).
func (c *Channel) acceptVoice(ctx context.Context, route inboundRoute, key clientMessageKey, sender c3types.Sender, mediaType, fields string, body []byte, echo func(inbound *c3types.Inbound, duration float64)) (int64, int, error) {
	now := c.now()
	attempt := c.beginClientMessage(route.records, key, "voice", voiceHash(fields, body), now, route.nextID)
	if !attempt.owner {
		if attempt.pruned {
			route.persist("stale client-message pruning")
		}
		if attempt.pending != nil {
			emitCtx, cancel := withEmitWaitTimeout(ctx)
			defer cancel()
			return c.waitPending(emitCtx, attempt.messageID, attempt.pending)
		}
		return attempt.messageID, attempt.status, attempt.err
	}
	record, p := attempt.record, attempt.pending

	record.mu.Lock()
	voiceFileID, voiceSize := record.voiceFileID, record.voiceSize
	record.mu.Unlock()
	if voiceFileID == "" {
		fileID, size, duration, err := c.storeVoice(ctx, mediaType, body)
		if err != nil {
			pendingErr := err
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				pendingErr = channel.ErrEmitBusy
			}
			c.finishFailed(route, record, p, pendingErr)
			return record.messageID, 0, err
		}
		record.mu.Lock()
		record.voiceFileID = fileID
		record.voiceSize = size
		record.voiceDuration = duration
		record.mu.Unlock()
		voiceFileID, voiceSize = fileID, size
	}
	if route.checkOpen != nil {
		if err := route.checkOpen(); err != nil {
			record.mu.Lock()
			c.dropVoiceFile(record)
			record.mu.Unlock()
			c.finishFailed(route, record, p, err)
			return record.messageID, 0, err
		}
	}
	inbound := &c3types.Inbound{
		Channel: route.channel, ChatID: route.chatID, MessageID: record.messageID,
		Sender: sender, Timestamp: now, ConvKind: c3types.ConvKindDM,
		Kind: c3types.InboundMessage, V: c3types.InboundRecordVersion,
		Attachments: []c3types.Attachment{{
			Kind: "voice", FileID: voiceFileID, MIME: "audio/ogg", Size: voiceSize,
		}},
	}
	if route.line != nil {
		route.line(inbound)
	}
	switch route.host.GateInbound(inbound) {
	case channel.GateInboundAllow:
		return c.submitAndWait(ctx, route, key, record, p, attempt.pruned, inbound, func(in *c3types.Inbound, duration float64) {
			echo(in, duration)
			c.pruneVoiceFiles()
		})
	default:
		record.mu.Lock()
		c.dropVoiceFile(record)
		record.mu.Unlock()
		c.finishForbidden(route, key, record, p, attempt.pruned)
		return record.messageID, http.StatusForbidden, nil
	}
}

// voiceHash names a voice note for its client id: the audio, and the note's
// own fields when it has any (a board part's place in its recording).
func voiceHash(fields string, body []byte) [32]byte {
	if fields == "" {
		return sha256.Sum256(body) // the web chat's persisted records hold this
	}
	digest := sha256.New()
	digest.Write([]byte(fields))
	digest.Write([]byte{0})
	digest.Write(body)
	var hash [32]byte
	copy(hash[:], digest.Sum(nil))
	return hash
}

// dropVoiceFile deletes a record's stored recording, which no message carries.
// Never deletes audio once the voice note has been handed to the broker worker,
// because a stored queue row may reference it. Caller holds record.mu.
func (c *Channel) dropVoiceFile(record *clientMessage) {
	if record.voiceSubmitted {
		return
	}
	if path, _ := c.localAudioPath(record.voiceFileID, false); path != "" {
		_ = os.Remove(path)
	}
	record.voiceFileID, record.voiceSize, record.voiceDuration = "", 0, 0
}

func (c *Channel) storeVoice(parent context.Context, mediaType string, body []byte) (string, int64, float64, error) {
	directory, err := c.ensureVoiceDirectory()
	if err != nil {
		return "", 0, 0, err
	}
	fileID, err := randomHexID()
	if err != nil {
		return "", 0, 0, err
	}
	inputPath := filepath.Join(directory, fileID+voiceExtension(mediaType))
	outputPath := filepath.Join(directory, fileID+".oga")
	file, err := os.OpenFile(inputPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return "", 0, 0, err
	}
	if _, err = file.Write(body); err == nil {
		err = file.Sync()
	}
	closeErr := file.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		_ = os.Remove(inputPath)
		return "", 0, 0, err
	}

	ctx, cancel := context.WithTimeout(parent, voiceTranscodeTimeout)
	defer cancel()
	command := exec.CommandContext(ctx, "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
		"-i", inputPath, "-vn", "-ac", "1", "-ar", "48000", "-c:a", "libopus",
		"-b:a", "32k", "-f", "ogg", outputPath)
	if output, runErr := command.CombinedOutput(); runErr != nil {
		_ = os.Remove(inputPath)
		_ = os.Remove(outputPath)
		if c.host != nil {
			c.host.Logf("web: ffmpeg rejected voice note: %v (%s)", runErr, strings.TrimSpace(string(output)))
		}
		var exitErr *exec.ExitError
		if ctx.Err() == nil && errors.As(runErr, &exitErr) && exitErr.Exited() && !isDiskFullOutput(output) {
			return "", 0, 0, errVoiceDecode
		}
		if ctx.Err() != nil {
			return "", 0, 0, fmt.Errorf("ffmpeg transcode: %w", ctx.Err())
		}
		return "", 0, 0, fmt.Errorf("ffmpeg transcode: %w", runErr)
	}
	if err := os.Chmod(outputPath, 0o600); err != nil {
		_ = os.Remove(inputPath)
		_ = os.Remove(outputPath)
		return "", 0, 0, err
	}
	if err := os.Remove(inputPath); err != nil {
		_ = os.Remove(outputPath)
		return "", 0, 0, err
	}
	info, err := os.Stat(outputPath)
	if err != nil {
		_ = os.Remove(outputPath)
		return "", 0, 0, err
	}
	return fileID, info.Size(), probeVoiceDuration(outputPath), nil
}

func isDiskFullOutput(output []byte) bool {
	text := strings.ToLower(string(output))
	return strings.Contains(text, "no space left on device") || strings.Contains(text, "disk quota exceeded")
}

func voiceExtension(mediaType string) string {
	switch strings.ToLower(mediaType) {
	case "audio/webm":
		return ".webm"
	case "audio/mp4", "audio/aac", "audio/x-m4a":
		return ".mp4"
	case "audio/ogg", "audio/opus":
		return ".ogg"
	case "audio/mpeg", "audio/mp3":
		return ".mpeg"
	case "audio/wav", "audio/wave", "audio/x-wav":
		return ".wav"
	default:
		return ".bin"
	}
}

func probeVoiceDuration(path string) float64 {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	output, err := exec.CommandContext(ctx, "ffprobe", "-v", "error", "-show_entries",
		"format=duration", "-of", "csv=p=0", path).Output()
	if err != nil {
		return 0
	}
	duration, err := strconv.ParseFloat(strings.TrimSpace(string(output)), 64)
	if err != nil || duration < 0 {
		return 0
	}
	return duration
}

func randomHexID() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(value[:]), nil
}

func (c *Channel) ensureVoiceDirectory() (string, error) { return c.ensurePrivateDirectory("voice") }

// LocalAudioPath resolves only retained OGG files minted by this channel.
func (c *Channel) LocalAudioPath(fileID string) (string, error) {
	return c.localAudioPath(fileID, true)
}

func (c *Channel) localAudioPath(fileID string, requireFile bool) (string, error) {
	return c.mintedFilePath("voice", fileID, ".oga", requireFile)
}

func (c *Channel) pruneVoiceFiles() { c.pruneStateFilesAsync("voice", ".oga") }

var _ channel.VoiceStatusSender = (*Channel)(nil)

// SendReadback replaces the optimistic own voice row with its transcript.
func (c *Channel) SendReadback(args c3types.ReadbackArgs) (int64, error) {
	if err := c.checkDestination(Name, args.ChatID, args.TopicID); err != nil {
		return 0, err
	}
	if args.ReplyTo == nil || *args.ReplyTo <= 0 {
		return 0, errors.New("web: readback requires a positive source message id")
	}
	voice := true
	c.publish(streamEvent{kind: "edit", payload: streamPayload{
		MessageID: *args.ReplyTo, Text: args.Transcript, Voice: &voice, VoiceStatus: c3types.VoiceStatusHeard,
	}})
	return *args.ReplyTo, nil
}

// SendVoiceStatus shows C3's notice about a voice note (no speech heard,
// couldn't transcribe, still transcribing) on the note's own row. Only the
// broker calls it: a session's reply goes through SendReply, which never
// edits a voice note.
func (c *Channel) SendVoiceStatus(args c3types.VoiceStatusArgs) error {
	if err := c.checkDestination(Name, args.ChatID, args.TopicID); err != nil {
		return err
	}
	text := voiceStatusText(args.Status, args.Text)
	if args.MessageID <= 0 || strings.TrimSpace(text) == "" {
		return fmt.Errorf("web: no voice status %q for message %d", args.Status, args.MessageID)
	}
	voice := true
	c.publish(streamEvent{kind: "edit", payload: streamPayload{
		MessageID: args.MessageID, Text: text, Voice: &voice, VoiceStatus: args.Status,
	}})
	return nil
}
