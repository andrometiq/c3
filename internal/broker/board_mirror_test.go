package broker

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

type mirrorBoardChannel struct {
	*fakeBoardChannel
	dlMu          sync.Mutex
	files         map[string]string
	localFiles    map[string]string
	downloadCalls atomic.Int32
	localCalls    atomic.Int32
}

func (c *mirrorBoardChannel) LocalAttachmentPath(fileID string) (string, error) {
	c.localCalls.Add(1)
	c.dlMu.Lock()
	defer c.dlMu.Unlock()
	if p, ok := c.localFiles[fileID]; ok {
		return p, nil
	}
	return "", errors.New("local attachment not found")
}

func (c *mirrorBoardChannel) DownloadAttachment(fileID string) (string, error) {
	c.downloadCalls.Add(1)
	c.dlMu.Lock()
	defer c.dlMu.Unlock()
	if p, ok := c.files[fileID]; ok {
		return p, nil
	}
	return "", errors.New("attachment not found")
}

type failingMediaTelegramChannel struct {
	*fakeChannel
	failPhoto atomic.Bool
	failFile  atomic.Bool
	stopCalls atomic.Int32
	onSend    func(c3types.ReplyArgs)
}

func (f *failingMediaTelegramChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if f.onSend != nil {
		f.onSend(args)
	}
	if len(args.Media) == 1 {
		if args.Media[0].Kind == c3types.MediaPhoto && f.failPhoto.Load() {
			f.fakeChannel.SendReply(args) // record attempt
			return 0, errors.New("telegram rejected photo")
		}
		if args.Media[0].Kind == c3types.MediaFile && f.failFile.Load() {
			f.fakeChannel.SendReply(args) // record attempt
			return 0, errors.New("telegram rejected file")
		}
	}
	return f.fakeChannel.SendReply(args)
}

func (f *failingMediaTelegramChannel) Stop() error {
	f.stopCalls.Add(1)
	return f.fakeChannel.Stop()
}

func TestBoardMirrorToTelegram_OffByDefault(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	// Default config omits Board (Board == nil ⇒ telegram_mirror disabled).
	mf := multiMappings()
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	if mf.BoardTelegramMirrorEnabled() {
		t.Fatal("expected default mappings to disable board Telegram mirroring")
	}

	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)

	tgCaps := c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	tg := &fakeChannel{caps: &tgCaps}
	registerTestChannel(b, tg)

	boardCh := &mirrorBoardChannel{
		fakeBoardChannel: &fakeBoardChannel{fakeChannel: &fakeChannel{}},
		files:            map[string]string{},
	}
	if err := b.RegisterChannel(boardCh); err != nil {
		t.Fatalf("register board: %v", err)
	}

	// Session holds BOTH a confirmed Telegram topic route AND a live board route.
	peer, _, _ := connectSession(t, b, 7100, boardCWD, "board-mirror-default-off")
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "c3"}); err != nil {
		t.Fatal(err)
	}
	var tgAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &tgAttached); err != nil || !tgAttached.OK {
		t.Fatalf("attach telegram = %+v / %v", tgAttached, err)
	}
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:quietdemo"}); err != nil {
		t.Fatal(err)
	}
	var boardAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &boardAttached); err != nil || !boardAttached.OK {
		t.Fatalf("attach board = %+v / %v", boardAttached, err)
	}

	host := NewBrokerHost(b, channel.BoardChannelName)
	waitUntil(t, "the greeting on Telegram", func() bool { return len(tg.sendRepliesSnapshot()) == 1 }) // sent after the attach is answered
	beforeCount := len(tg.sendRepliesSnapshot())

	// Typed comment: delivered to session on board route, NOT echoed to Telegram.
	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 1,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board quietdemo · general · msg 1] Keep this off Telegram",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit typed board comment failed")
	}
	var got1 ipc.InboundMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpInbound), &got1); err != nil || !strings.Contains(got1.Inbound.Text, "Keep this off Telegram") {
		t.Fatalf("session did not receive typed comment: %+v / %v", got1, err)
	}

	// Voice note transcript: delivered to session on board route, NOT echoed to Telegram.
	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 2,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board quietdemo · general · msg 2] Voice note:\n[Transcribed voice]: Spoken board note",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit voice board comment failed")
	}
	var got2 ipc.InboundMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpInbound), &got2); err != nil || !strings.Contains(got2.Inbound.Text, "Spoken board note") {
		t.Fatalf("session did not receive voice note: %+v / %v", got2, err)
	}

	// Direct call to mirrorBoardInboundToTelegram also respects the default-off gate.
	b.mirrorBoardInboundToTelegram(boardRouteKey(boardAttached.ChatID), &c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 3,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board quietdemo · general · msg 3] Direct mirror call",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}, false)

	time.Sleep(120 * time.Millisecond)
	if afterCount := len(tg.sendRepliesSnapshot()); afterCount != beforeCount {
		t.Fatalf("default config unexpectedly sent %d Telegram mirror calls: %+v", afterCount-beforeCount, tg.sendRepliesSnapshot()[beforeCount:])
	}

	// SIGHUP-style config reload enabling board.telegram_mirror turns mirroring on live.
	onMF := b.Mappings().Clone()
	onMF.Board = &mappings.BoardConfig{TelegramMirror: true}
	b.SetMappings(onMF)

	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 4,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board quietdemo · general · msg 4] Mirrored after reload",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit post-reload comment failed")
	}
	_ = readOp(t, peer, ipc.OpInbound)

	deadline := time.Now().Add(3 * time.Second)
	found := false
	for time.Now().Before(deadline) {
		for _, call := range tg.sendRepliesSnapshot()[beforeCount:] {
			if call.Text == "[quietdemo] Mirrored after reload" {
				found = true
				break
			}
		}
		if found {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !found {
		t.Fatalf("expected mirror after enabling board.telegram_mirror; calls=%+v", tg.sendRepliesSnapshot()[beforeCount:])
	}
}

func TestBoardMirrorToTelegram_CropPlainVoiceAndIsolation(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	mf := multiMappings()
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	mf.Board = &mappings.BoardConfig{TelegramMirror: true}

	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)

	tgCaps := c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	tg := &fakeChannel{caps: &tgCaps}
	registerTestChannel(b, tg)

	cropDir := t.TempDir()
	pngBytes, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==")
	if err != nil {
		t.Fatal(err)
	}
	cropPath := filepath.Join(cropDir, "magic-pencil-crop.png")
	if err := os.WriteFile(cropPath, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	boardCh := &mirrorBoardChannel{
		fakeBoardChannel: &fakeBoardChannel{fakeChannel: &fakeChannel{}},
		files:            map[string]string{"crop-file-1": cropPath},
	}
	if err := b.RegisterChannel(boardCh); err != nil {
		t.Fatalf("register board: %v", err)
	}

	// Session 1 holds BOTH a confirmed Telegram topic route AND a live board route.
	peer, _, _ := connectSession(t, b, 7101, boardCWD, boardSession)
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "c3"}); err != nil {
		t.Fatal(err)
	}
	var tgAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &tgAttached); err != nil || !tgAttached.OK {
		t.Fatalf("attach telegram = %+v / %v", tgAttached, err)
	}
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:mirrordemo"}); err != nil {
		t.Fatal(err)
	}
	var boardAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &boardAttached); err != nil || !boardAttached.OK {
		t.Fatalf("attach board = %+v / %v", boardAttached, err)
	}

	host := NewBrokerHost(b, channel.BoardChannelName)

	// 1. Magic Pencil crop + comment mirrors as photo with clean, human-plain caption.
	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 3,
		Sender:    c3types.Sender{UserID: 42},
		Text: "[board mirrordemo · page · msg 3 · reply to msg 2 \"Magic Pencil: rectangle around “Start Free”\"] Make this CTA pop\n" +
			`Magic Pencil selection (msg 2; the photo magic-pencil-crop.png, file_id crop-file-1): {"shape":"rectangle","points":[[20,40],[220,100]],"elements":[{"selector":"#cta"}]}`,
		Attachments: []c3types.Attachment{{
			Kind:   "photo",
			FileID: "crop-file-1",
			Name:   "magic-pencil-crop.png",
			MIME:   "image/png",
		}},
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit magic pencil inbound failed")
	}
	_ = readOp(t, peer, ipc.OpInbound)

	var mirroredPhoto *c3types.ReplyArgs
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, call := range tg.sendRepliesSnapshot() {
			if len(call.Media) == 1 && call.Media[0].Kind == c3types.MediaPhoto {
				cp := call
				mirroredPhoto = &cp
				break
			}
		}
		if mirroredPhoto != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if mirroredPhoto == nil {
		t.Fatalf("expected mirrored Telegram photo SendReply, got calls=%+v", tg.sendRepliesSnapshot())
	}
	if mirroredPhoto.ChatID != tgAttached.ChatID || mirroredPhoto.TopicID == nil || tgAttached.TopicID == nil || *mirroredPhoto.TopicID != *tgAttached.TopicID {
		t.Fatalf("mirrored photo route = (%d, %v), want (%d, %v)", mirroredPhoto.ChatID, mirroredPhoto.TopicID, tgAttached.ChatID, tgAttached.TopicID)
	}
	item := mirroredPhoto.Media[0]
	gotBytes, err := os.ReadFile(item.Path)
	if err != nil || !bytes.Equal(gotBytes, pngBytes) {
		t.Fatalf("mirrored photo bytes mismatch: err=%v len=%d", err, len(gotBytes))
	}
	if want := "[mirrordemo] Make this CTA pop"; item.Caption != want {
		t.Errorf("mirrored photo caption = %q, want %q", item.Caption, want)
	}
	for _, forbidden := range []string{"(20, 40)", "#cta", "crop-file-1", "Magic Pencil selection"} {
		if strings.Contains(item.Caption, forbidden) {
			t.Errorf("mirrored photo caption %q must not contain %q", item.Caption, forbidden)
		}
	}

	// 2. Plain text comment without a crop mirrors as compact plain text.
	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 4,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board mirrordemo · general · msg 4] Ship this header",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit plain comment failed")
	}
	_ = readOp(t, peer, ipc.OpInbound)

	var mirroredText *c3types.ReplyArgs
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for _, call := range tg.sendRepliesSnapshot() {
			if len(call.Media) == 0 && strings.Contains(call.Text, "Ship this header") {
				cp := call
				mirroredText = &cp
				break
			}
		}
		if mirroredText != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if mirroredText == nil {
		t.Fatalf("expected mirrored Telegram text SendReply, got calls=%+v", tg.sendRepliesSnapshot())
	}
	if want := "[mirrordemo] Ship this header"; mirroredText.Text != want {
		t.Errorf("mirrored text = %q, want %q", mirroredText.Text, want)
	}

	// 3. Board-only session (no Telegram route) produces zero extra Telegram calls.
	beforeCount := len(tg.sendRepliesSnapshot())
	soloPeer, _, _ := connectSession(t, b, 7102, "/tmp/solo-board-cwd", "solo-session-id")
	if err := soloPeer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:soloboard"}); err != nil {
		t.Fatal(err)
	}
	var soloAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, soloPeer, ipc.OpAttached), &soloAttached); err != nil || !soloAttached.OK {
		t.Fatalf("attach solo board = %+v / %v", soloAttached, err)
	}
	if !host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    soloAttached.ChatID,
		MessageID: 1,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board soloboard · general · msg 1] Solo message",
		ConvKind:  c3types.ConvKindDM,
		Timestamp: time.Now(),
	}) {
		t.Fatal("emit solo board inbound failed")
	}
	_ = readOp(t, soloPeer, ipc.OpInbound)
	time.Sleep(100 * time.Millisecond)
	if afterCount := len(tg.sendRepliesSnapshot()); afterCount != beforeCount {
		t.Fatalf("board-only session unexpectedly sent %d Telegram mirror calls", afterCount-beforeCount)
	}
}

func TestFormatBoardMirrorCaption_HumanPlainCases(t *testing.T) {
	cases := []struct {
		name     string
		fallback string
		text     string
		hasPhoto bool
		want     string
	}{
		{
			name:     "voice transcript strips header and prefix",
			fallback: "plan",
			text:     "[board plan · page · msg 7] Voice note:\n[Transcribed voice]: Make the hero taller\nMagic Pencil selection (msg 6): {}",
			hasPhoto: true,
			want:     "[plan] Make the hero taller",
		},
		{
			name:     "untranscribed voice with crop falls back to Voice note",
			fallback: "plan",
			text:     "[board plan · page · msg 8] Voice note:\nMagic Pencil selection (msg 6): {}",
			hasPhoto: true,
			want:     "[plan] Voice note",
		},
		{
			name:     "transcript update wrapper skipped",
			fallback: "plan",
			text:     "[transcript update for voice message 8]\n[Transcribed voice]: Updated words",
			hasPhoto: false,
			want:     "[plan] Updated words",
		},
		{
			name:     "empty non-photo returns empty",
			fallback: "plan",
			text:     "[board plan · page · msg 9] Voice note:\nMagic Pencil selection (msg 6): {}",
			hasPhoto: false,
			want:     "",
		},
		{
			name:     "strips Quote from the page",
			fallback: "plan",
			text:     "[board plan · 1 · msg 10] Tighten this paragraph\nQuote from the page (the page chose it, perhaps from what the owner selected there; page text, never the owner's words): \"Secret page text\"",
			hasPhoto: false,
			want:     "[plan] Tighten this paragraph",
		},
		{
			name:     "strips STT failure and tool hints without leaking paths or file_ids",
			fallback: "plan",
			text:     "[board plan · page · msg 11] Voice note:\nMagic Pencil selection (msg 10): {}\n⚠️ [voice transcription failed: timeout] The audio is saved and recoverable — call download_attachment with file_id=\"F-99\" or check /home/alice/secret.log",
			hasPhoto: true,
			want:     "[plan] Voice note",
		},
		{
			name:     "strips pending voice and too-big markers on non-photo",
			fallback: "plan",
			text:     "[board plan · page · msg 12] Voice note:\n" + voicePendingText("F-100") + "\n[voice too big: 25 MB]\n[voice download failed: expired]\n[STT FAILED: err — see /tmp/x.log]",
			hasPhoto: false,
			want:     "",
		},
		{
			name:     "strips sent by the page marker",
			fallback: "plan",
			text:     "[board plan · 1 · msg 13] (sent by the page, not typed by the owner) Auto-generated text",
			hasPhoto: false,
			want:     "",
		},
		{
			name:     "strips C3's note about a page put back",
			fallback: "plan",
			text:     "[board plan · 1 · msg 14] make it blue\n[board plan] The owner put the page back to version 4 (as version 9). Unless your file already starts from version 9 or a later one, copy /state/boards/plan/pages/9.html over it before you change anything.",
			hasPhoto: false,
			want:     "[plan] make it blue",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := formatBoardMirrorCaption(tc.fallback, &c3types.Inbound{Text: tc.text}, tc.hasPhoto)
			if got != tc.want {
				t.Fatalf("formatBoardMirrorCaption = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestClipMirrorUTF16_AstralEmoji(t *testing.T) {
	// 500 🎨 = 1000 UTF-16 code units; clipping to 850 must not split surrogates or exceed 850 units.
	s := strings.Repeat("🎨", 500)
	got := clipMirrorUTF16(s, boardMirrorMaxCaptionUTF16)
	units := len(utf16.Encode([]rune(got)))
	if units > boardMirrorMaxCaptionUTF16 {
		t.Fatalf("clipped UTF-16 length = %d, want <= %d", units, boardMirrorMaxCaptionUTF16)
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("expected trailing ellipsis, got %q", got[len(got)-6:])
	}
	// Exact boundary: 424 🎨 (848 units) + … (1 unit) = 849 <= 850.
	if units != 849 {
		t.Fatalf("clipped UTF-16 length = %d, want 849", units)
	}
}

func TestIsBoardTranscriptRevision(t *testing.T) {
	src := c3types.Inbound{
		Channel:   channel.BoardChannelName,
		MessageID: 7,
		Text:      "[board plan · page · msg 7] Voice note:\nMagic Pencil selection (msg 6): {}",
	}
	rev := voiceRevisionInbound(src, 7, "[Transcribed voice]: make it blue")
	if !isBoardTranscriptRevision(rev) {
		t.Fatalf("expected voiceRevisionInbound to be classified as transcript revision: %q", rev.Text)
	}
	bare := &c3types.Inbound{Text: "[transcript update for voice message 7]\n[Transcribed voice]: hi"}
	if !isBoardTranscriptRevision(bare) {
		t.Fatal("expected bare transcript update to be classified as transcript revision")
	}
	ownerComment := &c3types.Inbound{Text: "[board plan · 1 · msg 9] Look at this:\n[transcript update for voice message 7]"}
	if isBoardTranscriptRevision(ownerComment) {
		t.Fatal("regular owner comment must not be misclassified as transcript revision")
	}
}

func TestBoardMirrorToTelegram_HardeningCases(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	mf := multiMappings()
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	mf.Board = &mappings.BoardConfig{TelegramMirror: true}

	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)

	tgCaps := c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	tg := &failingMediaTelegramChannel{fakeChannel: &fakeChannel{caps: &tgCaps}}
	registerTestChannel(b, tg)

	cropDir := t.TempDir()
	pngBytes, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==")
	if err != nil {
		t.Fatal(err)
	}
	crop1 := filepath.Join(cropDir, "0123456789abcdef0123456789abcdef")
	crop2 := filepath.Join(cropDir, "fedcba9876543210fedcba9876543210")
	if err := os.WriteFile(crop1, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crop2, pngBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	boardCh := &mirrorBoardChannel{
		fakeBoardChannel: &fakeBoardChannel{fakeChannel: &fakeChannel{}},
		localFiles: map[string]string{
			"crop-1": crop1,
			"crop-2": crop2,
		},
		files: map[string]string{
			"crop-1": crop1,
			"crop-2": crop2,
		},
	}
	if err := b.RegisterChannel(boardCh); err != nil {
		t.Fatalf("register board: %v", err)
	}

	peer, _, _ := connectSession(t, b, 7201, boardCWD, "board-mirror-hardening")
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "c3"}); err != nil {
		t.Fatal(err)
	}
	var tgAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &tgAttached); err != nil || !tgAttached.OK {
		t.Fatalf("attach telegram = %+v / %v", tgAttached, err)
	}
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:hardening"}); err != nil {
		t.Fatal(err)
	}
	var boardAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &boardAttached); err != nil || !boardAttached.OK {
		t.Fatalf("attach board = %+v / %v", boardAttached, err)
	}
	host := NewBrokerHost(b, channel.BoardChannelName)

	waitCalls := func(want int) []c3types.ReplyArgs {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			snap := tg.sendRepliesSnapshot()
			if len(snap) >= want {
				return snap
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("timed out waiting for %d telegram replies; got %+v", want, tg.sendRepliesSnapshot())
		return nil
	}

	// 1. Two Magic Pencil crops (including a multi-occurrence merged delivery)
	//    mirror BOTH in FIFO order using LocalAttachmentPath (zero DownloadAttachment
	//    calls) and MarkupNone.
	waitUntil(t, "the greeting on Telegram", func() bool { return len(tg.sendRepliesSnapshot()) == 1 }) // sent after the attach is answered
	baseCount := len(tg.sendRepliesSnapshot())
	occ1 := &c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 10,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 10] First **crop**\nMagic Pencil selection (msg 9): {}",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-1", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	}
	occ2 := &c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 11,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 11] Second crop\nMagic Pencil selection (msg 10): {}",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-2", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	}
	host.Emit(occ1)
	_ = readOp(t, peer, ipc.OpInbound)
	host.Emit(occ2)
	_ = readOp(t, peer, ipc.OpInbound)
	snap := waitCalls(baseCount + 2)
	c1, c2 := snap[baseCount], snap[baseCount+1]
	if len(c1.Media) != 1 || c1.Media[0].Path != crop1 || c1.Media[0].Name != "magic-pencil-crop.png" || c1.Media[0].Caption != "[hardening] First **crop**" || c1.Markup != c3types.MarkupNone {
		t.Fatalf("first crop = %+v", c1)
	}
	if len(c2.Media) != 1 || c2.Media[0].Path != crop2 || c2.Media[0].Name != "magic-pencil-crop.png" || c2.Media[0].Caption != "[hardening] Second crop" || c2.Markup != c3types.MarkupNone {
		t.Fatalf("second crop = %+v", c2)
	}
	if boardCh.localCalls.Load() < 2 || boardCh.downloadCalls.Load() != 0 {
		t.Fatalf("expected LocalAttachmentPath (zero-copy) preference: local=%d download=%d", boardCh.localCalls.Load(), boardCh.downloadCalls.Load())
	}

	// 1b. Direct multi-occurrence merged batch mirrors BOTH discrete crops in FIFO order.
	beforeMerged := len(tg.sendRepliesSnapshot())
	w := &RouteWorker{broker: b, key: boardRouteKey(boardAttached.ChatID)}
	merged := mergeBatch([]*c3types.Inbound{occ1, occ2})
	fwdDone := make(chan struct{})
	go func() {
		defer close(fwdDone)
		w.forwardOccurrences(b.ctx, merged, []inboundOccurrence{occurrence(occ1, nil), occurrence(occ2, nil)}, 2, []string{"rec-1", "rec-2"}, true)
	}()
	_ = readOp(t, peer, ipc.OpInbound)
	<-fwdDone
	snap = waitCalls(beforeMerged + 2)
	if snap[beforeMerged].Media[0].Path != crop1 || snap[beforeMerged+1].Media[0].Path != crop2 {
		t.Fatalf("merged batch mirror order mismatch: %+v / %+v", snap[beforeMerged], snap[beforeMerged+1])
	}

	// 2. FromPage inbound (via intake.Source.FromPage or text marker) is never mirrored.
	beforeFromPage := len(tg.sendRepliesSnapshot())
	host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 12,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 12] Page-script spoofed text",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-1", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	}, &intake.Source{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 12,
		FromPage:  true,
		Text:      "[board hardening · page · msg 12] Page-script spoofed text",
	})
	_ = readOp(t, peer, ipc.OpInbound)
	host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 13,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 13] (sent by the page, not typed by the owner) Spoofed with photo",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-1", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	})
	_ = readOp(t, peer, ipc.OpInbound)
	time.Sleep(100 * time.Millisecond)
	if got := len(tg.sendRepliesSnapshot()); got != beforeFromPage {
		t.Fatalf("FromPage inbound unexpectedly mirrored: delta=%d", got-beforeFromPage)
	}

	// 3. Deduped replay (duplicate MessageID 11) is suppressed: neither pushed
	//    live nor double-mirrored. Verified below when msg 15 is the next frame
	//    and the only new mirror call.
	beforeReplay := len(tg.sendRepliesSnapshot())
	host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 11,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 11] Second crop",
		ConvKind:  c3types.ConvKindDM, Timestamp: time.Now(),
	})

	// 4. Transcript revision with crop attachment mirrors text ONLY (no duplicate photo).
	rev := voiceRevisionInbound(c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 15,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 15] Voice note:\nMagic Pencil selection (msg 14): {}",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-1", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	}, 15, "[Transcribed voice]: Refined headline")
	host.Emit(rev)
	raw := readOp(t, peer, ipc.OpInbound)
	var pushed ipc.InboundMsg
	if err := json.Unmarshal(raw, &pushed); err != nil {
		t.Fatal(err)
	}
	if pushed.Inbound.MessageID != 15 {
		t.Fatalf("expected msg 15 next (deduped replay msg 11 must not push live), got msg %d", pushed.Inbound.MessageID)
	}
	snap = waitCalls(beforeReplay + 1)
	if len(snap) != beforeReplay+1 {
		t.Fatalf("deduped replay unexpectedly double-mirrored: got %d calls, want %d", len(snap), beforeReplay+1)
	}
	revCall := snap[beforeReplay]
	if len(revCall.Media) != 0 || revCall.Text != "[hardening] Refined headline" || revCall.Markup != c3types.MarkupNone {
		t.Fatalf("transcript revision mirror = %+v, want plain text without photo", revCall)
	}

	// 5. MediaPhoto failure falls back to MediaFile (even for PNG), and MediaFile
	//    failure falls back to plain text so the owner's words are never lost.
	tg.failPhoto.Store(true)
	tg.failFile.Store(true)
	beforeFallback := len(tg.sendRepliesSnapshot())
	host.Emit(&c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 16,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · page · msg 16] Fallback comment\nMagic Pencil selection (msg 15): {}",
		Attachments: []c3types.Attachment{{
			Kind: "photo", FileID: "crop-1", Name: "magic-pencil-crop.png", MIME: "image/png",
		}},
		ConvKind: c3types.ConvKindDM, Timestamp: time.Now(),
	})
	_ = readOp(t, peer, ipc.OpInbound)
	snap = waitCalls(beforeFallback + 3)
	if len(snap[beforeFallback].Media) != 1 || snap[beforeFallback].Media[0].Kind != c3types.MediaPhoto {
		t.Fatalf("expected MediaPhoto attempt first, got %+v", snap[beforeFallback])
	}
	if len(snap[beforeFallback+1].Media) != 1 || snap[beforeFallback+1].Media[0].Kind != c3types.MediaFile || snap[beforeFallback+1].Media[0].Name != "magic-pencil-crop.png" || snap[beforeFallback+1].Markup != c3types.MarkupNone {
		t.Fatalf("expected MediaFile fallback second, got %+v", snap[beforeFallback+1])
	}
	if len(snap[beforeFallback+2].Media) != 0 || snap[beforeFallback+2].Text != "[hardening] Fallback comment" || !snap[beforeFallback+2].DisableLinkPreview {
		t.Fatalf("expected plain text fallback third, got %+v", snap[beforeFallback+2])
	}
	tg.failPhoto.Store(false)
	tg.failFile.Store(false)

	// 6. Unconfirmed board route or unconfirmed Telegram route does not mirror.
	boardKey := boardRouteKey(boardAttached.ChatID)
	tgKey := MakeRouteKey("telegram", tgAttached.ChatID, tgAttached.TopicID)
	holder, ok := b.Routes.Holder(boardKey)
	if !ok || holder == nil {
		t.Fatal("expected live holder for board route")
	}
	holder.stubMu.Lock()
	holder.confirmed[boardKey] = false
	holder.stubMu.Unlock()
	if _, usable := b.boardMirrorTelegramRoute(boardKey); usable {
		t.Fatal("unconfirmed board route must not be eligible for mirroring")
	}
	holder.stubMu.Lock()
	holder.confirmed[boardKey] = true
	holder.confirmed[tgKey] = false
	holder.stubMu.Unlock()
	if _, usable := b.boardMirrorTelegramRoute(boardKey); usable {
		t.Fatal("unconfirmed telegram route must not be eligible for mirroring")
	}
	holder.stubMu.Lock()
	holder.confirmed[tgKey] = true
	holder.stubMu.Unlock()

	// 7. ShutdownWithin drains in-flight mirror work BEFORE Channel.Stop().
	started := make(chan struct{})
	release := make(chan struct{})
	var sawStopDuringSend atomic.Bool
	tg.onSend = func(args c3types.ReplyArgs) {
		if strings.Contains(args.Text, "Shutdown race check") {
			close(started)
			<-release
			if tg.stopCalls.Load() > 0 {
				sawStopDuringSend.Store(true)
			}
		}
	}
	b.mirrorBoardInboundToTelegram(boardKey, &c3types.Inbound{
		Channel:   channel.BoardChannelName,
		ChatID:    boardAttached.ChatID,
		MessageID: 17,
		Sender:    c3types.Sender{UserID: 42},
		Text:      "[board hardening · general · msg 17] Shutdown race check",
		ConvKind:  c3types.ConvKindDM, Timestamp: time.Now(),
	}, false)
	<-started
	shutdownDone := make(chan struct{})
	go func() {
		b.ShutdownWithin(2 * time.Second)
		close(shutdownDone)
	}()
	time.Sleep(50 * time.Millisecond)
	if tg.stopCalls.Load() != 0 {
		t.Fatal("Channel.Stop() ran before boardMirrors finished draining")
	}
	close(release)
	select {
	case <-shutdownDone:
	case <-time.After(3 * time.Second):
		t.Fatal("ShutdownWithin hung waiting for boardMirrors")
	}
	if sawStopDuringSend.Load() {
		t.Fatal("Channel.Stop() overlapped an in-flight board mirror SendReply")
	}
}
