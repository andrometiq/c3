package broker

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	webchannel "github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

func TestBoardShareIPCAndGateIsolation(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	mf := multiMappings()
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	tgCfg := mf.Channels["telegram"]
	tgCfg.BotToken = "test-token"
	tgCfg.MasterUserID = 42
	tgCfg.DMChatID = 42
	mf.Channels["telegram"] = tgCfg
	freeAddr := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return addr
	}
	webAddr := freeAddr()
	psAddr := freeAddr()
	mf.Channels["web"] = mappings.ChannelConfig{
		Listen: webAddr,
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    psAddr,
			PublicURL: "https://share.example.test",
		},
	}

	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)

	tgCaps := c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	tg := &fakeChannel{caps: &tgCaps}
	registerTestChannel(b, tg)

	wc := webchannel.New()
	if err := b.RegisterChannel(wc); err != nil {
		t.Fatalf("register web: %v", err)
	}
	if err := b.RegisterChannel(wc.BoardChannel()); err != nil {
		t.Fatalf("register board: %v", err)
	}

	// Connect an agent session and attach a board.
	peer, _, _ := connectSession(t, b, 7001, boardCWD, boardSession)
	if err := peer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:sharedemo"}); err != nil {
		t.Fatal(err)
	}
	var attached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, peer, ipc.OpAttached), &attached); err != nil || !attached.OK {
		t.Fatalf("attach board = %+v / %v", attached, err)
	}
	boardNumber := attached.ChatID

	// 1. IPC board_share (editor + viewer).
	if err := peer.WriteJSON(ipc.BoardShareReq{
		Op:         ipc.OpBoardShare,
		Board:      "sharedemo",
		Label:      "Guest Editor",
		Role:       "editor",
		SenderID:   "ext-editor-1",
		TTLSeconds: 3600,
	}); err != nil {
		t.Fatal(err)
	}
	var shareReply ipc.BoardShareReply
	if err := json.Unmarshal(readOp(t, peer, ipc.OpBoardShareReply), &shareReply); err != nil {
		t.Fatal(err)
	}
	if !shareReply.OK || shareReply.ShareID == "" || shareReply.Token == "" || shareReply.URL == "" || shareReply.ExpiresAt == nil {
		t.Fatalf("unexpected board_share_reply: %+v", shareReply)
	}

	if err := peer.WriteJSON(ipc.BoardShareReq{
		Op:    ipc.OpBoardShare,
		Board: "sharedemo",
		Label: "Guest Viewer",
		Role:  "viewer",
	}); err != nil {
		t.Fatal(err)
	}
	var viewerReply ipc.BoardShareReply
	if err := json.Unmarshal(readOp(t, peer, ipc.OpBoardShareReply), &viewerReply); err != nil {
		t.Fatal(err)
	}
	if !viewerReply.OK || viewerReply.Role != "viewer" {
		t.Fatalf("unexpected viewer board_share_reply: %+v", viewerReply)
	}

	// 2. IPC board_list_shares returns both shares without tokens.
	if err := peer.WriteJSON(ipc.BoardListSharesReq{Op: ipc.OpBoardListShares, Board: "sharedemo"}); err != nil {
		t.Fatal(err)
	}
	var listReply ipc.BoardListSharesReply
	if err := json.Unmarshal(readOp(t, peer, ipc.OpBoardListSharesReply), &listReply); err != nil {
		t.Fatal(err)
	}
	if !listReply.OK || len(listReply.Shares) != 2 {
		t.Fatalf("unexpected board_list_shares_reply: %+v", listReply)
	}

	// 3. Gate allows active editor guest inbound ONLY on the matching board.
	guestInbound := &c3types.Inbound{
		Channel:       channel.BoardChannelName,
		ChatID:        boardNumber,
		MessageID:     1,
		Sender:        c3types.Sender{UserID: 0, Username: "ext-editor-1"},
		Text:          `[board sharedemo · 1 · msg 1 · guest "Guest Editor"] hi`,
		ConvKind:      c3types.ConvKindDM,
		Timestamp:     time.Now(),
		Guest:         "Guest Editor",
		GuestShareID:  shareReply.ShareID,
		GuestSenderID: "ext-editor-1",
	}
	if got := b.Gate(guestInbound); got != GateAllow {
		t.Fatalf("Gate(active editor board share) = %v, want GateAllow", got)
	}

	// Viewer share CANNOT pass Gate for writes.
	viewerInbound := *guestInbound
	viewerInbound.Guest = "Guest Viewer"
	viewerInbound.GuestShareID = viewerReply.ShareID
	if got := b.Gate(&viewerInbound); got != GateDrop {
		t.Fatalf("Gate(viewer board share) = %v, want GateDrop", got)
	}

	// Wrong board number CANNOT pass Gate.
	wrongBoard := *guestInbound
	wrongBoard.ChatID = boardNumber + 999
	if got := b.Gate(&wrongBoard); got != GateDrop {
		t.Fatalf("Gate(wrong board) = %v, want GateDrop", got)
	}

	// Non-board channels (telegram, web) NEVER accept Guest/GuestShareID!
	for _, ch := range []string{"telegram", "web"} {
		spoof := *guestInbound
		spoof.Channel = ch
		if got := b.Gate(&spoof); got != GateDrop {
			t.Fatalf("Gate(spoofed %s with guest share) = %v, want GateDrop", ch, got)
		}
	}

	// 4. IPC board_revoke_share revokes the editor share and Gate immediately drops it.
	if err := peer.WriteJSON(ipc.BoardRevokeShareReq{
		Op:      ipc.OpBoardRevokeShare,
		Board:   "sharedemo",
		ShareID: shareReply.ShareID,
	}); err != nil {
		t.Fatal(err)
	}
	var revokeReply ipc.BoardRevokeShareReply
	if err := json.Unmarshal(readOp(t, peer, ipc.OpBoardRevokeShareReply), &revokeReply); err != nil {
		t.Fatal(err)
	}
	if !revokeReply.OK {
		t.Fatalf("board_revoke_share_reply = %+v, want OK", revokeReply)
	}
	if got := b.Gate(guestInbound); got != GateDrop {
		t.Fatalf("Gate(revoked editor board share) = %v, want GateDrop", got)
	}

	// Also confirm the live public_share listener rejects the revoked token over HTTP.
	req, _ := http.NewRequest(http.MethodGet, "http://"+psAddr+"/board/sharedemo/state", nil)
	req.Header.Set("X-Board-Share", shareReply.Token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("revoked token over live public_share = %d, want 403", resp.StatusCode)
	}
}

func TestBoardMagicPencilMirrorsToTelegram(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	t.Setenv("C3_QUEUE_DIR", t.TempDir())

	mf := multiMappings()
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}}
	tgCfg := mf.Channels["telegram"]
	tgCfg.BotToken = "test-token"
	tgCfg.MasterUserID = 42
	tgCfg.DMChatID = 42
	mf.Channels["telegram"] = tgCfg
	mf.Channels[channel.BoardChannelName] = mappings.ChannelConfig{DebounceMS: 10}
	freeAddr := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		_ = ln.Close()
		return addr
	}
	webAddr := freeAddr()
	psAddr := freeAddr()
	mf.Channels["web"] = mappings.ChannelConfig{
		Listen: webAddr,
		PublicShare: &mappings.WebPublicShareConfig{
			Listen:    psAddr,
			PublicURL: "https://share.example.test",
		},
	}

	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)

	tgCaps := c3types.Capabilities{Channel: "telegram", InlineKeyboards: true}
	tg := &fakeChannel{caps: &tgCaps}
	registerTestChannel(b, tg)

	wc := webchannel.New()
	if err := b.RegisterChannel(wc); err != nil {
		t.Fatalf("register web: %v", err)
	}
	if err := b.RegisterChannel(wc.BoardChannel()); err != nil {
		t.Fatalf("register board: %v", err)
	}

	// Session 1 holds BOTH a Telegram topic route AND a live board route.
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

	// Create a guest editor share on mirrordemo.
	if err := peer.WriteJSON(ipc.BoardShareReq{
		Op:         ipc.OpBoardShare,
		Board:      "mirrordemo",
		Label:      "Guest Editor",
		Role:       "editor",
		SenderID:   "ext-mirror-1",
		TTLSeconds: 3600,
	}); err != nil {
		t.Fatal(err)
	}
	var shareReply ipc.BoardShareReply
	if err := json.Unmarshal(readOp(t, peer, ipc.OpBoardShareReply), &shareReply); err != nil || !shareReply.OK {
		t.Fatalf("board_share = %+v / %v", shareReply, err)
	}

	httpClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	shareReq := func(method, path, contentType string, body []byte) *http.Response {
		t.Helper()
		req, err := http.NewRequest(method, "http://"+psAddr+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Origin", "https://share.example.test")
		req.Header.Set("X-Board-Share", shareReply.Token)
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. Guest creates a Magic Pencil selection.
	pencilPayload := []byte(`{"op":"pencil","part":"page","client_id":"pen-mirror-1","selection":{"shape":"rectangle","points":[[20,40],[220,40],[220,100],[20,100]],"viewport":{"width":390,"height":844},"scroll":{"x":0,"y":0},"document":{"width":390,"height":1200},"elements":[{"selector":"#cta","tag":"button","text":"Start Free","box":{"x":24,"y":44,"width":180,"height":48}}]}}`)
	resp := shareReq(http.MethodPost, "/board/mirrordemo/act", "application/json", pencilPayload)
	var pencilOut struct {
		ID int64 `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&pencilOut); err != nil || resp.StatusCode != http.StatusAccepted || pencilOut.ID == 0 {
		t.Fatalf("pencil act status=%d id=%d err=%v", resp.StatusCode, pencilOut.ID, err)
	}
	resp.Body.Close()

	// 2. Guest uploads a valid 1x1 PNG crop for that pencil selection.
	pngBytes, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8DwHwAFBQIAX8jx0gAAAABJRU5ErkJggg==")
	if err != nil {
		t.Fatal(err)
	}
	cropResp := shareReq(http.MethodPost, fmt.Sprintf("/board/mirrordemo/pencil/%d/crop", pencilOut.ID), "image/png", pngBytes)
	cropResp.Body.Close()
	if cropResp.StatusCode != http.StatusOK {
		t.Fatalf("crop upload status = %d, want 200", cropResp.StatusCode)
	}

	// 3. Guest sends a comment referencing the Magic Pencil selection.
	commentPayload := []byte(fmt.Sprintf(`{"op":"comment","part":"page","ref":%d,"client_id":"cmd-mirror-1","text":"Make this CTA pop"}`, pencilOut.ID))
	cmdResp := shareReq(http.MethodPost, "/board/mirrordemo/act", "application/json", commentPayload)
	cmdResp.Body.Close()
	if cmdResp.StatusCode != http.StatusAccepted {
		t.Fatalf("comment act status = %d, want 202", cmdResp.StatusCode)
	}

	// Wait for the session to receive the board inbound and for Telegram to receive the mirrored photo.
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
	if mirroredPhoto.ChatID != tgAttached.ChatID {
		t.Fatalf("mirrored photo ChatID = %d, want %d", mirroredPhoto.ChatID, tgAttached.ChatID)
	}
	if mirroredPhoto.TopicID == nil || tgAttached.TopicID == nil || *mirroredPhoto.TopicID != *tgAttached.TopicID {
		t.Fatalf("mirrored photo TopicID = %v, want %v", mirroredPhoto.TopicID, tgAttached.TopicID)
	}
	item := mirroredPhoto.Media[0]
	gotBytes, err := os.ReadFile(item.Path)
	if err != nil {
		t.Fatalf("read mirrored photo path %q: %v", item.Path, err)
	}
	if !bytes.Equal(gotBytes, pngBytes) {
		t.Fatalf("mirrored photo bytes mismatch: got %d bytes, want %d", len(gotBytes), len(pngBytes))
	}
	for _, want := range []string{"🎨 Board mirrordemo", "page", "Guest Editor", "Make this CTA pop", "📍 (20, 40) 200×60", "Start Free"} {
		if !strings.Contains(item.Caption, want) {
			t.Errorf("mirrored photo caption %q missing %q", item.Caption, want)
		}
	}
	if strings.Contains(item.Caption, shareReply.Token) {
		t.Errorf("mirrored photo caption leaked share token: %q", item.Caption)
	}

	// 4. Plain text comment without a crop mirrors as compact text.
	plainPayload := []byte(`{"op":"comment","part":"general","client_id":"cmd-mirror-2","text":"Ship this header"}`)
	plainResp := shareReq(http.MethodPost, "/board/mirrordemo/act", "application/json", plainPayload)
	plainResp.Body.Close()
	if plainResp.StatusCode != http.StatusAccepted {
		t.Fatalf("plain comment status = %d, want 202", plainResp.StatusCode)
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
	if !strings.Contains(mirroredText.Text, "🎨 Board mirrordemo · general (Guest Editor): Ship this header") {
		t.Errorf("unexpected mirrored text: %q", mirroredText.Text)
	}

	// 5. Session holding ONLY a board route (no Telegram route) produces zero extra Telegram calls.
	beforeCount := len(tg.sendRepliesSnapshot())
	soloPeer, _, _ := connectSession(t, b, 7102, "/tmp/solo-board-cwd", "solo-session-id")
	if err := soloPeer.WriteJSON(ipc.AttachReq{Op: ipc.OpAttach, Expr: "+board:soloboard"}); err != nil {
		t.Fatal(err)
	}
	var soloAttached ipc.AttachedMsg
	if err := json.Unmarshal(readOp(t, soloPeer, ipc.OpAttached), &soloAttached); err != nil || !soloAttached.OK {
		t.Fatalf("attach solo board = %+v / %v", soloAttached, err)
	}
	host := NewBrokerHost(b, channel.BoardChannelName)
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
