package broker

import (
	"encoding/json"
	"net"
	"net/http"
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
	mf.Channels["telegram"] = mappings.ChannelConfig{
		BotToken:     "test-token",
		MasterUserID: 42,
		DMChatID:     42,
	}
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
