package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/ipc"
)

func runBoard(args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: c3-broker board share|shares|revoke ...")
	}
	switch args[0] {
	case "share":
		return runBoardShare(args[1:])
	case "shares":
		return runBoardListShares(args[1:])
	case "revoke":
		return runBoardRevokeShare(args[1:])
	default:
		return fmt.Errorf("unknown board subcommand %q (want share, shares, or revoke)", args[0])
	}
}

func runBoardShare(args []string) error {
	var boardName string
	flagArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		boardName = args[0]
		flagArgs = args[1:]
	}
	fs := flag.NewFlagSet("board share", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	label := fs.String("label", "", "guest display label")
	role := fs.String("role", "editor", "share role: editor or viewer")
	ttlStr := fs.String("ttl", "", "share lifetime (e.g. 24h, 30m)")
	senderID := fs.String("sender-id", "", "optional caller-supplied sender identifier")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		return fmt.Errorf("usage: c3-broker board share <name> [--label \"...\"] [--role editor|viewer] [--ttl 24h] [--sender-id \"...\"] [--json]: %w", err)
	}
	if boardName == "" {
		if fs.NArg() != 1 {
			return fmt.Errorf("usage: c3-broker board share <name> [--label \"...\"] [--role editor|viewer] [--ttl 24h] [--sender-id \"...\"] [--json]")
		}
		boardName = fs.Arg(0)
	} else if fs.NArg() != 0 {
		return fmt.Errorf("unexpected extra arguments: %s", strings.Join(fs.Args(), " "))
	}

	var ttlSeconds int64
	if strings.TrimSpace(*ttlStr) != "" {
		d, err := time.ParseDuration(strings.TrimSpace(*ttlStr))
		if err != nil {
			return fmt.Errorf("invalid --ttl %q: %w", *ttlStr, err)
		}
		if d < time.Second {
			return fmt.Errorf("--ttl must be at least 1s")
		}
		ttlSeconds = int64(d / time.Second)
	}

	conn, err := dialBroker()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.WriteJSON(ipc.BoardShareReq{
		Op:         ipc.OpBoardShare,
		Board:      boardName,
		Label:      *label,
		Role:       *role,
		SenderID:   *senderID,
		TTLSeconds: ttlSeconds,
	}); err != nil {
		return fmt.Errorf("write board_share: %w", err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("read board_share_reply: %w", err)
	}
	var reply ipc.BoardShareReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return fmt.Errorf("parse board_share_reply: %w", err)
	}
	if !reply.OK {
		return fmt.Errorf("%s", reply.Err)
	}
	if *asJSON {
		out, _ := json.MarshalIndent(reply, "", "  ")
		fmt.Println(string(out))
		return nil
	}
	fmt.Printf("Share ID: %s\n", reply.ShareID)
	fmt.Printf("Label:    %s\n", reply.Label)
	fmt.Printf("Role:     %s\n", reply.Role)
	if reply.SenderID != "" {
		fmt.Printf("Sender:   %s\n", reply.SenderID)
	}
	if reply.ExpiresAt != nil {
		fmt.Printf("Expires:  %s\n", reply.ExpiresAt.Format(time.RFC3339))
	}
	fmt.Printf("URL:      %s\n", reply.URL)
	return nil
}

func runBoardListShares(args []string) error {
	var boardName string
	flagArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		boardName = args[0]
		flagArgs = args[1:]
	}
	fs := flag.NewFlagSet("board shares", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(flagArgs); err != nil {
		return fmt.Errorf("usage: c3-broker board shares <name> [--json]: %w", err)
	}
	if boardName == "" {
		if fs.NArg() != 1 {
			return fmt.Errorf("usage: c3-broker board shares <name> [--json]")
		}
		boardName = fs.Arg(0)
	} else if fs.NArg() != 0 {
		return fmt.Errorf("unexpected extra arguments: %s", strings.Join(fs.Args(), " "))
	}

	conn, err := dialBroker()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.WriteJSON(ipc.BoardListSharesReq{
		Op:    ipc.OpBoardListShares,
		Board: boardName,
	}); err != nil {
		return fmt.Errorf("write board_list_shares: %w", err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("read board_list_shares_reply: %w", err)
	}
	var reply ipc.BoardListSharesReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return fmt.Errorf("parse board_list_shares_reply: %w", err)
	}
	if !reply.OK {
		return fmt.Errorf("%s", reply.Err)
	}
	if *asJSON {
		out, _ := json.MarshalIndent(reply, "", "  ")
		fmt.Println(string(out))
		return nil
	}
	if len(reply.Shares) == 0 {
		fmt.Printf("No shares on board %q.\n", boardName)
		return nil
	}
	now := time.Now()
	for _, s := range reply.Shares {
		status := "active"
		switch {
		case s.Revoked:
			status = "revoked"
		case s.ExpiresAt != nil && !now.Before(*s.ExpiresAt):
			status = "expired"
		}
		exp := "never"
		if s.ExpiresAt != nil {
			exp = s.ExpiresAt.Format(time.RFC3339)
		}
		extra := ""
		if s.SenderID != "" {
			extra = fmt.Sprintf("  sender=%s", s.SenderID)
		}
		fmt.Printf("%s  role=%-6s  status=%-7s  label=%q  expires=%s%s\n",
			s.ShareID, s.Role, status, s.Label, exp, extra)
	}
	return nil
}

func runBoardRevokeShare(args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: c3-broker board revoke <name> <share-id>")
	}
	boardName, shareID := args[0], args[1]
	conn, err := dialBroker()
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.WriteJSON(ipc.BoardRevokeShareReq{
		Op:      ipc.OpBoardRevokeShare,
		Board:   boardName,
		ShareID: shareID,
	}); err != nil {
		return fmt.Errorf("write board_revoke_share: %w", err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("read board_revoke_share_reply: %w", err)
	}
	var reply ipc.BoardRevokeShareReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return fmt.Errorf("parse board_revoke_share_reply: %w", err)
	}
	if !reply.OK {
		return fmt.Errorf("%s", reply.Err)
	}
	fmt.Printf("Revoked share %s on board %q.\n", shareID, boardName)
	return nil
}
