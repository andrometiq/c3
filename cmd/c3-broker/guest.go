package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/Andrometiq/c3/internal/ipc"
)

const guestUsage = "usage: c3-broker guest add <name> | list | remove <name or chat_id>"

// runGuest is `c3-broker guest`: who may write to a session as a guest. It
// runs unprivileged, by any local agent, so "add" only asks the owner.
func runGuest(args []string) error {
	req, err := parseGuest(args)
	if err != nil {
		return err
	}
	return askGuest(req)
}

func parseGuest(args []string) (ipc.GuestReq, error) {
	if len(args) == 0 {
		return ipc.GuestReq{}, errors.New(guestUsage)
	}
	req := ipc.GuestReq{Action: args[0], Name: strings.Join(args[1:], " ")}
	isNamed := req.Action == "add" || req.Action == "remove"
	if (!isNamed && req.Action != "list") || isNamed != (req.Name != "") {
		return ipc.GuestReq{}, errors.New(guestUsage)
	}
	return req, nil
}

func askGuest(req ipc.GuestReq) error {
	conn, err := dialBroker()
	if err != nil {
		return err
	}
	defer conn.Close()
	req.Op = ipc.OpGuest
	if err := conn.WriteJSON(req); err != nil {
		return fmt.Errorf("write guest: %w", err)
	}
	raw, err := conn.ReadFrame()
	if err != nil {
		return fmt.Errorf("read guest_reply: %w", err)
	}
	var reply ipc.GuestReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return fmt.Errorf("parse guest_reply: %w", err)
	}
	if reply.Err != "" {
		return errors.New(reply.Err)
	}
	fmt.Println(reply.Text)
	return nil
}
