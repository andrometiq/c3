package main

import (
	"fmt"

	"github.com/Andrometiq/c3/internal/ipc"
)

func runWeb(args []string) error {
	if len(args) != 1 || args[0] != "link" && args[0] != "ca" {
		return fmt.Errorf("usage: c3-broker web link|ca")
	}
	if args[0] == "ca" {
		reply, err := askToSend[ipc.WebCAReply](ipc.WebCAReq{Op: ipc.OpWebCA}, ipc.OpWebCAReply)
		if err != nil {
			return err
		}
		if !reply.OK {
			return fmt.Errorf("%s", reply.Err)
		}
		fmt.Printf("web CA certificate sent to the configured Telegram operator DM (SHA-256 %s)\n", reply.Fingerprint)
		return nil
	}
	reply, err := askToSend[ipc.WebLoginLinkReply](ipc.WebLoginLinkReq{Op: ipc.OpWebLoginLink}, ipc.OpWebLoginLinkReply)
	if err != nil {
		return err
	}
	if !reply.OK {
		return fmt.Errorf("%s", reply.Err)
	}
	fmt.Println("web login link sent to the configured Telegram operator DM")
	return nil
}
