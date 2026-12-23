// Command c3-t3-adapter connects threads of a T3 Code server on this machine to C3's chats.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/t3"
)

func main() {
	if err := execute(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "c3-t3-adapter:", err)
		os.Exit(1)
	}
}

func execute(arguments []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	name := ""
	if len(arguments) > 0 {
		name, arguments = arguments[0], arguments[1:]
	}
	switch name {
	case "run":
		setup, err := t3.LoadSetup()
		if err != nil {
			return err
		}
		if setup == nil {
			return errors.New("T3 support is off; `c3-broker t3 on` turns it on")
		}
		keys, err := setup.Keys()
		if err != nil {
			return err
		}
		return serve(ctx, filepath.Dir(keys.Path), keys)
	case "mcp":
		startBroker()
		if err := runEntry(ctx, &mcp.StdioTransport{}); err != nil && ctx.Err() == nil {
			return err
		}
		return nil
	case "check":
		var parts labParts
		flags := flag.NewFlagSet(name, flag.ContinueOnError)
		flags.StringVar(&parts.t3Command, "t3", "t3", "T3's command")
		flags.StringVar(&parts.brokerCommand, "broker", "c3-broker", "C3's broker")
		flags.StringVar(&parts.codex, "codex", "", "the path of Codex, for its step")
		flags.StringVar(&parts.steps, "steps", "", "play only the first step and those whose names hold one of these words, separated by commas")
		flags.StringVar(&parts.plugin, "plugin", "", "the folder of C3's plugin for Claude Code, which T3 must skip")
		if err := flags.Parse(arguments); err != nil {
			return err
		}
		return check(ctx, parts)
	}
	return errors.New("usage: c3-t3-adapter run | mcp | check")
}
