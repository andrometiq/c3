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
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	command := flags.String("t3", "t3", "T3's command")
	switch name {
	case "run":
		address := flags.String("server", "http://127.0.0.1:3773", "the address of T3's server")
		if err := flags.Parse(arguments); err != nil {
			return err
		}
		folder, err := stateFolder()
		if err != nil {
			return err
		}
		return serve(ctx, folder, &t3.Keys{Path: filepath.Join(folder, "token.json"), Server: t3.Server(*address), Command: *command})
	case "check":
		broker := flags.String("broker", "c3-broker", "C3's broker")
		if err := flags.Parse(arguments); err != nil {
			return err
		}
		return check(ctx, *command, *broker)
	}
	return errors.New("usage: c3-t3-adapter run [-t3 command] [-server address] | check [-t3 command] [-broker command]")
}

// stateFolder is where C3 keeps what it knows about T3.
func stateFolder() (string, error) {
	state := os.Getenv("XDG_STATE_HOME")
	if state == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		state = filepath.Join(home, ".local", "state")
	}
	return filepath.Join(state, "c3", "t3"), nil
}
