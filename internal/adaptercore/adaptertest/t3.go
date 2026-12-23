package adaptertest

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/ipc"
)

const adapterFolder = "TEST_ADAPTER_FOLDER" // set in the process that is the adapter

// StandsDownInsideT3 starts the adapter, whose start run is, below a program that is named as T3 is: with T3
// support on it must have no tools and leave the broker alone, and with support off say hello as ever. The test
// that calls it must be a top-level one: it runs again as the adapter.
func StandsDownInsideT3(t *testing.T, run func() error) {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("C3 supports T3 on Linux only")
	}
	if folder := os.Getenv(adapterFolder); folder != "" {
		for _, name := range []string{"HOME", "PATH", "XDG_STATE_HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR"} {
			t.Setenv(name, folder)
		}
		if err := run(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	folder, err := os.MkdirTemp("", "c3") // a socket's path has little room
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(folder) })
	t.Setenv("XDG_RUNTIME_DIR", folder)
	path, err := broker.SocketPath()
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	first := make(chan string, 10) // of each connection to the broker
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			raw, _ := ipc.NewConn(connection).ReadFrame()
			op, _ := ipc.PeekOp(raw)
			first <- string(op)
			_ = connection.Close()
		}
	}()
	t3 := filepath.Join(folder, "t3")
	if err := os.Symlink("/bin/sh", t3); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	adapter := func() *exec.Cmd {
		command := exec.CommandContext(ctx, t3, "-c", `"$0" "$@"; exit $?`, os.Args[0], "-test.run=^"+t.Name()+"$")
		command.Env = append(os.Environ(), adapterFolder+"="+folder)
		return command
	}

	off := adapter()
	input, err := off.StdinPipe() // stays open: only the broker's end ends it
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	if err := off.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case op := <-first:
		if op != string(ipc.OpHello) {
			t.Errorf("with T3 support off: %q, want a hello", op)
		}
	case <-ctx.Done():
		t.Error("with T3 support off: no hello")
	}
	_ = input.Close()
	_ = off.Wait()
	for len(first) > 0 {
		<-first
	}

	state := filepath.Join(folder, "c3", "t3")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(state, "on"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	client, err := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "0"}, nil).Connect(ctx, &mcp.CommandTransport{Command: adapter()}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if about := client.InitializeResult(); about.Capabilities.Tools == nil || !strings.Contains(about.Instructions, "come from T3") {
		t.Errorf("the agent's program learns %+v", about)
	}
	if tools, err := client.ListTools(ctx, nil); err != nil || len(tools.Tools) != 0 {
		t.Errorf("%d tools (%v), want an empty list", len(tools.Tools), err)
	}
	if err := client.Close(); err != nil {
		t.Errorf("its end: %v", err)
	}
	if len(first) != 0 {
		t.Errorf("it went to the broker: %q", <-first)
	}
}
