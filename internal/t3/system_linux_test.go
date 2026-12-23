package t3

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// Another user's program may sit on T3's port while T3 is down. It must get no byte from C3.
func TestAStrangerOnT3sPortIsSentNothing(t *testing.T) {
	received := make(chan []byte, 10)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			data, _ := io.ReadAll(connection)
			received <- data
			_ = connection.Close()
		}
	}()
	ownUID++
	t.Cleanup(func() { ownUID = os.Getuid() })
	server, token := Server("http://"+listener.Addr().String()), Token{func() string { return secret }}
	_, dialError := server.dial(t.Context(), token, time.Minute)
	for way, err := range map[string]error{"WebSocket": dialError, "GET": server.checkKey(t.Context(), token)} {
		if !errors.Is(err, errStranger) {
			t.Errorf("%s: %v", way, err)
		}
		if data := <-received; len(data) != 0 {
			t.Errorf("sent %q", data)
		}
	}
}

// A connection nobody has accepted yet has no owner the kernel could name.
func TestAnUnknownOwnerCountsAsAStranger(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := Server("http://"+listener.Addr().String()).checkKey(t.Context(), Token{func() string { return secret }}); !errors.Is(err, errStranger) {
		t.Errorf("ended with %v", err)
	}
}

func TestAServerThatAcceptsLateIsStillKnown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(200*time.Millisecond, func() { _ = http.Serve(listener, http.NotFoundHandler()) })
	defer listener.Close()
	if err := Server("http://"+listener.Addr().String()).checkKey(t.Context(), Token{}); err == nil || err.Error() != "t3: T3 answered HTTP 404" {
		t.Errorf("ended with %v", err)
	}
}

func TestTheOwnerIsFoundOverIPv4AndIPv6(t *testing.T) {
	for _, way := range []struct{ network, listen, dial string }{
		{"tcp4", "127.0.0.1:0", "127.0.0.1"},
		{"tcp6", "[::1]:0", "::1"},
		{"tcp", "[::]:0", "127.0.0.1"}, // an IPv4 connection to a socket for both
	} {
		listener, err := net.Listen(way.network, way.listen)
		if err != nil {
			t.Logf("no %s here: %v", way.listen, err)
			continue
		}
		defer listener.Close()
		accepted := make(chan net.Conn, 1)
		go func() {
			connection, _ := listener.Accept()
			accepted <- connection // held, or the garbage collector closes it
		}()
		_, port, _ := net.SplitHostPort(listener.Addr().String())
		connection, err := dialOwn(t.Context(), "tcp", net.JoinHostPort(way.dial, port))
		if err != nil {
			t.Errorf("%s to %s: %v", way.dial, way.listen, err)
			continue
		}
		_ = connection.Close()
		_ = (<-accepted).Close()
	}
}

// In a user namespace every user it doesn't have shows as one uid. If that is C3's own, it proves nothing.
func TestTheUidOfUnmappedUsersCountsAsAStranger(t *testing.T) {
	usual := overflowUID
	t.Cleanup(func() { overflowUID = usual })
	for name, content := range map[string]string{"C3 runs as that uid": fmt.Sprintln(ownUID), "unreadable": ""} {
		overflowUID = filepath.Join(t.TempDir(), "overflowuid")
		if content != "" {
			if err := os.WriteFile(overflowUID, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		fake := newFakeT3(t)
		if err := fake.keys.Server.checkKey(t.Context(), Token{func() string { return secret }}); !errors.Is(err, errStranger) || fake.asked() != 0 {
			t.Errorf("%s: %v after %d requests", name, err, fake.asked())
		}
	}
}

func TestTheServersProcessIsTheOneThatHoldsTheConnection(t *testing.T) {
	server := newFakeT3(t).keys.Server
	child := exec.Command("sleep", "60")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	if pid, err := server.ProcessAmong(t.Context(), []int{child.Process.Pid, 1, os.Getpid()}); err != nil || pid != os.Getpid() {
		t.Errorf("found %d (%v), want this process, %d", pid, err, os.Getpid())
	}
	if pid, err := server.ProcessAmong(t.Context(), []int{child.Process.Pid, 1}); err == nil {
		t.Errorf("found %d among processes that aren't T3", pid)
	}
	if pid, err := Server("http://127.0.0.1:1").ProcessAmong(t.Context(), []int{os.Getpid()}); err == nil {
		t.Errorf("found %d with no T3 running", pid)
	}
}
