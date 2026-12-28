//go:build linux || darwin

package peercred

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/Andrometiq/c3/internal/testutil"
)

func TestVerifySameUserAcceptsOwnSocket(t *testing.T) {
	listener, err := net.Listen("unix", filepath.Join(testutil.ShortTempDir(t), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if conn, err := listener.Accept(); err == nil {
			defer conn.Close()
			_, _ = conn.Read(make([]byte, 1))
		}
	}()
	conn, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := VerifySameUser(conn); err != nil {
		t.Fatalf("own socket refused: %v", err)
	}
	if pid := PID(conn); pid != os.Getpid() {
		t.Fatalf("the peer is process %d, want this one, %d", pid, os.Getpid())
	}
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	if VerifySameUser(client) == nil || PID(client) != 0 {
		t.Fatal("a non-unix connection was accepted")
	}
}

func TestVerifySameUserRefusesDifferentUser(t *testing.T) {
	listener, err := net.Listen("unix", filepath.Join(testutil.ShortTempDir(t), "s.sock"))
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		if conn, err := listener.Accept(); err == nil {
			defer conn.Close()
			_, _ = conn.Read(make([]byte, 1))
		}
	}()
	conn, err := net.Dial("unix", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	pid, uid, err := Peer(conn)
	if err != nil {
		t.Fatalf("Peer: %v", err)
	}
	if pid != os.Getpid() || uid != uint32(os.Getuid()) {
		t.Fatalf("Peer = (%d, %d), want (%d, %d)", pid, uid, os.Getpid(), os.Getuid())
	}
	if err := verifySameUser(conn, uid); err != nil {
		t.Fatalf("matching uid %d refused: %v", uid, err)
	}
	if err := verifySameUser(conn, uid+1); err == nil {
		t.Fatalf("different uid (peer %d, self %d) was accepted", uid, uid+1)
	}
	if uid != 0 {
		if err := verifySameUser(conn, 0); err == nil {
			t.Fatalf("different uid (peer %d, self 0) was accepted", uid)
		}
	}
}
