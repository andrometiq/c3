//go:build !linux && !darwin

package peercred

import (
	"net"
	"testing"
)

func TestPeercredFailsClosedOnUnsupportedPlatform(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	if err := VerifySameUser(client); err == nil {
		t.Fatal("VerifySameUser accepted a connection without peer credentials")
	}
	if _, _, err := Peer(client); err == nil {
		t.Fatal("Peer succeeded without peer credentials")
	}
	if pid := PID(client); pid != 0 {
		t.Fatalf("PID = %d, want 0", pid)
	}
}
