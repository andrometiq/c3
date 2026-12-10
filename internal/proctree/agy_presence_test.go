package proctree

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
)

func TestAgyPresenceConversationID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("procfs symlink test")
	}
	root := t.TempDir()
	pid := 4200
	fdDir := filepath.Join(root, strconv.Itoa(pid), "fd")
	infoDir := filepath.Join(root, strconv.Itoa(pid), "fdinfo")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(infoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/home/u/.gemini/antigravity-cli/presence/conv-open.lock", filepath.Join(fdDir, "3")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(infoDir, "3"), []byte("pos:\t0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/home/u/.gemini/antigravity-cli/presence/conv-held.lock", filepath.Join(fdDir, "4")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(infoDir, "4"), []byte("pos:\t0\nlock:\t1: FLOCK  ADVISORY  WRITE 4200 00:25:1 0 EOF\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := AgyPresenceConversationID(root, pid); got != "conv-held" {
		t.Fatalf("AgyPresenceConversationID = %q, want conv-held", got)
	}
	// Adding a second exclusive lock makes ownership ambiguous -> "".
	if err := os.Symlink("/home/u/.gemini/antigravity-cli/presence/conv-other.lock", filepath.Join(fdDir, "5")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(infoDir, "5"), []byte("lock:\t1: FLOCK  ADVISORY  WRITE 4200 00:25:2 0 EOF\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := AgyPresenceConversationID(root, pid); got != "" {
		t.Fatalf("ambiguous AgyPresenceConversationID = %q, want empty", got)
	}
}

func TestAgyOwnerListeningPort(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("procfs symlink test")
	}
	root := t.TempDir()
	pid := 4242
	fdDir := filepath.Join(root, strconv.Itoa(pid), "fd")
	netDir := filepath.Join(root, strconv.Itoa(pid), "net")
	if err := os.MkdirAll(fdDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(netDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:[1001]", filepath.Join(fdDir, "15")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:[1002]", filepath.Join(fdDir, "16")); err != nil {
		t.Fatal(err)
	}
	// 0x9C41 = 40001 (owned IPv4), 0x9C42 = 40002 (foreign inode 9999), 0x2709 = 9993 (owned IPv6).
	tcpTable := "" +
		"  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n" +
		"   0: 0100007F:9C41 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 1001 1 0\n" +
		"   1: 0100007F:9C42 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 9999 1 0\n" +
		"   2: 0100007F:1F90 0100007F:9999 01 00000000:00000000 00:00000000 00000000  1000        0 1001 1 0\n"
	if err := os.WriteFile(filepath.Join(netDir, "tcp"), []byte(tcpTable), 0o644); err != nil {
		t.Fatal(err)
	}
	tcp6Table := "" +
		"  sl  local_address rem_address st tx_queue rx_queue tr tm->when retrnsmt uid timeout inode\n" +
		"   0: 00000000000000000000000001000000:2709 00000000000000000000000000000000:0000 0A 0:0 0:0 0 1000 0 1002 1 0\n"
	if err := os.WriteFile(filepath.Join(netDir, "tcp6"), []byte(tcp6Table), 0o644); err != nil {
		t.Fatal(err)
	}

	if known, owned := AgyOwnerListeningPort(root, pid, "localhost:40001"); !known || !owned {
		t.Fatalf("owned IPv4 port: got (%v, %v), want (true, true)", known, owned)
	}
	if known, owned := AgyOwnerListeningPort(root, pid, "[::1]:9993"); !known || !owned {
		t.Fatalf("owned IPv6 port: got (%v, %v), want (true, true)", known, owned)
	}
	if known, owned := AgyOwnerListeningPort(root, pid, "localhost:40002"); !known || owned {
		t.Fatalf("foreign listening port: got (%v, %v), want (true, false)", known, owned)
	}
	// Non-LISTEN (state 01) socket on port 0x1F90 (8080) must not count as listening.
	if known, owned := AgyOwnerListeningPort(root, pid, "127.0.0.1:8080"); !known || owned {
		t.Fatalf("non-listen port: got (%v, %v), want (true, false)", known, owned)
	}
	if known, owned := AgyOwnerListeningPort(root, pid, "bad-addr"); known || owned {
		t.Fatalf("invalid addr: got (%v, %v), want (false, false)", known, owned)
	}
	if known, owned := AgyOwnerListeningPort(root, 99999, "localhost:40001"); known || owned {
		t.Fatalf("missing pid: got (%v, %v), want (false, false)", known, owned)
	}

	// Empty and header-only /proc/<pid>/net/tcp tables must return (false, false)
	// cleanly without panicking.
	for i, body := range []string{"", "  sl  local_address rem_address st\n"} {
		emptyPID := 4250 + i
		eFD := filepath.Join(root, strconv.Itoa(emptyPID), "fd")
		eNet := filepath.Join(root, strconv.Itoa(emptyPID), "net")
		if err := os.MkdirAll(eFD, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(eNet, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("socket:[8888]", filepath.Join(eFD, "3")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(eNet, "tcp"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if known, owned := AgyOwnerListeningPort(root, emptyPID, "localhost:40001"); known || owned {
			t.Fatalf("case %d: got (%v, %v), want (false, false)", i, known, owned)
		}
	}

	// Process with no listening sockets returns (false, false) so we fail open
	// when a host process has not opened its own listener yet.
	noListenPID := 4243
	if err := os.MkdirAll(filepath.Join(root, strconv.Itoa(noListenPID), "fd"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("socket:[7777]", filepath.Join(root, strconv.Itoa(noListenPID), "fd", "3")); err != nil {
		t.Fatal(err)
	}
	if known, owned := AgyOwnerListeningPort(root, noListenPID, "localhost:40002"); known || owned {
		t.Fatalf("process with no listening sockets: got (%v, %v), want (false, false)", known, owned)
	}
}
