package t3

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

var ownUID = os.Getuid()

// checkPeer lets a connection through only if the kernel says its other end belongs to this user. Another
// user could hold T3's port while T3 is down. Until a program accepts it, a socket is nobody's, so wait.
func checkPeer(ctx context.Context, connection net.Conn) error {
	near, far := netip.MustParseAddrPort(connection.LocalAddr().String()), netip.MustParseAddrPort(connection.RemoteAddr().String())
	uid, known := socketOwner(far, near)
	for end := time.Now().Add(2 * time.Second); !known && ctx.Err() == nil && time.Now().Before(end); uid, known = socketOwner(far, near) {
		pause(ctx, 20*time.Millisecond)
	}
	if !known || uid != ownUID {
		return errStranger
	}
	return nil
}

// socketOwner finds the uid of the TCP socket on this machine with these two addresses.
func socketOwner(local, remote netip.AddrPort) (uid int, known bool) {
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		table, _ := os.ReadFile(path)
		for line := range strings.Lines(string(table)) {
			column := strings.Fields(line)
			if len(column) < 10 || tableAddress(column[1]) != local || tableAddress(column[2]) != remote {
				continue
			}
			uid, err := strconv.Atoi(column[7])
			return uid, err == nil && column[9] != "0" // no inode: not accepted yet
		}
	}
	return 0, false
}

// tableAddress reads "0100007F:0EBD": 32-bit words in this machine's byte order, then the port. An IPv4
// address in the IPv6 table comes out as IPv4.
func tableAddress(text string) netip.AddrPort {
	host, port, _ := strings.Cut(text, ":")
	raw, _ := hex.DecodeString(host)
	for at := 0; at+4 <= len(raw); at += 4 {
		binary.NativeEndian.PutUint32(raw[at:], binary.BigEndian.Uint32(raw[at:]))
	}
	address, _ := netip.AddrFromSlice(raw)
	number, _ := strconv.ParseUint(port, 16, 16)
	return netip.AddrPortFrom(address.Unmap(), uint16(number))
}
