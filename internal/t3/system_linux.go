package t3

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

var ownUID, overflowUID = os.Getuid(), "/proc/sys/kernel/overflowuid"

// checkPeer lets a connection through only if the kernel says its other end belongs to this user. Another
// user could hold T3's port while T3 is down. Until a program accepts it, a socket is nobody's, so wait.
func checkPeer(ctx context.Context, connection net.Conn) error {
	near, far := netip.MustParseAddrPort(connection.LocalAddr().String()), netip.MustParseAddrPort(connection.RemoteAddr().String())
	uid, _, known := socketOwner(far, near)
	for end := time.Now().Add(2 * time.Second); !known && ctx.Err() == nil && time.Now().Before(end); uid, _, known = socketOwner(far, near) {
		pause(ctx, 20*time.Millisecond)
	}
	unmapped, err := os.ReadFile(overflowUID) // stands for every user that C3's user namespace doesn't have
	if !known || uid != ownUID || err != nil || strconv.Itoa(uid) == strings.TrimSpace(string(unmapped)) {
		return errStranger
	}
	return nil
}

// lockFolder waits until no other process holds the folder. A lock ends with its process.
func lockFolder(ctx context.Context, folder string) (*os.File, error) {
	file, err := os.Open(folder)
	if err != nil {
		return nil, err
	}
	for end := time.Now().Add(lockLimit); ; pause(ctx, 50*time.Millisecond) {
		if err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
			return file, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) || ctx.Err() != nil || time.Now().After(end) {
			return nil, errors.Join(ctx.Err(), err, file.Close())
		}
	}
}

// socketOwner finds the uid and the inode of the TCP socket on this machine with these two addresses.
func socketOwner(local, remote netip.AddrPort) (uid int, inode string, known bool) {
	for _, path := range []string{"/proc/net/tcp", "/proc/net/tcp6"} {
		table, _ := os.ReadFile(path)
		for line := range strings.Lines(string(table)) {
			column := strings.Fields(line)
			if len(column) < 10 || tableAddress(column[1]) != local || tableAddress(column[2]) != remote {
				continue
			}
			uid, err := strconv.Atoi(column[7])
			return uid, column[9], err == nil && column[9] != "0" // no inode: not accepted yet
		}
	}
	return 0, "", false
}

// ProcessAmong returns the one of pids that is the T3 at this address. A pid file or a process's name could
// be anybody's, so C3 connects and looks which of them holds the other end.
func (s Server) ProcessAmong(ctx context.Context, pids []int) (int, error) {
	base, err := url.Parse(string(s))
	if err == nil {
		_, err = s.address("http", "") // refuses another machine
	}
	if err != nil {
		return 0, err
	}
	connection, err := dialOwn(ctx, "tcp", base.Host)
	if err != nil {
		return 0, err
	}
	defer connection.Close()
	near, far := netip.MustParseAddrPort(connection.LocalAddr().String()), netip.MustParseAddrPort(connection.RemoteAddr().String())
	_, inode, known := socketOwner(far, near)
	for _, pid := range pids {
		folder := fmt.Sprintf("/proc/%d/fd", pid)
		files, _ := os.ReadDir(folder) // another user's: not T3's
		for _, file := range files {
			if target, _ := os.Readlink(filepath.Join(folder, file.Name())); known && target == "socket:["+inode+"]" {
				return pid, nil
			}
		}
	}
	return 0, errors.New("t3: none of these processes is the T3 that C3 uses")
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
