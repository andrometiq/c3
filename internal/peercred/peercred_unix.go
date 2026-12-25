//go:build linux || darwin

// Package peercred reads the kernel's record of who is at the other end of a
// connected Unix socket.
package peercred

import (
	"errors"
	"net"
	"os"
)

// PID returns the process at the other end of conn, or 0 when the kernel can't tell.
func PID(conn net.Conn) int {
	pid, _, err := Peer(conn)
	if err != nil {
		return 0
	}
	return pid
}

// Peer returns the pid and uid of the process that connected conn, a Unix socket.
// It reads the connected descriptor, not the socket's path, so a substituted path
// can't pass.
func Peer(conn net.Conn) (pid int, uid uint32, err error) {
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return 0, 0, errors.New("peercred: not a unix socket")
	}
	raw, err := unixConn.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	controlErr := raw.Control(func(fd uintptr) { pid, uid, err = Identity(int(fd)) })
	return pid, uid, errors.Join(controlErr, err)
}

// VerifySameUser fails unless conn is a Unix socket whose peer runs as this
// process's user.
func VerifySameUser(conn net.Conn) error {
	return verifySameUser(conn, uint32(os.Getuid()))
}

func verifySameUser(conn net.Conn, selfUID uint32) error {
	_, uid, err := Peer(conn)
	if err != nil {
		return err
	}
	if uid != selfUID {
		return errors.New("peercred: peer is not this user")
	}
	return nil
}
