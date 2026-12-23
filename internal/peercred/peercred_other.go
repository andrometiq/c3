//go:build !linux && !darwin

// Package peercred reads the kernel's record of who is at the other end of a
// connected Unix socket.
package peercred

import (
	"errors"
	"net"
)

// PID returns 0, for the process at the other end is unknown here.
func PID(net.Conn) int { return 0 }

// VerifySameUser always fails here: the peer can't be verified, so callers
// that need it fail closed.
func VerifySameUser(net.Conn) error {
	return errors.New("peercred: peer verification unavailable on this platform")
}

// Peer always fails here, for the same reason.
func Peer(net.Conn) (pid int, uid uint32, err error) {
	return 0, 0, errors.New("peercred: peer verification unavailable on this platform")
}
