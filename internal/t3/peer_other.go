//go:build !linux

package t3

import (
	"context"
	"net"
)

// checkPeer checks nothing here: C3 can't yet ask this system who owns the other end. While T3 is down,
// another user of the machine who takes its port would be sent the key.
func checkPeer(context.Context, net.Conn) error { return nil }
