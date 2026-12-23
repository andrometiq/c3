//go:build !linux

package t3

import (
	"context"
	"net"
)

// checkPeer refuses every connection here: C3 can't yet ask this system who owns the other end, and while
// T3 is down another user of the machine could take its port and be sent the key.
func checkPeer(context.Context, net.Conn) error { return errStranger }
