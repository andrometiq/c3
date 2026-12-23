//go:build !linux

package t3

import (
	"context"
	"errors"
	"net"
	"os"
)

// checkPeer refuses every connection here: C3 can't yet ask this system who owns the other end, and while
// T3 is down another user of the machine could take its port and be sent the key.
func checkPeer(context.Context, net.Conn) error { return errStranger }

// lockFolder fails as well, so no key is made where C3 couldn't use it.
func lockFolder(context.Context, string) (*os.File, error) { return nil, errors.ErrUnsupported }

// ProcessAmong finds nobody: C3 can't connect to T3 here either.
func (Server) ProcessAmong(context.Context, []int) (int, error) { return 0, errors.ErrUnsupported }
