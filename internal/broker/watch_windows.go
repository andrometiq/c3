//go:build windows

package broker

import "os"

// inodeOf: Windows doesn't say it here, so size and time have to do.
func inodeOf(os.FileInfo) uint64 { return 0 }
