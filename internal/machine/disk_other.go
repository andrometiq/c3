//go:build !linux && !darwin

package machine

func readDisk(string) (Disk, bool) { return Disk{}, false }
