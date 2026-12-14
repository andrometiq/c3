//go:build !linux && !darwin && !windows

package hostid

// ProcessKey is unavailable on unsupported platforms.
func ProcessKey(int) (string, bool) {
	return "", false
}
