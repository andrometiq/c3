//go:build windows

package autohook

// resolveTrustedAgyAdapterBinary fails closed on Windows: Windows resolves
// unqualified executables in the command's CWD before PATH, so without Windows
// ACL and CWD-shadowing verification, `c3-agy-adapter register` falls back to
// normal approval escalation.
func resolveTrustedAgyAdapterBinary(agyHookInput) bool {
	return false
}

func isTrustedDirChain(string) bool {
	return false
}
