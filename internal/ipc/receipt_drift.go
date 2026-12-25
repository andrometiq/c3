package ipc

// ReceiptHostVersion keeps host-supplied metadata bounded and safe in plain
// logs/status. An unavailable version is explicit, never guessed from fixtures.
func ReceiptHostVersion(version string) string {
	if version == "" || len(version) > 64 {
		return "unknown"
	}
	for _, c := range version {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' || c == '_') {
			return "unknown"
		}
	}
	return version
}

// ReceiptShapeHint is for users, in status and the log. What a maintainer does
// about it is in docs/DEBUGGING.md.
func ReceiptShapeHint(host string) string {
	if host == "" {
		return ""
	}
	return "3 deliveries in a row were not confirmed by the agent program (version " + ReceiptHostVersion(host) +
		"), which may have changed. Messages stay in the queue: tell the agent to call fetch_queue, and update C3 if there is a newer version"
}
