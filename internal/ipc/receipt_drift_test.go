package ipc

import (
	"strings"
	"testing"
)

func TestReceiptShapeHintHostMetadata(t *testing.T) {
	for _, version := range []string{"", "2.1.266\nforged", "/private/path", strings.Repeat("1", 65)} {
		if got := ReceiptHostVersion(version); got != "unknown" {
			t.Fatal(got)
		}
	}
	if ReceiptShapeHint("") != "" {
		t.Fatal("absent diagnostic should be silent")
	}
	want := "3 deliveries in a row were not confirmed by the agent program (version 2.1.266), which may have changed. Messages stay in the queue: tell the agent to call fetch_queue, and update C3 if there is a newer version"
	if ReceiptShapeHint("2.1.266") != want {
		t.Fatal("hint drifted")
	}
}
