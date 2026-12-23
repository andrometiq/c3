package main

import (
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestPairPrintsTheCodeOrThatTheOwnerWasAsked(t *testing.T) {
	if got := pairText(ipc.PairModeReplyMsg{OK: true, Target: "dm", Code: "1234", TTLSec: 600}); !strings.Contains(got, "`1234`") {
		t.Errorf("with a code: %q", got)
	}
	if got := pairText(ipc.PairModeReplyMsg{OK: true, Target: "group", ChatID: -300, Code: "1234", TTLSec: 600}); !strings.Contains(got, "`1234`") || !strings.Contains(got, "not as an anonymous admin") {
		t.Errorf("for a group: %q", got)
	}
	if got := pairText(ipc.PairModeReplyMsg{OK: true, Target: "dm", Text: "Asked the owner."}); got != "Asked the owner." {
		t.Errorf("without one: %q", got)
	}
}
