package main

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

func TestRecoveredBoardOutputIsNeverReplayedAsDM(t *testing.T) {
	t.Setenv("C3_ALLOW_HEADLESS_ATTACH", "1")
	for _, key := range []string{"CURSOR_CONVERSATION_ID", "CURSOR_AGENT_CONVERSATION_ID", "CURSOR_CHAT_ID"} {
		t.Setenv(key, "")
	}
	t.Setenv("C3_CURSOR_CWD", t.TempDir())
	adaptertest.RunRecoveredBoardOutput(t, func() (*adaptercore.Session, func(context.Context)) {
		a := newAdapter()
		return &a.Session, func(ctx context.Context) { a.fireRecover(ctx, "session-board", "/projects/c3") }
	})
}
