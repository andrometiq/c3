package main

import (
	"context"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

func TestRecoveredBoardOutputIsNeverReplayedAsDM(t *testing.T) {
	t.Setenv("GROK_HOME", t.TempDir())
	t.Setenv("GROK_SESSION_ID", "")
	t.Setenv("C3_GROK_SESSION_ID", "")
	t.Setenv("C3_GROK_CWD", t.TempDir())
	adaptertest.RunRecoveredBoardOutput(t, func() (*adaptercore.Session, func(context.Context)) {
		a := newAdapter()
		return &a.Session, func(ctx context.Context) { a.fireRecover(ctx, "session-board", "/projects/c3") }
	})
}
