package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

const recoveryTestSID = "conv-recovery"

// newRecoveryAdapter builds an adapter wired to a broker pipe whose frames the
// returned PipeBroker reads, with a deterministic conversation id.
func newRecoveryAdapter(t *testing.T) (*adapter, *adaptertest.PipeBroker) {
	t.Helper()
	t.Setenv("CURSOR_CONVERSATION_ID", recoveryTestSID)
	t.Setenv("C3_CURSOR_CWD", t.TempDir())
	a := newAdapter()
	return a, adaptertest.NewPipeBroker(t, &a.Session)
}

func TestToolAttach_IsNotAnsweredBeforeThisSessionsIdentityIsSettled(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunAttachWaitsForIdentity(t, &a.Session, broker, a.trySessionRecover, a.toolAttach, nil)
}

func TestToolAttach_BareIdentityTimeoutRefusesWithoutBrokerWrite(t *testing.T) {
	a, broker := newRecoveryAdapter(t)
	adaptertest.RunBareAttachTimeoutRefuses(t, &a.Session, broker, a.toolAttach)
}
