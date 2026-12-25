package osutil

import (
	"os"
	"testing"
)

func TestProcessSignalableBasic(t *testing.T) {
	if ProcessSignalable(0) || ProcessSignalable(-1) {
		t.Fatal("non-positive pid reported as signalable")
	}
	if !ProcessSignalable(os.Getpid()) {
		t.Fatalf("current pid %d reported as not signalable", os.Getpid())
	}
	if IsZombie(os.Getpid()) || IsZombie(0) || IsZombie(-1) {
		t.Fatal("live or invalid pid reported as zombie")
	}
}
