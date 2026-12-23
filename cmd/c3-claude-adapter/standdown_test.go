package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

func TestStandsDownInsideT3(t *testing.T) {
	isolateAdapterTest(t)
	adaptertest.StandsDownInsideT3(t, run)
}
