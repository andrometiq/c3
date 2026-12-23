package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

func TestStandsDownInsideT3(t *testing.T) {
	adaptertest.StandsDownInsideT3(t, run)
}
