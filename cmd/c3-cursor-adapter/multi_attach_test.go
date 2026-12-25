package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
)

func TestMultiRouteToolSchemas(t *testing.T) {
	adaptertest.RunMultiRouteToolSchemas(t, newAdapter().buildMCPServer())
}
