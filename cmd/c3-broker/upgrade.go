package main

import (
	"context"
	"fmt"
	"os/exec"
	"strings"

	"github.com/Andrometiq/c3/internal/buildidentity"
	"github.com/Andrometiq/c3/internal/ipc"
)

// A successor starts only after the controlled stop succeeds.
func bounceUpgradeBroker() error {
	stopped, note := stopBrokerForControlledRestartFn()
	if !stopped && note != "" {
		return fmt.Errorf("broker bounce: %s", note)
	}
	ensureBrokerUpFn()
	return nil
}
func sourceBuildFlags(ctx context.Context, dir string) string {
	cmd := exec.CommandContext(ctx, "git", "describe", "--always", "--dirty")
	cmd.Dir = dir
	data, err := cmd.Output()
	build := "dev"
	if err == nil && strings.TrimSpace(string(data)) != "" {
		build = strings.TrimSpace(string(data))
	}
	return "-X " + buildidentity.Symbol + "=" + build
}
func upgradeBuildLabel(s ipc.SessionEntry) string {
	build := s.Build
	if build == "" {
		build = "unknown"
	}
	if s.Stale {
		build += " (stale)"
	}
	return build
}
func fetchUpgradeSessions() ([]ipc.SessionEntry, error) { return fetchSessions(ipc.ListSessionsReq{}) }
