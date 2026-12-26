package main

import (
	"fmt"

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
