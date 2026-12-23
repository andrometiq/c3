package main

import (
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/osutil"
)

var reloadSignalFn = osutil.SignalReload

func runReloadConfig(args []string) error {
	if len(args) > 0 {
		return fmt.Errorf("unexpected argument %q", args[0])
	}
	return reloadConfig(os.Stdout)
}

func reloadConfig(out io.Writer) error {
	pidPath, err := broker.PidFilePath()
	if err != nil {
		return fmt.Errorf("resolve broker pid file: %w", err)
	}
	if singletonLockFree(pidPath) {
		if !brokerReachable() {
			fmt.Fprintln(out, "no running broker; mappings.json will load when one starts")
			return nil
		}
		return fmt.Errorf("REFUSED: running broker pid file %s is missing or unlocked; restart the broker instead", pidPath)
	}

	data, err := os.ReadFile(pidPath)
	if err != nil {
		return fmt.Errorf("read broker pid file %s: %w", pidPath, err)
	}
	rawPID := strings.TrimSpace(string(data))
	pid, err := strconv.Atoi(rawPID)
	if err != nil || pid <= 1 || !osutil.ProcessSignalable(pid) {
		return fmt.Errorf("REFUSED: running broker pid %q is invalid or not signalable", rawPID)
	}

	capsPath, err := broker.CapsFilePath()
	if err != nil {
		return fmt.Errorf("resolve broker caps file: %w", err)
	}
	capsData, err := os.ReadFile(capsPath)
	if err != nil || !hasCapability(string(capsData), "sighup-reload") {
		return fmt.Errorf("REFUSED: running broker does not advertise sighup-reload (caps file %s missing or lacks sighup-reload); sending SIGHUP would kill it — restart the broker instead", capsPath)
	}

	if err := reloadSignalFn(pid); err != nil {
		return err
	}
	fmt.Fprintln(out, "SIGHUP sent — broker will re-read mappings.json")
	return nil
}

func hasCapability(caps, want string) bool {
	for _, line := range strings.Split(caps, "\n") {
		if strings.TrimRight(line, "\r") == want {
			return true
		}
	}
	return false
}
