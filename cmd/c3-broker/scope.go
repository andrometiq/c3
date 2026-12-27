package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3dir"
)

const scopePrefix = "c3-broker-"

// leaveScope is a seam for tests, whose own process must stay where it is.
var leaveScope = moveToOwnScope

// moveToOwnScope takes a broker that an agent or a terminal has started out of that one's systemd scope. systemd ends
// everything in a scope together with it, also what has a session of its own.
func moveToOwnScope() {
	own, _ := os.ReadFile("/proc/self/cgroup")
	if !isScopeOfOthers(string(own)) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pid := fmt.Sprint(os.Getpid())
	order := exec.CommandContext(ctx, "busctl", "--user", "call", "org.freedesktop.systemd1", "/org/freedesktop/systemd1",
		"org.freedesktop.systemd1.Manager", "StartTransientUnit", "ssa(sv)a(sa(sv))", scopePrefix+pid+".scope", "fail",
		"2", "Description", "s", "C3 broker", "PIDs", "au", "1", pid, "0")
	order.Env = append(os.Environ(), "XDG_RUNTIME_DIR="+c3dir.UserRuntime()) // some agents take it from what they start
	out, err := order.CombinedOutput()
	for err == nil { // systemd only takes the order; a helper started before it is carried out would stay behind
		now, _ := os.ReadFile("/proc/self/cgroup")
		if !isScopeOfOthers(string(now)) {
			return
		}
		select {
		case <-ctx.Done():
			err = ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	log.Printf("c3-broker: still in the scope of what started it, and ends with that: %v %s", err, strings.TrimSpace(string(out)))
}

// isScopeOfOthers reads /proc/self/cgroup. A service stays, as systemd restarts it by itself, and so does a login, which
// by default doesn't end what was started in it.
func isScopeOfOthers(cgroups string) bool {
	for line := range strings.Lines(cgroups) {
		if cgroup, isV2 := strings.CutPrefix(strings.TrimSpace(line), "0::"); isV2 {
			unit := path.Base(cgroup)
			return strings.Contains(cgroup, "/user@") && strings.HasSuffix(unit, ".scope") && !strings.HasPrefix(unit, scopePrefix)
		}
	}
	return false
}
