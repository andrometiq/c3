package main

import "testing"

func TestABrokerLeavesOnlyTheScopeOfAnother(t *testing.T) {
	const user = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/"
	for cgroup, want := range map[string]bool{
		user + "app-agents.slice/agent-1.scope\n":               true,
		"1:name=systemd:/x\n" + user + "app-terminal-7.scope\n": true,
		user + "c3-broker-4711.scope\n":                         false,
		user + "c3-broker.service\n":                            false,
		"0::/user.slice/user-1000.slice/session-3.scope\n":      false,
		"0::/\n":                        false,
		"1:cpu:/user@1000/some.scope\n": false,
		"":                              false,
	} {
		if got := isScopeOfOthers(cgroup); got != want {
			t.Errorf("isScopeOfOthers(%q) = %v", cgroup, got)
		}
	}
}
