package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestCommandsAreThoseOfTheThreadsFolder(t *testing.T) {
	const here = `"slashCommands":[{"name":"goal","description":"Set a goal","input":{"hint":"<goal>"}},{"name":"stop"}],
		"skills":[{"name":"draw","description":"Long","shortDescription":"Draw","enabled":true},{"name":"goal","enabled":true},{"name":"off","enabled":false},{"name":"hidden","enabled":true,"userInvocable":false}]`
	for name, test := range map[string]struct{ provider, want string }{
		"the folder's": {`"slashCommands":[{"name":"machine"}],"workspaceSnapshots":[{"cwd":"/other","slashCommands":[{"name":"other"}]},{"cwd":"/work",` + here + `}]`,
			"/goal,Set a goal,<goal>,true|/stop,,,true|$draw,Draw,,false|"},
		"the machine's": {`"slashCommands":[{"name":"machine"}],"workspaceSnapshots":[{"cwd":"/other","slashCommands":[{"name":"other"}]}]`, "/machine,,,true|"},
		"none":          {`"slashCommands":[]`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			server := newFakeT3()
			server.lists = map[string]string{"server.refreshProviders": `{"providers":[{"instanceId":"other","slashCommands":[{"name":"wrong"}]},{"instanceId":"claude",` + test.provider + `}]}`}
			server.providers, server.projection = statusProviders, statusProjectionText
			m := aMember(t)
			m.server = server
			m.members[threadID] = m
			answer, err := m.runner.answer(t.Context(), ipc.T3Request{Action: ipc.T3Commands, ThreadID: threadID})
			if err != nil || answer.Status == nil {
				t.Fatalf("no commands: %v", err)
			}
			var got string
			for _, one := range answer.Commands {
				got += fmt.Sprintf("%s,%s,%s,%v|", one.Name, one.Description, one.Hint, one.Waits)
			}
			if got != test.want || strings.Join(answer.Own, " ") != "stop now new clear model effort options web" {
				t.Errorf("%s, and C3's own %v", got, answer.Own)
			}
			if calls := fmt.Sprint(server.taken()); !strings.Contains(calls, "map[cwd:/work instanceId:claude]") {
				t.Errorf("T3 was asked for %s", calls)
			}
		})
	}
}
