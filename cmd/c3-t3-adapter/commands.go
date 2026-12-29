package main

import (
	"cmp"
	"context"

	"github.com/Andrometiq/c3/internal/ipc"
)

// ownCommands are those that command takes from a chat before the agent sees them.
var ownCommands = []string{"stop", "now", "new", "clear", "model", "effort", "options", "web"}

// offered is what an agent takes behind "/" and "$", as T3 lists it for a machine or a folder.
type offered struct {
	SlashCommands, Skills []struct {
		Name, Description, ShortDescription string
		Input                               struct{ Hint string }
		Enabled, UserInvocable              *bool // of a skill; not invocable: only the agent may start it
	}
}

// commands lists what a person can have the thread's agent do, each exactly as it is sent. T3's settings have only the
// machine's list; the folder's own comes with a refresh.
func (r *runner) commands(ctx context.Context, id string, answer *ipc.T3Answer) error {
	m, err := r.member(id)
	if err != nil {
		return err
	}
	folder, err := r.server.Folder(ctx, m.known())
	if err != nil {
		return err
	}
	if answer.Status, err = r.status(ctx, id); err != nil {
		return err
	}
	var told struct {
		Providers []struct {
			InstanceID string
			offered
			WorkspaceSnapshots []struct {
				Cwd string
				offered
			}
		}
	}
	err = r.server.Call(ctx, "server.refreshProviders", map[string]any{"instanceId": answer.Status.Instance, "cwd": folder}, &told)
	var list offered
	for _, provider := range told.Providers {
		if provider.InstanceID == answer.Status.Instance {
			list = provider.offered
			for _, snapshot := range provider.WorkspaceSnapshots {
				if snapshot.Cwd == folder {
					list = snapshot.offered
				}
			}
		}
	}
	answer.Own = ownCommands
	isCommand, isOff := map[string]bool{}, func(flag *bool) bool { return flag != nil && !*flag }
	for _, one := range list.SlashCommands {
		isCommand[one.Name] = true
		answer.Commands = append(answer.Commands, ipc.AgentCommand{Name: "/" + one.Name, Description: one.Description, Hint: one.Input.Hint, Waits: true})
	}
	for _, one := range list.Skills {
		if !isCommand[one.Name] && !isOff(one.Enabled) && !isOff(one.UserInvocable) {
			answer.Commands = append(answer.Commands, ipc.AgentCommand{Name: "$" + one.Name, Description: cmp.Or(one.ShortDescription, one.Description)})
		}
	}
	return err
}
