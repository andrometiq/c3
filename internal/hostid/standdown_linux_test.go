package hostid_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/hostid"
)

// It asks itself again as a real process below a shell that is named as T3 is.
func TestDirectAdaptersStandDownOnlyInsideT3(t *testing.T) {
	if os.Getenv("TEST_IS_BELOW_T3") != "" {
		fmt.Println("stands down:", hostid.StandsDownForT3())
		return
	}
	t3 := filepath.Join(t.TempDir(), "t3")
	if err := os.Symlink("/bin/sh", t3); err != nil {
		t.Fatal(err)
	}
	for name, test := range map[string]struct {
		parent, argument string
		isOn, want       bool
	}{
		"inside T3":                   {parent: t3, isOn: true, want: true},
		"inside T3, with support off": {parent: t3},
		"elsewhere":                   {parent: "/bin/sh", isOn: true, want: hostid.Proc("/proc").IsInsideT3(os.Getpid())},
		"inside T3, after an upgrade": {parent: t3, argument: "--mcp-resume", isOn: true},
	} {
		t.Run(name, func(t *testing.T) {
			state := t.TempDir()
			if test.isOn {
				if err := os.MkdirAll(filepath.Join(state, "c3", "t3"), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(state, "c3", "t3", "on"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			command := exec.Command(test.parent, "-c", `"$0" "$@"; exit $?`, os.Args[0], "-test.run=^TestDirectAdaptersStandDownOnlyInsideT3$", "--", test.argument)
			command.Env = append(os.Environ(), "TEST_IS_BELOW_T3=1", "XDG_STATE_HOME="+state)
			out, err := command.CombinedOutput()
			if err != nil || !strings.Contains(string(out), fmt.Sprintln("stands down:", test.want)) {
				t.Fatalf("%s (%v), want %v", out, err, test.want)
			}
		})
	}
}
