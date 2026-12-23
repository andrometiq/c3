// Package proctest makes up process trees for tests of who is calling.
package proctest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/hostid"
)

// Process is one made-up process. Only PID, Parent and Name are needed.
type Process struct {
	PID, Parent int
	Name        string
	Started     int64
	Terminal    int
	Program     string   // default: Name
	Arguments   []string // default: Name
	Environment []string // "NAME=value"
	IsHidden    bool     // the system shows no environment and no program
}

// Tree is a folder in the form of Linux's /proc.
func Tree(t *testing.T, processes ...Process) hostid.Proc {
	t.Helper()
	proc := hostid.Proc(t.TempDir())
	if err := os.WriteFile(filepath.Join(string(proc), "uptime"), []byte("5000.00 9000.00\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, process := range processes {
		Set(t, proc, process)
	}
	return proc
}

// Set adds a process, or puts one in the place of another.
func Set(t *testing.T, proc hostid.Proc, process Process) {
	t.Helper()
	folder := filepath.Join(string(proc), fmt.Sprint(process.PID))
	if err := os.RemoveAll(folder); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	if process.Arguments == nil {
		process.Arguments = []string{process.Name}
	}
	if process.Program == "" {
		process.Program = "/usr/bin/" + process.Name
	}
	files := map[string]string{
		"stat": fmt.Sprintf("%d (%s) S %d 7 7 %d -1 4194304 1 0 0 0 0 0 0 0 20 0 1 0 %d 1 1",
			process.PID, process.Name, process.Parent, process.Terminal, process.Started),
		"cmdline": strings.Join(process.Arguments, "\x00") + "\x00",
	}
	if !process.IsHidden {
		files["environ"] = strings.Join(process.Environment, "\x00") + "\x00"
		if err := os.Symlink(process.Program, filepath.Join(folder, "exe")); err != nil {
			t.Skipf("no symbolic links here: %v", err)
		}
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(folder, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
