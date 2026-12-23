package hostid_test

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/hostid"
)

func TestLineageOfARealProcess(t *testing.T) {
	proc := hostid.Proc("/proc")
	before, err := proc.Uptime()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command("sleep", "60")
	child.Env = []string{"T3CODE_THREAD_ID=thread-1"}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	for range 1000 { // Start returns a moment before Linux shows the new program
		if value, _ := proc.Variable(child.Process.Pid, "T3CODE_THREAD_ID"); value == "thread-1" {
			break
		}
		time.Sleep(time.Millisecond)
	}
	after, _ := proc.Uptime()
	// Start returns while the kernel still puts the program in place.
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if value, _ := proc.Variable(child.Process.Pid, "T3CODE_THREAD_ID"); value != "" {
			break
		}
	}
	lineage, err := proc.Lineage(child.Process.Pid)
	if err != nil || len(lineage) < 2 || lineage[0].Name != "sleep" || lineage[1].PID != os.Getpid() || !proc.IsUnchanged(lineage) {
		t.Fatalf("lineage = %+v (%v)", lineage, err)
	}
	if started := lineage[0].Started; started < before-1 || started > after+1 {
		t.Fatalf("started at %d, want between %d and %d", started, before, after)
	}
	if value, known := proc.Variable(child.Process.Pid, "T3CODE_THREAD_ID"); !known || value != "thread-1" {
		t.Fatalf("variable = %q, %v", value, known)
	}
	_ = child.Process.Kill()
	_ = child.Wait()
	if proc.IsUnchanged(lineage) {
		t.Fatal("a process that ended counts as unchanged")
	}
}
