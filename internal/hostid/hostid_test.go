package hostid

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"testing"
)

type syntheticProc struct {
	args   []string
	parent int
}

func syntheticReaders(tree map[int]syntheticProc) ProcReaders {
	return ProcReaders{
		Cmdline: func(pid int) ([]string, bool) { p, ok := tree[pid]; return p.args, ok },
		PPID:    func(pid int) (int, bool) { p, ok := tree[pid]; return p.parent, ok },
	}
}

func TestIdentifiedClaudeHost(t *testing.T) {
	for _, tc := range []struct {
		name string
		tree map[int]syntheticProc
		want int
	}{
		{"claude ancestor", map[int]syntheticProc{10: {[]string{"sh"}, 20}, 20: {[]string{"/bin/claude"}, 1}}, 20},
		{"nearest host", map[int]syntheticProc{10: {[]string{"claude"}, 20}, 20: {[]string{"claude"}, 1}}, 10},
		{"shells and adapter only", map[int]syntheticProc{10: {[]string{"c3-claude-adapter"}, 20}, 20: {[]string{"sh"}, 1}}, 0},
		{"node install", map[int]syntheticProc{10: {[]string{"sh"}, 20}, 20: {[]string{"node", "/opt/node_modules/@anthropic-ai/claude-code/cli.js"}, 1}}, 20},
		{"unreadable cmdline", map[int]syntheticProc{10: {[]string{"sh"}, 20}}, 0},
		{"uncertain node", map[int]syntheticProc{10: {[]string{"node", "--unknown", "claude"}, 20}, 20: {[]string{"claude"}, 1}}, 0},
		{"cycle", map[int]syntheticProc{10: {[]string{"sh"}, 20}, 20: {[]string{"sh"}, 10}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pid, ok := IdentifiedClaudeHost(10, syntheticReaders(tc.tree))
			if pid != tc.want || ok != (tc.want != 0) {
				t.Fatalf("host=(%d,%v), want %d", pid, ok, tc.want)
			}
		})
	}
	if pid, ok := IdentifiedClaudeHost(1, ProcReaders{}); pid != 0 || ok {
		t.Fatal("identified init")
	}
	if pid, ok := IdentifiedClaudeHost(10, ProcReaders{}); pid != 0 || ok {
		t.Fatal("identified without readers")
	}
	r := syntheticReaders(map[int]syntheticProc{10: {[]string{"sh"}, 1}})
	if got := OwningClaudePID(10, r); got != 10 {
		t.Fatalf("socket caller lost parent fallback: %d", got)
	}
	r.PPID = func(int) (int, bool) { return 0, false }
	if pid, ok := IdentifiedClaudeHost(10, r); pid != 0 || ok {
		t.Fatal("identified through unreadable parent")
	}
	r = ProcReaders{Cmdline: func(int) ([]string, bool) { return []string{"sh"}, true }, PPID: func(pid int) (int, bool) { return pid + 1, true }}
	if pid, ok := IdentifiedClaudeHost(10, r); pid != 0 || ok {
		t.Fatal("unbounded walk identified host")
	}
}

func syntheticStat(start string) string {
	fields := []string{"S", "1"}
	for field := 5; field <= 21; field++ {
		fields = append(fields, fmt.Sprint(field))
	}
	fields = append(fields, start, "23")
	return "1234 (weird (comm) x) " + strings.Join(fields, " ")
}

func TestProcStartTime(t *testing.T) {
	for _, tc := range []struct {
		name, stat       string
		readable, wantOK bool
	}{
		{"spaces and parentheses", syntheticStat("424242"), true, true},
		{"missing", "", false, false},
		{"no comm terminator", "1234 malformed", true, false},
		{"short", "1234 (comm) S 1", true, false},
		{"not numeric", syntheticStat("bad"), true, false},
		{"negative", syntheticStat("-1"), true, false},
		{"overflow", syntheticStat("99999999999999999999999"), true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := procStartTime(1234, func(path string) ([]byte, error) {
				if path != "/proc/1234/stat" {
					t.Fatalf("unexpected read: %s", path)
				}
				if !tc.readable {
					return nil, os.ErrNotExist
				}
				return []byte(tc.stat), nil
			})
			if ok != tc.wantOK || (ok && got != 424242) {
				t.Fatalf("start=(%d,%v)", got, ok)
			}
		})
	}
}

func TestBootID8(t *testing.T) {
	for _, tc := range []struct {
		id   string
		want bool
	}{
		{"abcdef12-3456-7890-abcd-ef1234567890\n", true},
		{"ABCDEF12-3456-7890-abcd-ef1234567890", true},
		{"abcdef12", false},
		{"abcdef12_3456-7890-abcd-ef1234567890", false},
		{"abcdef12-3456-7890-abcd-ef123456789z", false},
	} {
		got, ok := bootID8(func(string) ([]byte, error) { return []byte(tc.id), nil })
		if ok != tc.want || (ok && got != "abcdef12") {
			t.Fatalf("boot %q=(%q,%v)", tc.id, got, ok)
		}
	}
	if got, ok := bootID8(func(string) ([]byte, error) { return nil, os.ErrPermission }); got != "" || ok {
		t.Fatal("accepted unreadable boot id")
	}
}

func TestOwnerKey(t *testing.T) {
	for _, failure := range []string{"", "host", "stat", "boot", "malformed stat", "malformed boot"} {
		t.Run("failure="+failure, func(t *testing.T) {
			args := []string{"claude"}
			if failure == "host" {
				args = []string{"sh"}
			}
			r := syntheticReaders(map[int]syntheticProc{10: {[]string{"sh"}, 1234}, 1234: {args, 1}})
			r.ReadFile = func(path string) ([]byte, error) {
				switch path {
				case "/proc/1234/stat":
					if failure == "stat" {
						return nil, os.ErrNotExist
					}
					if failure == "malformed stat" {
						return []byte("bad"), nil
					}
					return []byte(syntheticStat("424242")), nil
				case "/proc/sys/kernel/random/boot_id":
					if failure == "boot" {
						return nil, os.ErrPermission
					}
					if failure == "malformed boot" {
						return []byte("bad"), nil
					}
					return []byte("abcdef12-3456-7890-abcd-ef1234567890"), nil
				default:
					t.Fatalf("unexpected read: %s", path)
					return nil, os.ErrNotExist
				}
			}
			got, ok := OwnerKey(10, r)
			if failure == "" && runtime.GOOS == "linux" {
				if !ok || got != "host_abcdef12_1234_424242" {
					t.Fatalf("key=(%q,%v)", got, ok)
				}
			} else if ok || got != "" {
				t.Fatalf("failure did not close: (%q,%v)", got, ok)
			}
		})
	}
}

func TestProcessKey(t *testing.T) {
	read := func(start string) func(string) ([]byte, error) {
		return func(path string) ([]byte, error) {
			switch path {
			case "/proc/1234/stat":
				return []byte(syntheticStat(start)), nil
			case "/proc/sys/kernel/random/boot_id":
				return []byte("abcdef12-3456-7890-abcd-ef1234567890"), nil
			}
			return nil, os.ErrNotExist
		}
	}
	got, ok := processKey(1234, read("424242"))
	if runtime.GOOS != "linux" {
		if ok {
			t.Fatalf("non-Linux key = %q", got)
		}
		return
	}
	if !ok || got != "abcdef12_1234_424242" {
		t.Fatalf("key=(%q,%v)", got, ok)
	}
	// A later process reusing pid 1234 has another start time, so another key.
	if again, _ := processKey(1234, read("999999")); again == got {
		t.Fatalf("pid reuse kept the key %q", again)
	}
	if k, ok := processKey(1, read("1")); ok {
		t.Fatalf("init got a key %q", k)
	}
	if k, ok := processKey(77, read("1")); ok {
		t.Fatalf("missing process got a key %q", k)
	}
}

func TestFormatDarwinUUIDProcessKey(t *testing.T) {
	got, ok := formatDarwinUUIDProcessKey(1234, "A1B2C3D4-E5F6-7890-ABCD-EF0123456789\x00", 1700000500, 654321)
	if !ok || got != "darwin_a1b2c3d4_1234_1700000500_654321" {
		t.Fatalf("darwin uuid key = (%q, %v)", got, ok)
	}
	if again, _ := formatDarwinUUIDProcessKey(1234, "a1b2c3d4-e5f6-7890-abcd-ef0123456789", 1700000999, 0); again == got {
		t.Fatalf("pid reuse kept darwin uuid key %q", again)
	}
	if reboot, _ := formatDarwinUUIDProcessKey(1234, "deadbeef-e5f6-7890-abcd-ef0123456789", 1700000500, 654321); reboot == got {
		t.Fatalf("reboot kept darwin uuid key %q", reboot)
	}
	for _, tc := range []struct {
		pid  int
		uuid string
		sec  int64
		usec int64
	}{
		{1, "a1b2c3d4-e5f6-7890-abcd-ef0123456789", 1700000500, 0},
		{1234, "", 1700000500, 0},
		{1234, "not-a-uuid", 1700000500, 0},
		{1234, "zzzzzzzz-e5f6-7890-abcd-ef0123456789", 1700000500, 0},
		{1234, "a1b2c3d4-e5f6-7890-abcd-ef0123456789", 0, 0},
		{1234, "a1b2c3d4-e5f6-7890-abcd-ef0123456789", 1700000500, -1},
	} {
		if k, ok := formatDarwinUUIDProcessKey(tc.pid, tc.uuid, tc.sec, tc.usec); ok {
			t.Fatalf("invalid darwin uuid input %+v yielded key %q", tc, k)
		}
	}
}

func TestFormatDarwinProcessKey(t *testing.T) {
	got, ok := formatDarwinProcessKey(1234, 1700000000, 123456, 1700000500, 654321)
	if !ok || got != "darwin_1700000000_123456_1234_1700000500_654321" {
		t.Fatalf("darwin key = (%q, %v)", got, ok)
	}
	if again, _ := formatDarwinProcessKey(1234, 1700000000, 123456, 1700000999, 0); again == got {
		t.Fatalf("pid reuse kept darwin key %q", again)
	}
	if reboot, _ := formatDarwinProcessKey(1234, 1700005555, 0, 1700000500, 654321); reboot == got {
		t.Fatalf("reboot kept darwin key %q", reboot)
	}
	for _, bad := range [][5]int64{
		{1, 1700, 0, 1701, 0},
		{1234, 0, 0, 1701, 0},
		{1234, 1700, -1, 1701, 0},
		{1234, 1700, 0, 0, 0},
		{1234, 1700, 0, 1701, -5},
	} {
		if k, ok := formatDarwinProcessKey(int(bad[0]), bad[1], bad[2], bad[3], bad[4]); ok {
			t.Fatalf("invalid darwin input %v yielded key %q", bad, k)
		}
	}
}

func TestFormatWindowsProcessKey(t *testing.T) {
	got, ok := formatWindowsProcessKey(4321, 0x12345678, 0x01d9abcd)
	if !ok || !strings.HasPrefix(got, "win_4321_") {
		t.Fatalf("windows key = (%q, %v)", got, ok)
	}
	if again, _ := formatWindowsProcessKey(4321, 0x12345679, 0x01d9abcd); again == got {
		t.Fatalf("pid reuse kept windows key %q", again)
	}
	if k, ok := formatWindowsProcessKey(1, 1, 1); ok {
		t.Fatalf("pid 1 got windows key %q", k)
	}
	if k, ok := formatWindowsProcessKey(4321, 0, 0); ok {
		t.Fatalf("zero creation time got windows key %q", k)
	}
}

func TestAncestors(t *testing.T) {
	tree := syntheticReaders(map[int]syntheticProc{
		500: {[]string{"c3-cursor-adapter"}, 400},
		400: {[]string{"/bin/sh", "-c", "c3-cursor-adapter"}, 300},
		300: {[]string{"/usr/local/bin/cursor-agent", "--print", "task"}, 200},
		200: {nil, 100},
		100: {[]string{"tmux"}, 90},
		90:  {[]string{"the fifth parent"}, 1},
		70:  {[]string{"an orphan"}, 60},
		20:  {[]string{"sh"}, 30},
		30:  {[]string{"sh"}, 20},
	})
	for _, test := range []struct {
		pid      int
		want     []int
		commands []string
	}{
		{500, []int{500, 400, 300, 200, 100, 90}, []string{"/bin/sh", "/usr/local/bin/cursor-agent", "tmux"}},
		{70, []int{70, 60}, nil}, // 60 can't be read
		{20, []int{20, 30}, []string{"sh"}},
		{1, nil, nil},
	} {
		if got := tree.Ancestors(test.pid); !slices.Equal(got, test.want) {
			t.Errorf("ancestors of %d = %v, want %v", test.pid, got, test.want)
		}
		var commands []string
		for _, arguments := range tree.ParentCommandLines(test.pid) {
			commands = append(commands, arguments[0])
		}
		if !slices.Equal(commands, test.commands) {
			t.Errorf("parents of %d run %q, want %q", test.pid, commands, test.commands)
		}
	}
}

func TestAncestorsOfThisProcess(t *testing.T) {
	if got := PlatformProcReaders().Ancestors(os.Getpid()); len(got) < 2 || got[0] != os.Getpid() || got[1] != os.Getppid() {
		t.Fatalf("ancestors = %v, want this process %d and its parent %d first", got, os.Getpid(), os.Getppid())
	}
}
