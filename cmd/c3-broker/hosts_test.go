package main

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/updater"
)

func readRepoFile(t *testing.T, rel ...string) string {
	t.Helper()
	path := filepath.Join(append([]string{"..", ".."}, rel...)...)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func TestHostsTable(t *testing.T) {
	seen := map[string]bool{}
	for _, h := range hosts {
		if h.id == "" || seen[h.id] {
			t.Fatalf("invalid or duplicate host id %q", h.id)
		}
		seen[h.id] = true
		if (h.installCmd == "") != (h.install == nil) {
			t.Fatalf("host %q: installCmd=%q and install=%v must be set together", h.id, h.installCmd, h.install != nil)
		}
		if h.installCmd != "" {
			if got, ok := hostByInstallCmd(h.installCmd); !ok || got.id != h.id {
				t.Fatalf("hostByInstallCmd(%q) = (%q, %v), want %q", h.installCmd, got.id, ok, h.id)
			}
		}
	}
	for _, c := range []HostCLI{HostClaude, HostCodex, HostAgy} {
		if c.String() != string(c) {
			t.Fatalf("%q.String() = %q, want %q", string(c), c.String(), string(c))
		}
	}
	for _, c := range []HostCLI{HostUnknown, HostCLI("other")} {
		if c.String() != "unknown" {
			t.Fatalf("%q.String() = %q, want unknown", string(c), c.String())
		}
	}
}

// defaultInstallPackages returns the core C3 packages installed by `make install`
// and `/c3:build` (omitting the opt-in PATH-shadowing cmd/codex launcher).
func defaultInstallPackages() []string {
	pkgs := make([]string, 0, len(hosts)+3)
	pkgs = append(pkgs, "./cmd/c3-broker")
	for _, h := range hosts {
		pkgs = append(pkgs, "./cmd/"+h.adapter())
	}
	return append(pkgs, "./cmd/claude-shim", "./cmd/migrate-legacy")
}

func TestHostsMatchPackagingAndScripts(t *testing.T) {
	shipped := []string{"c3-broker"}
	for _, h := range hosts {
		shipped = append(shipped, h.adapter())
	}
	shipped = append(shipped, "codex", "claude-shim", "migrate-legacy")
	corePkgs := defaultInstallPackages()
	coreBins := make([]string, len(corePkgs))
	for i, pkg := range corePkgs {
		coreBins[i] = strings.TrimPrefix(pkg, "./cmd/")
	}

	if !slices.Equal(updater.BinaryNames, shipped) {
		t.Fatalf("updater.BinaryNames = %v, want %v", updater.BinaryNames, shipped)
	}

	pkgSh := readRepoFile(t, "scripts", "package.sh")
	m := regexp.MustCompile(`(?m)^BINS="([^"]*)"`).FindStringSubmatch(pkgSh)
	if m == nil || !slices.Equal(strings.Fields(m[1]), shipped) {
		t.Fatalf("scripts/package.sh BINS mismatch: got %v, want %v", m, shipped)
	}

	mk := readRepoFile(t, "Makefile")
	var mkBuild []string
	for _, match := range regexp.MustCompile(`\$\(BIN_DIR\)/(\S+)\s+\./cmd/(\S+)`).FindAllStringSubmatch(mk, -1) {
		if match[1] != match[2] {
			t.Fatalf("Makefile build mismatch: %s vs %s", match[1], match[2])
		}
		mkBuild = append(mkBuild, match[1])
	}
	if !slices.Equal(mkBuild, shipped) {
		t.Fatalf("Makefile build = %v, want %v", mkBuild, shipped)
	}
	instBlock := regexp.MustCompile(`(?m)^install:\n((?:\t.*\n)+)`).FindStringSubmatch(mk)
	if instBlock == nil {
		t.Fatal("Makefile: install target not found")
	}
	if got := regexp.MustCompile(`\./cmd/\S+`).FindAllString(instBlock[1], -1); !slices.Equal(got, corePkgs) {
		t.Fatalf("Makefile install = %v, want %v", got, corePkgs)
	}

	entries, err := os.ReadDir(filepath.Join("..", "..", "cmd"))
	if err != nil {
		t.Fatal(err)
	}
	var cmdDirs []string
	for _, e := range entries {
		if e.IsDir() {
			cmdDirs = append(cmdDirs, e.Name())
		}
	}
	wantDirs := slices.Clone(shipped)
	slices.Sort(wantDirs)
	if !slices.Equal(cmdDirs, wantDirs) {
		t.Fatalf("cmd/ dirs = %v, want %v", cmdDirs, wantDirs)
	}

	loopRe := regexp.MustCompile(`for b in (c3-broker[^;]+); do`)
	for _, doc := range [][]string{{"INSTALL.md"}, {"docs", "INSTALL.md"}} {
		text := readRepoFile(t, doc...)
		found := loopRe.FindStringSubmatch(text)
		if found == nil {
			t.Fatalf("%s: prebuilt binary loop not found", filepath.Join(doc...))
		}
		got := strings.Fields(strings.ReplaceAll(found[1], "\\", " "))
		if !slices.Equal(got, coreBins) {
			t.Fatalf("%s prebuilt binary loop = %v, want %v", filepath.Join(doc...), got, coreBins)
		}
	}
}

func TestCheckInstalledBinaries(t *testing.T) {
	capture := func(fn func()) (string, string) {
		outR, outW, _ := os.Pipe()
		errR, errW, _ := os.Pipe()
		origOut, origErr := os.Stdout, os.Stderr
		os.Stdout, os.Stderr = outW, errW
		func() {
			defer func() { os.Stdout, os.Stderr = origOut, origErr }()
			fn()
		}()
		_ = outW.Close()
		_ = errW.Close()
		outB, _ := io.ReadAll(outR)
		errB, _ := io.ReadAll(errR)
		_ = outR.Close()
		_ = errR.Close()
		return string(outB), string(errB)
	}

	dir := t.TempDir()
	t.Setenv("PATH", dir)
	out, errOut := capture(func() { checkInstalledBinaries("c3-agy-adapter") })
	wantErr := "warning: c3-agy-adapter not on PATH — run: make build && make install\n" +
		"warning: c3-broker not on PATH — run: make build && make install\n"
	if out != "" || errOut != wantErr {
		t.Fatalf("missing PATH: stdout=%q stderr=%q, want stderr=%q", out, errOut, wantErr)
	}

	adapterFile := filepath.Join(dir, updater.BinaryFileName("c3-agy-adapter"))
	brokerFile := filepath.Join(dir, updater.BinaryFileName("c3-broker"))
	for _, p := range []string{adapterFile, brokerFile} {
		if err := os.WriteFile(p, []byte("x"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	out, errOut = capture(func() { checkInstalledBinaries("c3-agy-adapter") })
	wantOut := "adapter: " + adapterFile + "\nbroker:  " + brokerFile + "\n"
	if out != wantOut || errOut != "" {
		t.Fatalf("present PATH: stdout=%q stderr=%q, want stdout=%q", out, errOut, wantOut)
	}
}
