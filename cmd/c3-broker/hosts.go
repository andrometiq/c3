package main

import (
	"fmt"
	"os"

	"github.com/Andrometiq/c3/internal/updater"
)

// hostSpec describes one host C3 connects to. Order matches the shipped
// binary lists (scripts/package.sh, internal/updater, Makefile, setup).
type hostSpec struct {
	id         string               // CLI/session id; adapter binary is "c3-" + id + "-adapter"
	installCmd string               // c3-broker install-* subcommand, if any
	install    func([]string) error // installer handler (exits exitConfig on error)
}

func (h hostSpec) adapter() string { return "c3-" + h.id + "-adapter" }

var hosts = []hostSpec{
	{id: "claude", installCmd: "install-claude-shim", install: runInstallClaudeShim},
	{id: "codex", installCmd: "install-codex-shim", install: runInstallCodexShim},
	{id: "grok", installCmd: "install-grok", install: runInstallGrok},
	{id: "agy", installCmd: "install-agy", install: runInstallAgy},
	{id: "cursor", installCmd: "install-cursor", install: runInstallCursor},
	{id: "dcode", installCmd: "install-dcode", install: runInstallDcode},
	{id: "t3"},
	{id: "desktop", installCmd: "install-desktop", install: runInstallDesktop},
}

func hostByInstallCmd(cmd string) (hostSpec, bool) {
	for _, h := range hosts {
		if h.installCmd != "" && h.installCmd == cmd {
			return h, true
		}
	}
	return hostSpec{}, false
}

// defaultInstallPackages returns the C3 packages installed by setup and /c3:build.
// cmd/codex is omitted: it is an opt-in launcher named like the user's real CLI, and only INSTALL.md §5 may put it on PATH.
func defaultInstallPackages() []string {
	pkgs := make([]string, 0, len(hosts)+3)
	pkgs = append(pkgs, "./cmd/c3-broker")
	for _, h := range hosts {
		pkgs = append(pkgs, "./cmd/"+h.adapter())
	}
	return append(pkgs, "./cmd/claude-shim", "./cmd/migrate-legacy")
}

// checkInstalledBinaries reports the adapter and c3-broker paths on PATH,
// appending .exe on Windows via updater.BinaryFileName.
func checkInstalledBinaries(adapter string) {
	for _, bin := range [][2]string{{"adapter: ", adapter}, {"broker:  ", "c3-broker"}} {
		if p, err := lookPath(updater.BinaryFileName(bin[1])); err != nil {
			fmt.Fprintf(os.Stderr, "warning: %s not on PATH — run: make build && make install\n", bin[1])
		} else {
			fmt.Printf("%s%s\n", bin[0], p)
		}
	}
}
