package main

import (
	"os"
	"strings"

	"github.com/Andrometiq/c3/internal/hostid"
)

const headlessAttachDisabledMessage = "attach is disabled for a non-interactive agy run (-p / --print / --prompt); set C3_ALLOW_HEADLESS_ATTACH=1 to allow"

// agyAncestorCommandLines is replaceable in tests. Where the parents can't be read
// there are none.
var agyAncestorCommandLines = func() [][]string {
	return hostid.PlatformProcReaders().ParentCommandLines(os.Getpid())
}

// isAgyPrintFlag reports whether argument selects agy's print (headless) mode
// in any spelling its flag parser takes: `agy --help` lists -p and --prompt as
// aliases of --print, and the parser accepts one or two dashes with an
// optional =value. --prompt-interactive (-i) stays interactive and
// --print-timeout only bounds a print run, so neither counts on its own.
func isAgyPrintFlag(argument string) bool {
	if !strings.HasPrefix(argument, "-") {
		return false
	}
	name, _, _ := strings.Cut(strings.TrimLeft(argument, "-"), "=")
	switch name {
	case "p", "print", "prompt":
		return true
	}
	return false
}

// headlessAgyRun reports an Antigravity CLI parent carrying a non-interactive
// print flag (-p / --print / --prompt). The returned command line is bounded
// for safe single-line logging. Set C3_ALLOW_HEADLESS_ATTACH=1 to explicitly
// opt in. Platforms without readable ancestor command lines yield (false, "").
func headlessAgyRun() (bool, string) {
	if os.Getenv("C3_ALLOW_HEADLESS_ATTACH") == "1" {
		return false, ""
	}
	for _, arguments := range agyAncestorCommandLines() {
		if len(arguments) == 0 {
			continue
		}
		if !isAgyProcessName(arguments[0]) {
			continue
		}
		for _, argument := range arguments[1:] {
			if !isAgyPrintFlag(argument) {
				continue
			}
			commandLine := strings.Join(arguments, " ")
			if len(commandLine) > 200 {
				commandLine = commandLine[:200]
			}
			return true, commandLine
		}
	}
	return false, ""
}
