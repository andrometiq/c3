package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

const headlessAttachDisabledMessage = "attach is disabled for a non-interactive agy run (-p / --print / --prompt); set C3_ALLOW_HEADLESS_ATTACH=1 to allow"

// agyAncestorCommandLines is replaceable in tests. Production reads at most
// four parents from Linux procfs; an unreadable procfs yields no ancestors.
var agyAncestorCommandLines = func() [][]string {
	if runtime.GOOS != "linux" {
		return nil
	}
	var commandLines [][]string
	processID := os.Getpid()
	for depth := 0; depth < 4; depth++ {
		processStat, err := os.ReadFile("/proc/" + strconv.Itoa(processID) + "/stat")
		if err != nil {
			break
		}
		closingParenthesis := strings.LastIndexByte(string(processStat), ')')
		if closingParenthesis < 0 {
			break
		}
		fields := strings.Fields(string(processStat[closingParenthesis+1:]))
		if len(fields) < 2 {
			break
		}
		parentPID, err := strconv.Atoi(fields[1])
		if err != nil || parentPID <= 1 || parentPID == processID {
			break
		}
		commandLine, err := os.ReadFile("/proc/" + strconv.Itoa(parentPID) + "/cmdline")
		if err == nil && len(commandLine) > 0 {
			arguments := strings.Split(strings.TrimRight(string(commandLine), "\x00"), "\x00")
			if len(arguments) > 0 && arguments[0] != "" {
				commandLines = append(commandLines, arguments)
			}
		}
		processID = parentPID
	}
	return commandLines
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
// opt in. Linux only: elsewhere the ancestors' command lines are not read and
// nothing is detected.
func headlessAgyRun() (bool, string) {
	if os.Getenv("C3_ALLOW_HEADLESS_ATTACH") == "1" {
		return false, ""
	}
	for _, arguments := range agyAncestorCommandLines() {
		if len(arguments) == 0 {
			continue
		}
		command := filepath.Base(arguments[0])
		if command != "agy" && command != "antigravity" && command != "antigravity-cli" {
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
