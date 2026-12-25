package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/t3"
)

const (
	serviceUnit  = "c3-broker.service"        // systemd
	serviceLabel = "com.andrometiq.c3-broker" // launchd
	serviceUsage = "usage: c3-broker service on|off|status"
)

var errNoServiceHere = errors.New("C3 can't start together with this system yet, only with Linux (systemd) and macOS. Here the first agent session starts it")

// Seams for tests, which must reach neither systemd nor launchd.
var (
	serviceSystem  = runtime.GOOS
	serviceProgram = resolvedSelfExecutable
	serviceTool    = func(name string, args ...string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Second) // `off` waits for the broker's end
		defer cancel()
		out, err := exec.CommandContext(ctx, name, args...).CombinedOutput()
		text := strings.TrimSpace(string(out))
		if err != nil {
			err = fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, text)
		}
		return text, err
	}
	serviceLookEvery = time.Second
)

// runService is `c3-broker service`: C3 starts together with the computer. `run` is what the service starts.
func runService(args []string, out io.Writer) error {
	if len(args) != 1 {
		return errors.New(serviceUsage)
	}
	switch args[0] {
	case "run":
		return runServiceBroker()
	case "on", "off", "status":
	default:
		return errors.New(serviceUsage)
	}
	path, err := serviceFilePath()
	if err != nil {
		return err
	}
	switch args[0] {
	case "on":
		return serviceOn(path, out)
	case "off":
		return serviceOff(path, out)
	}
	return serviceStatus(path, out)
}

// runServiceBroker is the broker as the service starts it. While another one runs, it only waits. Then it ends
// too, and the service starts it anew: an update may have replaced the program meanwhile.
func runServiceBroker() error {
	pidFile, err := broker.PidFilePath()
	if err != nil {
		return err
	}
	hasWaited := false
	for !singletonLockFree(pidFile) || brokerReachable() {
		hasWaited = true
		time.Sleep(serviceLookEvery)
	}
	if hasWaited {
		return nil
	}
	return runDaemon()
}

func serviceFilePath() (string, error) {
	switch serviceSystem {
	case "linux":
		// Its own word, as it may not know the XDG_CONFIG_HOME of this shell. The user's folder comes before
		// those of the system.
		folders, err := serviceTool("systemctl", "--user", "show", "--property=UnitPath", "--value")
		if err != nil {
			return "", fmt.Errorf("systemd doesn't answer for your user: %w", err)
		}
		for _, folder := range strings.Fields(folders) {
			if strings.HasSuffix(folder, "/systemd/user") {
				return filepath.Join(folder, serviceUnit), nil
			}
		}
		return "", fmt.Errorf("systemd names no folder for your user's services: %s", folders)
	case "darwin":
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		return filepath.Join(home, "Library", "LaunchAgents", serviceLabel+".plist"), nil
	}
	return "", errNoServiceHere
}

func serviceOn(path string, out io.Writer) error {
	program := serviceProgram()
	if program == "" {
		return errors.New("can't tell where the c3-broker program is")
	}
	if serviceSystem == "linux" && strings.ContainsAny(program, `'"\`) {
		return fmt.Errorf("systemd starts no program with a quote or a backslash in its path: %s", program)
	}
	wanted := serviceText(program)
	old, isThere, err := readServiceFile(path)
	if err != nil {
		return err
	}
	isWritten, isShipped := isWrittenService(old), isShippedUnit(old)
	if isThere && !isWritten && !isShipped {
		return fmt.Errorf("%s was changed by hand or isn't C3's, so C3 left it alone. To let C3 write it, move it away and run `c3-broker service on` again", path)
	}
	if serviceSystem == "darwin" { // first, so that nothing is written where it doesn't answer; systemd named the path
		if _, err := serviceTool("launchctl", "print", launchdDomain()); err != nil {
			return fmt.Errorf("launchd doesn't answer for your user, so nothing was changed: %w", err)
		}
	}
	isRunning := brokerReachable()
	if isShipped {
		kept, err := keepCopy(path, old)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Your old unit is kept as %s.\n", kept)
	}
	if old != wanted {
		if err := t3.ReplaceFile(path, []byte(wanted), 0o644, func() error { return nil }); err != nil {
			return err
		}
	}
	if err := startService(path); err != nil {
		return fmt.Errorf("%s is written, but it could not be turned on: %w", path, err)
	}
	fmt.Fprintf(out, "✓ C3 starts when you log in to this computer (%s).\n", path)
	if isRunning {
		fmt.Fprintln(out, "The broker that runs now goes on; the service takes over when it ends.")
	}
	if isThere && old != wanted {
		when := "from its next start"
		if serviceSystem == "darwin" {
			when = "when you log in the next time"
		}
		fmt.Fprintf(out, "What changed in the service applies %s.\n", when)
	}
	if names := shellOnlySettings(); len(names) > 0 {
		fmt.Fprintf(out, "Set in this shell, but unknown to the service: %s. Keys for speech belong in ~/.claude/stt.env.\n", strings.Join(names, ", "))
	}
	tellAboutLinger(out)
	return nil
}

func startService(path string) error {
	if serviceSystem == "linux" {
		if _, err := serviceTool("systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		_, err := serviceTool("systemctl", "--user", "enable", "--now", serviceUnit)
		return err
	}
	if isLoadedAgent() {
		return nil
	}
	if _, err := serviceTool("launchctl", "enable", launchdDomain()+"/"+serviceLabel); err != nil {
		return err
	}
	_, err := serviceTool("launchctl", "bootstrap", launchdDomain(), path)
	return err
}

func serviceOff(path string, out io.Writer) error {
	old, isThere, err := readServiceFile(path)
	if err != nil {
		return err
	}
	if !isThere {
		fmt.Fprintln(out, "It is off: C3 doesn't start with the computer.")
		return nil
	}
	isShipped := isShippedUnit(old)
	if !isShipped && !isWrittenService(old) {
		return fmt.Errorf("%s was changed by hand or isn't C3's, so C3 left it alone. Turn it off and delete it yourself", path)
	}
	if serviceSystem == "linux" {
		_, err = serviceTool("systemctl", "--user", "disable", "--now", serviceUnit)
	} else if isLoadedAgent() {
		_, err = serviceTool("launchctl", "bootout", launchdDomain()+"/"+serviceLabel)
	}
	if err != nil {
		return err
	}
	if isShipped {
		kept, err := keepCopy(path, old)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "Your old unit is kept as %s.\n", kept)
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	if serviceSystem == "linux" {
		if _, err := serviceTool("systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
	}
	fmt.Fprintln(out, "✓ C3 no longer starts with the computer. If the service ran the broker, that has ended; an open agent session starts one again by itself.")
	return nil
}

func serviceStatus(path string, out io.Writer) error {
	old, isThere, err := readServiceFile(path)
	if err != nil {
		return err
	}
	if !isThere {
		fmt.Fprintln(out, "off: the first agent session starts C3. `c3-broker service on` starts it with the computer.")
		return nil
	}
	state := "not loaded"
	if serviceSystem == "linux" {
		// Both say no with a failure.
		enabled, _ := serviceTool("systemctl", "--user", "is-enabled", serviceUnit)
		active, _ := serviceTool("systemctl", "--user", "is-active", serviceUnit)
		state = enabled + ", " + active
	} else if isLoadedAgent() {
		state = "loaded"
	}
	fmt.Fprintf(out, "%s: %s\n", path, state)
	if !isWrittenService(old) {
		fmt.Fprintln(out, "It isn't as C3 writes it.")
	}
	tellAboutLinger(out)
	return nil
}

// tellAboutLinger: systemd starts the services of a user only at the login, unless that user lingers.
func tellAboutLinger(out io.Writer) {
	if serviceSystem != "linux" {
		return
	}
	if linger, err := serviceTool("loginctl", "show-user", fmt.Sprint(os.Getuid()), "--property=Linger", "--value"); err != nil || linger != "yes" {
		fmt.Fprintln(out, "To start it before anyone logs in, and keep it after you log out, run this once: loginctl enable-linger")
	}
}

func launchdDomain() string { return fmt.Sprintf("gui/%d", os.Getuid()) }

func isLoadedAgent() bool {
	_, err := serviceTool("launchctl", "print", launchdDomain()+"/"+serviceLabel)
	return err == nil
}

// readServiceFile doesn't follow a link: it is somebody's own set-up, or systemd's way to forbid a service.
func readServiceFile(path string) (text string, isThere bool, err error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.Mode().IsRegular() {
		return "", true, fmt.Errorf("%s is a link or no plain file, so C3 left it alone. To let C3 write it, move it away", path)
	}
	data, err := os.ReadFile(path)
	return string(data), true, err
}

func keepCopy(path, text string) (string, error) {
	for i := 1; ; i++ {
		kept := fmt.Sprintf("%s.old%d", path, i)
		file, err := os.OpenFile(kept, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		_, err = file.WriteString(text)
		return kept, errors.Join(err, file.Close())
	}
}

// The text of the service carries its own checksum, so that C3 later knows whether somebody changed it.
const noChecksum = "[checksum]"

var writtenChecksum = regexp.MustCompile(`\[[0-9a-f]{64}\]`)

func serviceText(program string) string {
	text := unitText(program)
	if serviceSystem == "darwin" {
		text = agentText(program)
	}
	return strings.Replace(text, noChecksum, checksumOf(text), 1)
}

func checksumOf(text string) string { return fmt.Sprintf("[%x]", sha256.Sum256([]byte(text))) }

func isWrittenService(text string) bool {
	found := writtenChecksum.FindString(text)
	return found != "" && found == checksumOf(strings.Replace(text, found, noChecksum, 1))
}

func unitText(program string) string {
	quote := strings.NewReplacer(`\`, `\\`, `"`, `\"`, `%`, `%%`).Replace
	var environment strings.Builder
	for _, setting := range serviceEnvironment() {
		fmt.Fprintf(&environment, "Environment=\"%s=%s\"\n", setting[0], quote(setting[1]))
	}
	return `# Written by "c3-broker service on", which also renews it; "c3-broker service off" takes it out.
# For your own settings use "systemctl --user edit c3-broker". ` + noChecksum + `
[Unit]
Description=C3 broker: Telegram and the web chat for coding agents
Documentation=https://github.com/Andrometiq/c3
# A broker that can't start isn't tried for ever.
StartLimitIntervalSec=60
StartLimitBurst=10

[Service]
ExecStart="` + quote(program) + `" service run
` + environment.String() + `# It also ends when the broker of an agent session has ended, to take over from it.
Restart=always
RestartSec=2
# Only the broker is asked to end, and it ends its helpers.
KillMode=mixed
# It writes its own broker.log.
StandardOutput=null
StandardError=null

[Install]
WantedBy=default.target
`
}

func agentText(program string) string {
	quote := func(text string) string {
		var out bytes.Buffer
		_ = xml.EscapeText(&out, []byte(text))
		return out.String()
	}
	var environment strings.Builder
	for _, setting := range serviceEnvironment() {
		fmt.Fprintf(&environment, "\t\t<key>%s</key>\n\t\t<string>%s</string>\n", setting[0], quote(setting[1]))
	}
	return `<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<!-- Written by "c3-broker service on", which also renews it; "c3-broker service off" takes it out. ` + noChecksum + ` -->
<plist version="1.0">
<dict>
	<key>Label</key>
	<string>` + serviceLabel + `</string>
	<key>ProgramArguments</key>
	<array>
		<string>` + quote(program) + `</string>
		<string>service</string>
		<string>run</string>
	</array>
	<key>EnvironmentVariables</key>
	<dict>
` + environment.String() + `	</dict>
	<key>RunAtLoad</key>
	<true/>
	<key>KeepAlive</key>
	<true/>
</dict>
</plist>
`
}

// serviceEnvironment is what the broker needs from the shell and a service doesn't have: where programs are, and
// where C3's folders are, or it would run beside the broker of the sessions. Nothing that could hold a secret belongs here.
func serviceEnvironment() [][2]string {
	isUsable := func(folder string) bool {
		return filepath.IsAbs(folder) && utf8.ValidString(folder) && strings.IndexFunc(folder, unicode.IsControl) < 0
	}
	var settings [][2]string
	folders := slices.DeleteFunc(filepath.SplitList(os.Getenv("PATH")), func(folder string) bool { return !isUsable(folder) })
	if len(folders) > 0 {
		settings = append(settings, [2]string{"PATH", strings.Join(folders, string(filepath.ListSeparator))})
	}
	for _, name := range []string{"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR"} {
		if folder := os.Getenv(name); isUsable(folder) {
			settings = append(settings, [2]string{name, folder})
		}
	}
	return settings
}

// shellOnlySettings names what the broker reads from the shell and the service won't have. Some are secrets, and a
// proxy's address can hold a password, so they are only named.
func shellOnlySettings() []string {
	var names []string
	for _, setting := range os.Environ() {
		name, value, _ := strings.Cut(setting, "=")
		switch upper := strings.ToUpper(name); {
		case value == "":
			continue
		case strings.HasPrefix(name, "C3_STT_"), strings.HasPrefix(name, "C3_TTS_"), strings.HasPrefix(name, "STT_"), strings.HasPrefix(name, "TTS_"),
			slices.Contains([]string{"OPENROUTER_API_KEY", "SARVAM_API_KEY", "SONIOX_API_KEY", "ELEVENLABS_API_KEY",
				"C3_TELEGRAM_API_URL", "C3_LOG_FILE", "C3_HEALTH_FILE", "C3_QUEUE_DIR", "C3_SRC_DIR", "CLAUDE_CONFIG_DIR", "CODEX_HOME"}, name),
			slices.Contains([]string{"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY"}, upper):
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// shippedUnit is the unit that docs/systemd had for copying by hand, up to v0.6.0.
const shippedUnit = `[Unit]
Description=C3 broker — Telegram multiplexer for Claude Code / Codex CLIs
Documentation=
After=network-online.target
Wants=network-online.target
StartLimitIntervalSec=0
[Service]
Type=simple
ExecStart=
Restart=always
RestartSec=3
StandardOutput=null
StandardError=null
[Install]
WantedBy=default.target`

var shippedOwnWords = regexp.MustCompile(`(?m)^(ExecStart=)\S+/c3-broker$|^(Documentation=)https://github\.com/[\w-]+/c3$`)

func isShippedUnit(text string) bool {
	return serviceSystem == "linux" &&
		shippedOwnWords.ReplaceAllString(strings.Join(serviceLines(text), "\n"), "$1$2") == shippedUnit
}

// serviceLines are the lines that count: no comments, no empty ones.
func serviceLines(text string) []string {
	var lines []string
	for line := range strings.Lines(text) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, ";") && !strings.HasPrefix(line, "<!--") {
			lines = append(lines, line)
		}
	}
	return lines
}
