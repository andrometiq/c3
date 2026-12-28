//go:build !windows

package main

import (
	"encoding/xml"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/broker"
	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/mappings"
	"github.com/Andrometiq/c3/internal/testutil"
)

// standInService makes system the operating system, with an empty home. It returns the calls to its service
// manager; answer, if any, decides what a call says.
func standInService(t *testing.T, system string, answer func(call string) (string, error)) *[]string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_RUNTIME_DIR", testutil.ShortTempDir(t))
	t.Setenv("PATH", "/opt/tools:/usr/bin")
	for _, name := range []string{"XDG_CONFIG_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME"} {
		t.Setenv(name, "")
	}
	usualSystem, usualProgram, usualTool, usualEvery := serviceSystem, serviceProgram, serviceTool, serviceLookEvery
	t.Cleanup(func() {
		serviceSystem, serviceProgram, serviceTool, serviceLookEvery = usualSystem, usualProgram, usualTool, usualEvery
	})
	calls := &[]string{}
	serviceSystem, serviceLookEvery = system, 5*time.Millisecond
	serviceProgram = func() string { return "/opt/c3/c3-broker" }
	serviceTool = func(name string, args ...string) (string, error) {
		call := name + " " + strings.Join(args, " ")
		if strings.HasSuffix(call, "--property=UnitPath --value") {
			return "/run/user/1/systemd/transient " + home + "/.config/systemd/user /etc/systemd/user", nil
		}
		*calls = append(*calls, call)
		if answer == nil {
			return "", nil
		}
		return answer(call)
	}
	return calls
}

func askService(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out strings.Builder
	err := runService(args, &out)
	return out.String(), err
}

func mustService(t *testing.T, args ...string) string {
	t.Helper()
	out, err := askService(t, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func serviceFile(t *testing.T) string {
	t.Helper()
	path, err := serviceFilePath()
	if err != nil {
		t.Fatal(err)
	}
	return path
}

func writeServiceFile(t *testing.T, text string) {
	t.Helper()
	path := serviceFile(t)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

func shippedServiceFile(t *testing.T) string {
	return readSettingsText(t, filepath.Join("testdata", "shipped-c3-broker.service"))
}

func filesBeside(t *testing.T, path string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func expectCalls(t *testing.T, calls *[]string, want ...string) {
	t.Helper()
	if !slices.Equal(*calls, want) {
		t.Errorf("calls:\n%s\nwant:\n%s", strings.Join(*calls, "\n"), strings.Join(want, "\n"))
	}
	*calls = nil
}

func TestServiceOnAndOffWithSystemd(t *testing.T) {
	calls := standInService(t, "linux", nil)
	t.Setenv("OPENROUTER_API_KEY", "sk-secret")
	t.Setenv("https_proxy", "http://me:sk-secret@proxy")
	t.Setenv("XDG_STATE_HOME", "/data/state")
	t.Setenv("XDG_CONFIG_HOME", "/not/systemds")
	t.Setenv("XDG_RUNTIME_DIR", "/data/run")
	if want := filepath.Join(os.Getenv("HOME"), ".config", "systemd", "user", "c3-broker.service"); serviceFile(t) != want {
		t.Fatalf("the unit goes to %s, want %s", serviceFile(t), want)
	}
	out := mustService(t, "on")
	linger := "loginctl show-user " + strings.TrimPrefix(launchdDomain(), "gui/") + " --property=Linger --value"
	expectCalls(t, calls, "systemctl --user daemon-reload", "systemctl --user enable --now c3-broker.service", linger)

	unit := readSettingsText(t, serviceFile(t))
	for _, line := range []string{
		`ExecStart="/opt/c3/c3-broker" service run`, `Environment="PATH=/opt/tools:/usr/bin"`, `Environment="XDG_STATE_HOME=/data/state"`,
		`Environment="XDG_RUNTIME_DIR=/data/run"`,
		"Restart=always", "RestartSec=2", "StartLimitBurst=10", "KillMode=mixed", "WantedBy=default.target",
	} {
		if !slices.Contains(serviceLines(unit), line) {
			t.Errorf("no line %s in\n%s", line, unit)
		}
	}
	if strings.Contains(unit+out, "sk-secret") || strings.Contains(unit, "OPENROUTER") {
		t.Errorf("a secret got out:\n%s\n%s", unit, out)
	}
	for _, want := range []string{"OPENROUTER_API_KEY", "https_proxy", "loginctl enable-linger"} {
		if !strings.Contains(out, want) {
			t.Errorf("no word of %s in %s", want, out)
		}
	}

	mustService(t, "off")
	expectCalls(t, calls, "systemctl --user disable --now c3-broker.service", "systemctl --user daemon-reload")
	if left := filesBeside(t, serviceFile(t)); len(left) > 0 {
		t.Errorf("left behind: %v", left)
	}
	mustService(t, "off")
	expectCalls(t, calls)
}

func TestServiceOnAndOffWithLaunchd(t *testing.T) {
	isLoaded := false
	calls := standInService(t, "darwin", func(call string) (string, error) {
		switch {
		case strings.HasPrefix(call, "launchctl bootstrap"):
			isLoaded = true
		case strings.HasPrefix(call, "launchctl bootout"):
			isLoaded = false
		case strings.HasSuffix(call, "/"+serviceLabel) && strings.HasPrefix(call, "launchctl print") && !isLoaded:
			return "", errors.New("could not find service")
		}
		return "", nil
	})
	serviceProgram = func() string { return "/Users/a&b/c3-broker" }
	mustService(t, "on")
	domain := launchdDomain()
	agent, path := domain+"/"+serviceLabel, serviceFile(t)
	expectCalls(t, calls, "launchctl print "+domain, "launchctl print "+agent, "launchctl enable "+agent, "launchctl bootstrap "+domain+" "+path)

	text := readSettingsText(t, path)
	if err := xml.Unmarshal([]byte(text), new(struct{})); err != nil {
		t.Errorf("%v in\n%s", err, text)
	}
	for _, want := range []string{"<string>/Users/a&amp;b/c3-broker</string>\n\t\t<string>service</string>\n\t\t<string>run</string>",
		"<key>PATH</key>\n\t\t<string>/opt/tools:/usr/bin</string>", "<key>KeepAlive</key>\n\t<true/>", "<key>RunAtLoad</key>\n\t<true/>"} {
		if !strings.Contains(text, want) {
			t.Errorf("no %s in\n%s", want, text)
		}
	}

	mustService(t, "on") // it is loaded, so nothing starts anew
	expectCalls(t, calls, "launchctl print "+domain, "launchctl print "+agent)
	mustService(t, "off")
	expectCalls(t, calls, "launchctl print "+agent, "launchctl bootout "+agent)
	if left := filesBeside(t, path); len(left) > 0 {
		t.Errorf("left behind: %v", left)
	}
}

func TestServiceTakesOverTheShippedUnit(t *testing.T) {
	shipped := shippedServiceFile(t)
	for name, old := range map[string]string{
		"as shipped":        shipped,
		"another path":      strings.Replace(shipped, "%h/go/bin/c3-broker", "/opt/c3/c3-broker", 1),
		"the first address": strings.Replace(shipped, "github.com/Andrometiq/c3", "github.com/some-one/c3", 1),
	} {
		for _, command := range []string{"on", "off"} {
			t.Run(name+" "+command, func(t *testing.T) {
				standInService(t, "linux", nil)
				writeServiceFile(t, old)
				out := mustService(t, command)
				path := serviceFile(t)
				if kept := readSettingsText(t, path+".old1"); kept != old || !strings.Contains(out, path+".old1") {
					t.Errorf("no copy, or not told: %s", out)
				}
				if _, err := os.Stat(path); (err == nil) != (command == "on") {
					t.Error(err)
				} else if err == nil && !isWrittenService(readSettingsText(t, path)) {
					t.Error("not replaced")
				}
			})
		}
	}
}

func TestServiceRenewsItsOwnUnit(t *testing.T) {
	standInService(t, "linux", nil)
	mustService(t, "on")
	t.Setenv("PATH", "/new/tools")
	mustService(t, "on")
	path := serviceFile(t)
	if unit := readSettingsText(t, path); !strings.Contains(unit, "/new/tools") || strings.Contains(unit, "/opt/tools") {
		t.Errorf("not renewed:\n%s", unit)
	}
	if files := filesBeside(t, path); len(files) != 1 {
		t.Errorf("files: %v", files)
	}
}

func TestServiceLeavesAChangedUnitAlone(t *testing.T) {
	shipped := shippedServiceFile(t)
	standInService(t, "linux", nil)
	written := serviceText("/elsewhere/c3-broker")
	for name, text := range map[string]string{
		"shipped, a setting added":   strings.Replace(shipped, "RestartSec=3", "RestartSec=3\nEnvironment=\"KEY=sk-secret\"", 1),
		"shipped, a wrapper":         strings.Replace(shipped, "%h/go/bin/c3-broker", "/opt/my-wrapper", 1),
		"written, a setting changed": strings.Replace(written, "Restart=always", "Restart=no", 1),
		"written, a line taken out":  strings.Replace(written, "KillMode=mixed\n", "", 1),
		"written, another PATH":      strings.Replace(written, "/opt/tools", "/my/tools", 1),
		"somebody's own":             "[Service]\nExecStart=/bin/mine\n",
		"empty":                      "",
	} {
		t.Run(name, func(t *testing.T) {
			calls := standInService(t, "linux", nil)
			writeServiceFile(t, text)
			for _, command := range []string{"on", "off"} {
				_, err := askService(t, command)
				if err == nil || !strings.Contains(err.Error(), "left it alone") || strings.Contains(err.Error(), "sk-secret") {
					t.Errorf("%s: %v", command, err)
				}
			}
			if got := readSettingsText(t, serviceFile(t)); got != text {
				t.Errorf("changed to\n%s", got)
			}
			expectCalls(t, calls)
		})
	}
	t.Run("a link", func(t *testing.T) { // systemd forbids a service with a link to /dev/null
		standInService(t, "linux", nil)
		writeServiceFile(t, "")
		path := serviceFile(t)
		if err := errors.Join(os.Remove(path), os.Symlink("/dev/null", path)); err != nil {
			t.Fatal(err)
		}
		if _, err := askService(t, "on"); err == nil || !strings.Contains(err.Error(), "is a link") {
			t.Errorf("err = %v", err)
		}
	})
}

func TestServiceChangesNothingWithoutAServiceManager(t *testing.T) {
	standInService(t, "darwin", func(string) (string, error) { return "", errors.New("no session") })
	if _, err := askService(t, "on"); err == nil || !strings.Contains(err.Error(), "no session") {
		t.Errorf("err = %v", err)
	} else if _, err := os.Stat(serviceFile(t)); err == nil {
		t.Error("it wrote the agent")
	}
	standInService(t, "linux", func(string) (string, error) { return "", errors.New("no bus") })
	writeServiceFile(t, shippedServiceFile(t))
	// One that can't be turned off stays, as the service would go on without its file.
	if _, err := askService(t, "off"); err == nil {
		t.Error("no error")
	} else if _, err := os.Stat(serviceFile(t)); err != nil {
		t.Error(err)
	}
}

func TestServiceSaysItIsNotThereOnWindows(t *testing.T) {
	calls := standInService(t, "windows", nil)
	for _, command := range []string{"on", "off", "status"} {
		if _, err := askService(t, command); !errors.Is(err, errNoServiceHere) {
			t.Errorf("%s: %v", command, err)
		}
	}
	expectCalls(t, calls)
}

func TestServiceStatus(t *testing.T) {
	standInService(t, "linux", func(call string) (string, error) {
		switch {
		case strings.Contains(call, "is-enabled"):
			return "enabled", nil
		case strings.Contains(call, "is-active"):
			return "failed", errors.New("exit status 3")
		case strings.HasPrefix(call, "loginctl"):
			return "yes", nil
		}
		return "", nil
	})
	if out := mustService(t, "status"); !strings.HasPrefix(out, "off") {
		t.Error(out)
	}
	mustService(t, "on")
	if out := mustService(t, "status"); !strings.Contains(out, "enabled, failed") || strings.Contains(out, "linger") {
		t.Error(out)
	}
}

func TestServiceRefusesAPathThatSystemdRefuses(t *testing.T) {
	standInService(t, "linux", nil)
	serviceProgram = func() string { return "/opt/it's/c3-broker" }
	if _, err := askService(t, "on"); err == nil {
		t.Error("no error")
	} else if _, err := os.Stat(serviceFile(t)); err == nil {
		t.Error("it wrote the unit")
	}
}

func TestServiceQuotesWhatSystemdWouldRead(t *testing.T) {
	standInService(t, "linux", nil)
	t.Setenv("PATH", "/a b:/100%/x:/q\"\\:relative:/new\nline")
	unit := unitText("/opt/my c3/50%/c3-broker")
	for _, line := range []string{`ExecStart="/opt/my c3/50%%/c3-broker" service run`, `Environment="PATH=/a b:/100%%/x:/q\"\\"`} {
		if !slices.Contains(serviceLines(unit), line) {
			t.Errorf("no line %s in\n%s", line, unit)
		}
	}
}

// While an agent session's broker runs, the service must neither start a second one nor end and start in a loop.
func TestTheServiceWaitsForTheRunningBroker(t *testing.T) {
	standInService(t, "linux", nil)
	api := daemonWithTelegram(t)
	pidFile, err := c3dir.PidFilePath()
	if err != nil {
		t.Fatal(err)
	}
	running, err := c3dir.AcquireSingleton(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- runServiceBroker() }()
	select {
	case err := <-ended:
		t.Fatalf("it didn't wait: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	running.Release()
	select {
	case err := <-ended: // the service then starts the program that lies there now
		if err != nil {
			t.Error(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("it still waits")
	}
	if n := api.Load(); n > 0 {
		t.Errorf("it asked Telegram %d times", n)
	}
}

// A broker saves its whole copy of the file, with the old token unless it reads the new one first.
func TestSetupTokenReachesTheRunningBroker(t *testing.T) {
	sandboxSetupEnv(t)
	writeTestMappings(t, pairedWithOwner(t))
	serveCode(t, "none", 1)
	standInBrokerProcess(t)
	usual := reloadSignalFn
	t.Cleanup(func() { reloadSignalFn = usual })
	var known string
	reloadSignalFn = func(int) error {
		known = readTestMappings(t).Channels[telegramChannelName].BotToken
		return nil
	}
	if err := runSetupToken([]string{"9:NEW"}); err != nil {
		t.Fatal(err)
	}
	if known != "9:NEW" {
		t.Errorf("the running broker knows %q", known)
	}
}

func TestSetupFinishKeepsTheTokenFromTheEndingBroker(t *testing.T) {
	sandboxSetupEnv(t)
	mf := pairedWithOwner(t)
	applyBotToken(mf, "9:NEW")
	writeTestMappings(t, mf)
	restart := stopBrokerForControlledRestartFn
	t.Cleanup(func() { stopBrokerForControlledRestartFn = restart })
	stopBrokerForControlledRestartFn = func() (bool, string) { // it saves what it has in mind when it ends
		changeTestMappings(t, func(mf *mappings.MappingsFile) { applyBotToken(mf, "123:TESTTOKEN") })
		return true, ""
	}
	var started string
	ensureBrokerUpFn = func() { started = readTestMappings(t).Channels[telegramChannelName].BotToken }
	if err := runSetupFinish(nil); err != nil {
		t.Fatal(err)
	}
	if started != "9:NEW" {
		t.Errorf("the new broker starts with %q", started)
	}
}

func TestSetupTurnsTheServiceOnOnlyWithAYes(t *testing.T) {
	for answer, isOn := range map[string]bool{"y": true, "": false} {
		calls := standInService(t, "linux", nil)
		sandboxSetupEnv(t)
		serveCode(t, "none", 1)
		mf := pairedWithOwner(t)
		applyGroupPair(mf, "main", -100200, "")
		writeTestMappings(t, mf)
		restart := stopBrokerForControlledRestartFn
		stopBrokerForControlledRestartFn = func() (bool, string) { return false, "" }
		t.Cleanup(func() { stopBrokerForControlledRestartFn = restart })
		input := filepath.Join(t.TempDir(), "answers")
		// Continue, install, keep the token, no speech, no wrapper.
		if err := os.WriteFile(input, []byte("y\ny\n\nn\nn\n"+answer+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		file, err := os.Open(input)
		if err != nil {
			t.Fatal(err)
		}
		stdin := os.Stdin
		os.Stdin = file
		err = runSetupInteractive()
		os.Stdin = stdin
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(serviceFile(t)); (err == nil) != isOn || (len(*calls) > 0) != isOn {
			t.Errorf("answer %q: %v, calls %v", answer, err, *calls)
		}
	}
}

// standInBrokerProcess holds what a running broker holds: the lock, the socket and the list of what it can do.
func standInBrokerProcess(t *testing.T) {
	t.Helper()
	pidFile, err1 := c3dir.PidFilePath()
	socket, err2 := c3dir.SocketPath()
	caps, err3 := c3dir.CapsFilePath()
	if err := errors.Join(err1, err2, err3, os.WriteFile(caps, []byte("sighup-reload\n"), 0o600)); err != nil {
		t.Fatal(err)
	}
	lock, err := c3dir.AcquireSingleton(pidFile)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Release() })
	server, err := broker.Bind(socket, broker.New(&mappings.MappingsFile{SchemaVersion: 1}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Stop)
}
