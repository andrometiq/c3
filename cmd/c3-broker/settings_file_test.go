package main

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// mergedSettings runs each installer's merge on a file with this content.
func mergedSettings(t *testing.T, content string, check func(t *testing.T, path, command string, err error)) {
	t.Helper()
	for command, merge := range map[string]func(string) error{
		"c3-cursor-adapter": mergeCursorMCP,
		"c3-dcode-adapter":  mergeDcodeMCP,
		"c3-desktop-adapter": func(path string) error {
			isolateDesktopInstallRuntime(t)
			t.Setenv("HOME", t.TempDir())
			t.Setenv("C3_SRC_DIR", desktopSTTSourceTree(t))
			t.Setenv("XDG_CONFIG_HOME", t.TempDir())
			t.Setenv("PATH", t.TempDir())
			return runInstallDesktop([]string{"--config", path})
		},
	} {
		t.Run(command, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mcp.json")
			if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			check(t, path, command, merge(path))
		})
	}
}

func readSettingsText(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestMergeIntoAFileThatHoldsNothing(t *testing.T) {
	for _, content := range []string{"", " \n", "null", `{"mcpServers":null}`, `{"mcpServers":{"c3":null}}`} {
		mergedSettings(t, content, func(t *testing.T, path, command string, err error) {
			if text := readSettingsText(t, path); err != nil || !strings.Contains(text, `"command": "`+command+`"`) {
				t.Errorf("%q: %v\n%s", content, err, text)
			}
		})
	}
}

func TestMergeLeavesAloneWhatItDoesNotUnderstand(t *testing.T) {
	for _, content := range []string{`["x"]`, `{"mcpServers":["x"]}`, `{"mcpServers":{"c3":"x"}}`, "{\n// mine\n}"} {
		mergedSettings(t, content, func(t *testing.T, path, _ string, err error) {
			if text := readSettingsText(t, path); err == nil || !strings.Contains(err.Error(), path) || text != content {
				t.Errorf("%q: %v\n%s", content, err, text)
			}
		})
	}
}

func TestMergeKeepsEverythingElse(t *testing.T) {
	content := `{"id":12345678901234567890,"mcpServers":{"other":{"command":"a&b","args":["<x>"]},"c3":{"command":"c3-claude-adapter","args":["old"],"env":{"XDG_STATE_HOME":"/s"}}}}`
	mergedSettings(t, content, func(t *testing.T, path, command string, err error) {
		text := readSettingsText(t, path)
		if err != nil || strings.Contains(text, "old") || strings.Contains(text, "c3-claude-adapter") {
			t.Errorf("%v\n%s", err, text)
		}
		for _, want := range []string{"12345678901234567890", `"a&b"`, `"<x>"`, `"XDG_STATE_HOME": "/s"`, command} {
			if !strings.Contains(text, want) {
				t.Errorf("%s is gone:\n%s", want, text)
			}
		}
		if runtime.GOOS != "windows" {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
				t.Errorf("the file's mode changed: %v, %v", info, err)
			}
		}
	})
}

func TestMergeDoesNotTouchAFileThatIsRight(t *testing.T) {
	mergedSettings(t, "", func(t *testing.T, path, command string, _ error) {
		if command == "c3-desktop-adapter" {
			return // same code, but it needs a whole installation
		}
		content := `{ "mcpServers": {"c3": {"env":{}, "command":"` + command + `"}} }`
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := mergeMCPServer(path, command); err != nil || readSettingsText(t, path) != content {
			t.Errorf("%v\n%s", err, readSettingsText(t, path))
		}
	})
}

// Settings are often links into a folder under version control.
func TestMergeWritesThroughALink(t *testing.T) {
	folder := t.TempDir()
	file, link := filepath.Join(folder, "real.json"), filepath.Join(folder, "mcp.json")
	if err := os.WriteFile(file, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(file, link); err != nil {
		t.Skip(err)
	}
	if err := mergeCursorMCP(link); err != nil || !strings.Contains(readSettingsText(t, file), "c3-cursor-adapter") {
		t.Errorf("%v; the file holds %s", err, readSettingsText(t, file))
	}
}

// The agent's folder and the file in it can both be links, as with settings kept in a folder of their own.
func TestMergeWritesTheFileThatALinkWaitsFor(t *testing.T) {
	folder := t.TempDir()
	for _, name := range []string{"home", "kept/agent", "kept/shared"} {
		if err := os.MkdirAll(filepath.Join(folder, name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(folder, "home", "agent", "mcp.json")
	if err := errors.Join(os.Symlink("../kept/agent", filepath.Dir(link)), os.Symlink("../shared/mcp.json", link)); err != nil {
		t.Skip(err)
	}
	err := mergeCursorMCP(link)
	target, _ := os.Readlink(link)
	if entries, _ := os.ReadDir(filepath.Join(folder, "home")); err != nil || target != "../shared/mcp.json" || len(entries) != 1 {
		t.Errorf("%v; the link goes to %q, beside it: %v", err, target, entries)
	}
	if text := readSettingsText(t, filepath.Join(folder, "kept", "shared", "mcp.json")); !strings.Contains(text, "c3-cursor-adapter") {
		t.Errorf("the file holds %s", text)
	}

	away := filepath.Join(folder, "away.json")
	if err := os.Symlink("not-mounted/mcp.json", away); err != nil {
		t.Fatal(err)
	}
	if err := mergeCursorMCP(away); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a link into a folder that isn't there: %v", err)
	}
}

func TestMergeLeavesAReadOnlyFileAlone(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root may write everything")
	}
	mergedSettings(t, "", func(t *testing.T, _, command string, _ error) {
		path := filepath.Join(t.TempDir(), "mcp.json")
		if err := os.WriteFile(path, []byte("{}"), 0o400); err != nil {
			t.Fatal(err)
		}
		var err error
		if command == "c3-desktop-adapter" {
			err = runInstallDesktop([]string{"--config", path})
		} else {
			err = mergeMCPServer(path, command)
		}
		if !errors.Is(err, os.ErrPermission) || readSettingsText(t, path) != "{}" {
			t.Errorf("%v; the file holds %s", err, readSettingsText(t, path))
		}
	})
}
