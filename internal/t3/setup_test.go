package t3

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestTheServerIsFoundAgainOnAnotherPort(t *testing.T) {
	fake := newFakeT3(t)
	fake.keys.Home = t.TempDir()
	runtime := filepath.Join(fake.keys.Home, "userdata", "server-runtime.json")
	if err := fake.keys.locate(); err == nil || !strings.Contains(err.Error(), "isn't running") {
		t.Errorf("without a server: %v", err)
	}
	writeOrigin := func(origin string) {
		t.Helper()
		if err := WriteFile(runtime, []byte(`{"version":1,"pid":1,"port":1,"origin":"`+origin+`"}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeOrigin(fake.http.URL)
	fake.giveKey(30 * day)
	writeOrigin("http://127.0.0.1:1")
	client := fake.run()
	eventually(t, "a failed try at the old address", func() bool {
		seen := client.seen()
		return len(seen) > 0 && seen[0] != nil
	})
	writeOrigin(fake.http.URL)
	eventually(t, "a connection", client.isConnected)
}

func TestTheCommandGetsT3sFolder(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fixture")
	}
	folder := t.TempDir()
	command := filepath.Join(folder, "t3")
	if err := os.WriteFile(command, []byte("#!/bin/sh\necho \"$T3CODE_HOME\"\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("T3CODE_HOME", "/elsewhere")
	keys := &Keys{Command: command, Home: folder}
	if answer, err := keys.run(t.Context(), "list"); err != nil || strings.TrimSpace(string(answer)) != folder {
		t.Errorf("the command got %q, %v", answer, err)
	}
}

func TestTheSetupIsForItsOwnerAndGoesAway(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	if setup, err := LoadSetup(); setup != nil || err != nil || IsOn() {
		t.Fatalf("before: %v, %v, on: %v", setup, err, IsOn())
	}
	setup := &Setup{Home: "/t3", Command: "/bin/t3"}
	if err := errors.Join(setup.Save(), SetOn(true)); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadSetup()
	if err != nil || *loaded != *setup || !IsOn() {
		t.Errorf("loaded %+v, %v, on: %v", loaded, err, IsOn())
	}
	if runtime.GOOS != "windows" {
		folder, _ := StateFolder()
		for path, want := range map[string]os.FileMode{folder: 0o700, filepath.Join(folder, "setup.json"): 0o600, filepath.Join(folder, "on"): 0o600} {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != want {
				t.Errorf("%s: %v, %v", path, info, err)
			}
		}
	}
	setup = nil
	if err := errors.Join(setup.Save(), SetOn(false)); err != nil || IsOn() {
		t.Errorf("after: %v, on: %v", err, IsOn())
	}
	if loaded, err := LoadSetup(); loaded != nil || err != nil {
		t.Errorf("after: %v, %v", loaded, err)
	}
}

func TestAFileIsCheckedRightBeforeItIsReplaced(t *testing.T) {
	folder := t.TempDir()
	path := filepath.Join(folder, "settings.json")
	if err := WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	changed := errors.New("changed")
	err := ReplaceFile(path, []byte("new"), 0o600, func() error {
		written, _ := filepath.Glob(filepath.Join(folder, ".settings.json.*"))
		if len(written) != 1 {
			t.Fatalf("the new file isn't there yet: %v", written)
		}
		if data, _ := os.ReadFile(written[0]); string(data) != "new" {
			t.Errorf("the new file is %q so far", data)
		}
		return changed
	})
	data, _ := os.ReadFile(path)
	if left, _ := os.ReadDir(folder); !errors.Is(err, changed) || string(data) != "old" || len(left) != 1 {
		t.Errorf("%v; the file is %q, beside %v", err, data, left)
	}
}

func TestAnotherT3AtTheAddressIsNotSentTheKey(t *testing.T) {
	fake, other := newFakeT3(t), newFakeT3(t)
	t.Setenv("C3_TEST_T3", fake.http.URL)
	fake.giveKey(30 * day)
	other.set(func() { other.environment = strings.Replace(other.environment, "000000000126", "000000000127", 1) })
	fake.keys.Server = Server(other.http.URL)
	client := fake.run()
	eventually(t, "a try", func() bool { return len(client.seen()) > 0 })
	if err := client.seen()[0]; !errors.Is(err, errOtherT3) || other.count("/api/auth/session")+other.count("/ws") != 0 {
		t.Errorf("%v; the other T3 was asked about the key", err)
	}
}
