package main

import (
	"bytes"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/broker"
)

func TestReloadConfig(t *testing.T) {
	t.Run("no running broker prints note and sends no signal", func(t *testing.T) {
		t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
		oldSignal := reloadSignalFn
		defer func() { reloadSignalFn = oldSignal }()
		signaled := 0
		reloadSignalFn = func(pid int) error { signaled = pid; return nil }

		var out bytes.Buffer
		if err := reloadConfig(&out); err != nil {
			t.Fatalf("reloadConfig: %v", err)
		}
		if signaled != 0 {
			t.Fatalf("unexpected signal to pid %d", signaled)
		}
		if !strings.Contains(out.String(), "no running broker") {
			t.Fatalf("output = %q, want no running broker notice", out.String())
		}
	})

	t.Run("stale unlocked pid file is not signaled", func(t *testing.T) {
		t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
		pidPath, err := broker.PidFilePath()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pidPath, []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		oldSignal := reloadSignalFn
		defer func() { reloadSignalFn = oldSignal }()
		signaled := 0
		reloadSignalFn = func(pid int) error { signaled = pid; return nil }

		var out bytes.Buffer
		if err := reloadConfig(&out); err != nil {
			t.Fatalf("reloadConfig: %v", err)
		}
		if signaled != 0 {
			t.Fatalf("stale unlocked pid %d was signaled", signaled)
		}
	})

	t.Run("running broker without sighup-reload capability is refused", func(t *testing.T) {
		t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
		pidPath, err := broker.PidFilePath()
		if err != nil {
			t.Fatal(err)
		}
		lock, err := broker.AcquireSingleton(pidPath)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Release()

		oldSignal := reloadSignalFn
		defer func() { reloadSignalFn = oldSignal }()
		signaled := 0
		reloadSignalFn = func(pid int) error { signaled = pid; return nil }

		var out bytes.Buffer
		err = reloadConfig(&out)
		if err == nil || !strings.Contains(err.Error(), "REFUSED") {
			t.Fatalf("missing caps: err = %v, want REFUSED", err)
		}
		if signaled != 0 {
			t.Fatalf("signaled pid %d without capability", signaled)
		}

		capsPath, err := broker.CapsFilePath()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(capsPath, []byte("other-cap\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		err = reloadConfig(&out)
		if err == nil || !strings.Contains(err.Error(), "REFUSED") {
			t.Fatalf("wrong caps: err = %v, want REFUSED", err)
		}
		if signaled != 0 {
			t.Fatalf("signaled pid %d with wrong capability", signaled)
		}
	})

	t.Run("running broker advertising sighup-reload is signaled", func(t *testing.T) {
		t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
		pidPath, err := broker.PidFilePath()
		if err != nil {
			t.Fatal(err)
		}
		lock, err := broker.AcquireSingleton(pidPath)
		if err != nil {
			t.Fatal(err)
		}
		defer lock.Release()

		capsPath, err := broker.CapsFilePath()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(capsPath, []byte("sighup-reload\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		oldSignal := reloadSignalFn
		defer func() { reloadSignalFn = oldSignal }()
		signaled := 0
		reloadSignalFn = func(pid int) error { signaled = pid; return nil }

		var out bytes.Buffer
		if err := reloadConfig(&out); err != nil {
			t.Fatalf("reloadConfig: %v", err)
		}
		if signaled != os.Getpid() {
			t.Fatalf("signaled pid = %d, want %d", signaled, os.Getpid())
		}
		if !strings.Contains(out.String(), "SIGHUP sent") {
			t.Fatalf("output = %q, want SIGHUP sent", out.String())
		}
	})
}
