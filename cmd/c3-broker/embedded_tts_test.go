package main

import (
	"bytes"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/Andrometiq/c3/internal/version"
	ttsassets "github.com/Andrometiq/c3/plugins/c3/tts"
)

var embeddedTTSRuntimeFiles = []string{
	"tts-handler.py",
	filepath.Join("tts-pkg", "tts.py"),
	filepath.Join("tts-pkg", "providers", "__init__.py"),
	filepath.Join("tts-pkg", "providers", "openrouter-gemini-tts.py"),
	filepath.Join("tts-pkg", "providers", "sarvam-bulbul-v3.py"),
	filepath.Join("tts-pkg", "providers", "elevenlabs-flash-v25.py"),
}

func withEmbeddedTTSTestPaths(t *testing.T, release, executable, home string) {
	t.Helper()
	oldVersion := version.Version
	oldExecutable := embeddedTTSExecutablePath
	oldHome := embeddedTTSUserHomeDir
	version.Version = release
	embeddedTTSExecutablePath = func() (string, error) { return executable, nil }
	embeddedTTSUserHomeDir = func() (string, error) { return home, nil }
	t.Cleanup(func() {
		version.Version = oldVersion
		embeddedTTSExecutablePath = oldExecutable
		embeddedTTSUserHomeDir = oldHome
	})
}

func writeCompleteTTSBundleAt(t *testing.T, bundle string) {
	t.Helper()
	for _, relative := range embeddedTTSRuntimeFiles {
		path := filepath.Join(bundle, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("# runtime "+relative+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestEmbeddedReleaseTTSRepairsMissingBundle(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	executable := filepath.Join(root, "bin", "c3-broker")
	withEmbeddedTTSTestPaths(t, "v0.1.0", executable, home)
	repaired, err := ensureEmbeddedReleaseTTS()
	if err != nil {
		t.Fatal(err)
	}
	if !repaired {
		t.Fatal("missing release TTS bundle was not repaired")
	}
	for _, relative := range embeddedTTSRuntimeFiles {
		if info, err := os.Stat(filepath.Join(home, ".local", "share", "c3", "plugins", "c3", "tts", relative)); err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
			t.Fatalf("runtime %s: info=%v err=%v", relative, info, err)
		}
	}
}

func TestEmbeddedReleaseTTSDevBuildDoesNotWriteHome(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	withEmbeddedTTSTestPaths(t, "", filepath.Join(root, "bin", "c3-broker"), home)
	repaired, err := ensureEmbeddedReleaseTTS()
	if err != nil || repaired {
		t.Fatalf("repaired=%v err=%v", repaired, err)
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("dev build mutated home: %v", err)
	}
}

func TestEmbeddedReleaseTTSPresentAdjacentBundleWins(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	executable := filepath.Join(root, "bin", "c3-broker")
	writeCompleteTTSBundleAt(t, filepath.Join(filepath.Dir(executable), "plugins", "c3", "tts"))
	withEmbeddedTTSTestPaths(t, "v0.1.0", executable, home)
	repaired, err := ensureEmbeddedReleaseTTS()
	if err != nil || repaired {
		t.Fatalf("repaired=%v err=%v", repaired, err)
	}
	if _, err := os.Stat(home); !os.IsNotExist(err) {
		t.Fatalf("authoritative adjacent bundle still caused a home write: %v", err)
	}
}

func TestEmbeddedReleaseTTSRefreshesChangedBundleAndPreservesCustomProviders(t *testing.T) {
	root := t.TempDir()
	home := filepath.Join(root, "home")
	executable := filepath.Join(root, "bin", "c3-broker")
	bundle := filepath.Join(home, ".local", "share", "c3", "plugins", "c3", "tts")
	writeCompleteTTSBundleAt(t, bundle)
	custom := filepath.Join(bundle, "tts-pkg", "providers", "custom-voice.py")
	if err := os.WriteFile(custom, []byte("# user voice provider\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	withEmbeddedTTSTestPaths(t, "v0.6.0", executable, home)
	var logged bytes.Buffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })

	// A source checkout there is left as it is.
	git := filepath.Join(home, ".local", "share", "c3", ".git")
	if err := os.Mkdir(git, 0o755); err != nil {
		t.Fatal(err)
	}
	if repaired, err := ensureEmbeddedReleaseTTS(); err != nil || repaired {
		t.Fatalf("source checkout: repaired=%v err=%v", repaired, err)
	}
	if err := os.Remove(git); err != nil {
		t.Fatal(err)
	}

	repaired, err := ensureEmbeddedReleaseTTS()
	if err != nil {
		t.Fatal(err)
	}
	if !repaired {
		t.Fatal("stale user-data TTS bundle was not refreshed on release change")
	}
	previous := bundle + ".previous"
	if got, err := os.ReadFile(filepath.Join(previous, "tts-handler.py")); err != nil || string(got) != "# runtime tts-handler.py\n" {
		t.Fatalf("replaced files not kept: %q, %v", got, err)
	}
	if !strings.Contains(logged.String(), previous) {
		t.Fatalf("log doesn't name %s: %s", previous, logged.String())
	}
	wantHandler, err := fs.ReadFile(ttsassets.Runtime, "tts-handler.py")
	if err != nil {
		t.Fatal(err)
	}
	gotHandler, err := os.ReadFile(filepath.Join(bundle, "tts-handler.py"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotHandler, wantHandler) {
		t.Fatal("tts-handler.py was not updated to the embedded runtime")
	}
	gotCustom, err := os.ReadFile(custom)
	if err != nil || string(gotCustom) != "# user voice provider\n" {
		t.Fatalf("custom voice provider lost: got=%q err=%v", gotCustom, err)
	}

	// Second call with matching files is a no-op.
	repaired, err = ensureEmbeddedReleaseTTS()
	if err != nil || repaired {
		t.Fatalf("matching bundle rewritten: repaired=%v err=%v", repaired, err)
	}

	// Downgrade to an older release runtime refreshes files and keeps custom providers.
	older := fstest.MapFS{}
	for _, relative := range embeddedTTSRuntimeFiles {
		older[filepath.ToSlash(relative)] = &fstest.MapFile{Data: []byte("# older " + relative + "\n"), Mode: 0o644}
	}
	oldRuntime := embeddedTTSRuntime
	embeddedTTSRuntime = older
	t.Cleanup(func() { embeddedTTSRuntime = oldRuntime })
	version.Version = "v0.5.0"

	repaired, err = ensureEmbeddedReleaseTTS()
	if err != nil {
		t.Fatal(err)
	}
	if !repaired {
		t.Fatal("downgrade did not refresh TTS bundle")
	}
	gotHandler, err = os.ReadFile(filepath.Join(bundle, "tts-handler.py"))
	if err != nil || string(gotHandler) != "# older tts-handler.py\n" {
		t.Fatalf("downgraded handler=%q err=%v", gotHandler, err)
	}
	gotCustom, err = os.ReadFile(custom)
	if err != nil || string(gotCustom) != "# user voice provider\n" {
		t.Fatalf("custom voice provider lost on downgrade: got=%q err=%v", gotCustom, err)
	}
}
