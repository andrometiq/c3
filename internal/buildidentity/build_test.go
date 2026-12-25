package buildidentity

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestBuildIdentityEmbedding(t *testing.T) {
	// One shipped binary per flag: dev covers the uninjected default and marker
	// retention in c3-broker; stamped covers -s -w -X injection (the release
	// script and Makefile flag) plus embedded contract retention in the adapter.
	cases := []struct {
		build  string
		binary string
	}{
		{build: "dev", binary: "c3-broker"},
		{build: "test-build-123-dirty", binary: "c3-claude-adapter"},
	}
	for _, tc := range cases {
		t.Run(tc.build+"/"+tc.binary, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), tc.binary)
			args := []string{"build", "-o", dest}
			if tc.build != "dev" {
				args = append(args, "-ldflags", "-s -w -X "+Symbol+"="+tc.build)
			}
			args = append(args, "../../cmd/"+tc.binary)
			if out, err := exec.Command("go", args...).CombinedOutput(); err != nil {
				t.Fatalf("build: %v\n%s", err, out)
			}
			got, err := Read(dest)
			if err != nil || got.Build != tc.build {
				t.Fatalf("%+v %v", got, err)
			}
			if tc.binary == "c3-claude-adapter" && got.Contract == "" {
				t.Fatal("missing embedded contract")
			}
		})
	}
}
func TestBuildIdentityUnreadable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "adapter")
	if _, err := Read(path); err == nil {
		t.Fatal("missing accepted")
	}
	if err := os.WriteFile(path, []byte("not an adapter"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(path); err == nil {
		t.Fatal("arbitrary file accepted")
	}
}
