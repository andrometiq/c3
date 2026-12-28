package broker

import (
	"path/filepath"
	"testing"
)

func TestHealthFilePath_XDGStateHome(t *testing.T) {
	t.Setenv("C3_HEALTH_FILE", "") // override off
	base := filepath.FromSlash("/tmp/xdgstate")
	t.Setenv("XDG_STATE_HOME", base)
	want := filepath.Join(base, "c3", "health.json")
	if got := HealthFilePath(); got != want {
		t.Errorf("HealthFilePath with XDG set = %q, want %q", got, want)
	}
}

func TestHealthFilePath_FallbackHome(t *testing.T) {
	t.Setenv("C3_HEALTH_FILE", "")
	t.Setenv("XDG_STATE_HOME", "")
	home := filepath.FromSlash("/home/tester")
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	want := filepath.Join(home, ".local", "state", "c3", "health.json")
	if got := HealthFilePath(); got != want {
		t.Errorf("HealthFilePath fallback = %q, want %q", got, want)
	}
}

func TestHealthFilePath_EnvOverride(t *testing.T) {
	custom := filepath.FromSlash("/custom/h.json")
	t.Setenv("C3_HEALTH_FILE", custom)
	if got := HealthFilePath(); got != custom {
		t.Errorf("HealthFilePath override = %q, want %q", got, custom)
	}
}
