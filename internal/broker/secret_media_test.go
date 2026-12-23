package broker

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReplyRefusesC3sOwnSecretsAsMedia(t *testing.T) {
	home := t.TempDir()
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	t.Setenv("XDG_STATE_HOME", filepath.Join(home, "state"))
	write := func(parts ...string) string {
		t.Helper()
		path := filepath.Join(append([]string{home}, parts...)...)
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	link := func(target, name string) string {
		t.Helper()
		path := filepath.Join(home, name)
		if err := os.Symlink(target, path); err != nil {
			t.Skipf("no symbolic links here: %v", err)
		}
		return path
	}
	token := write("state", "c3", "t3", "token.json")
	config := write("config", "c3", "mappings.json")
	nested := write("config", "c3", "backup", "old.json")
	harmless := write("work", "report.pdf")
	page := write("state", "c3", "web", "page.html")
	folderLink := link(filepath.Dir(token), "looks-harmless")
	toConfig := link(config, "report.json")
	t.Chdir(filepath.Join(home, "work"))

	for name, test := range map[string]struct {
		path    string
		refused bool
	}{
		"key to T3":             {token, true},
		"config":                {config, true},
		"folder below":          {nested, true},
		"the folder itself":     {filepath.Dir(config), true},
		"relative path":         {filepath.Join("..", "config", "c3", "mappings.json"), true},
		"through a linked file": {toConfig, true},
		"a link to a link":      {link(toConfig, "again.json"), true},
		"through a folder link": {filepath.Join(folderLink, "token.json"), true},
		"the owner's own file":  {harmless, false},
		"C3's other state":      {page, false},
		"a file that isn't":     {filepath.Join(home, "config", "c3-notes.txt"), false},
	} {
		t.Run(name, func(t *testing.T) {
			ch := &mediaReplyChannel{}
			_, err := dispatchReply(ch, RouteKey{Channel: "telegram", ChatID: -100}, map[string]any{
				"text":  "here it is",
				"media": []any{map[string]any{"path": harmless}, map[string]any{"path": test.path}},
			})
			sent := len(ch.sentSnapshot())
			if test.refused && (err == nil || !strings.Contains(err.Error(), "never go to a chat") || sent != 0) {
				t.Fatalf("err = %v with %d messages sent, want a refusal and none", err, sent)
			}
			if !test.refused && (err != nil || sent != 3) {
				t.Fatalf("err = %v with %d messages sent, want all three", err, sent)
			}
		})
	}
}

func TestReplyRefusesALinkedConfigFolder(t *testing.T) {
	home := t.TempDir()
	dotfiles := filepath.Join(home, "dotfiles")
	config := filepath.Join(home, "config")
	if err := os.MkdirAll(dotfiles, 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.MkdirAll(config, 0o700)
	if err := os.Symlink(dotfiles, filepath.Join(config, "c3")); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	secret := filepath.Join(dotfiles, "mappings.json")
	if err := os.WriteFile(secret, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", config)
	t.Setenv("XDG_STATE_HOME", home)
	_, err := dispatchReply(&mediaReplyChannel{}, RouteKey{Channel: "telegram", ChatID: -100},
		map[string]any{"text": "x", "media": []any{map[string]any{"path": secret}}})
	if err == nil {
		t.Fatal("the real folder behind a linked config folder was sent from")
	}
}
