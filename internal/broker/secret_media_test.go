package broker

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel/telegram"
	_ "github.com/Andrometiq/c3/internal/channel/web" // these name their keys
	"github.com/Andrometiq/c3/internal/plugin/builtins/stt"
	_ "github.com/Andrometiq/c3/internal/plugin/builtins/tts"
)

// secretHome is a home folder with C3's secrets in it and the working folder "work".
type secretHome struct {
	*testing.T
	path string
}

func newSecretHome(t *testing.T) secretHome {
	t.Helper()
	real, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := secretHome{t, real}
	t.Setenv("HOME", home.path)
	t.Setenv("USERPROFILE", home.path)
	t.Setenv("STT_ENV_FILE", home.at("speech/in.env"))
	t.Setenv("TTS_ENV_FILE", home.at("speech/out.env"))
	t.Setenv("XDG_CONFIG_HOME", home.at("config"))
	t.Setenv("XDG_STATE_HOME", home.at("state"))
	home.write("work/report.pdf")
	home.write("config/c3/mappings.json")
	t.Chdir(home.at("work"))
	return home
}

func (h secretHome) at(path string) string { return filepath.Join(h.path, filepath.FromSlash(path)) }

func (h secretHome) write(path string) string {
	h.Helper()
	path = h.at(path)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		h.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		h.Fatal(err)
	}
	return path
}

func (h secretHome) link(target, name string) string {
	h.Helper()
	_ = os.MkdirAll(filepath.Dir(h.at(name)), 0o700)
	if err := os.Symlink(target, h.at(name)); err != nil {
		h.Skipf("no symbolic links here: %v", err)
	}
	return h.at(name)
}

// send replies with a harmless file and path, and returns what reached the channel.
func (h secretHome) send(path string) (sent []string, names []string, err error) {
	h.Helper()
	ch := &mediaReplyChannel{}
	_, err = dispatchReply(ch, RouteKey{Channel: "telegram", ChatID: -100}, map[string]any{
		"text":  "here it is",
		"media": []any{map[string]any{"path": h.at("work/report.pdf")}, map[string]any{"path": path}},
	})
	for _, part := range ch.sentSnapshot() {
		for _, item := range part.Media {
			sent, names = append(sent, item.Path), append(names, item.Name)
		}
		if err != nil {
			h.Errorf("sent %+v before the refusal", part)
		}
	}
	return sent, names, err
}

func TestReplyRefusesC3sOwnSecrets(t *testing.T) {
	h := newSecretHome(t)
	config := h.at("config/c3/mappings.json")
	token := h.write("state/c3/t3/token.json")
	h.write("dotfiles/keys.json")
	h.write("other/notes.txt")
	hardLink := func(target, name string) string {
		if err := os.Link(target, h.at(name)); err != nil {
			t.Skipf("no hard links here: %v", err)
		}
		return h.at(name)
	}
	toConfig := h.link(config, "work/report.json")
	h.link(h.at("vault"), "config/c3/vault")
	h.link(h.at("other/notes.txt"), "vault/notes.txt")
	h.link(h.at("config/c3"), "work/sub")
	for name, path := range map[string]string{
		"key to T3":               token,
		"its temporary file":      h.write("state/c3/t3/token.json.tmp"),
		"config":                  config,
		"folder below":            h.write("config/c3/backup/old.json"),
		"the folder itself":       h.at("config/c3"),
		"relative":                filepath.Join("..", "config", "c3", "mappings.json"),
		"a link to it":            toConfig,
		"a link to a link":        h.link(toConfig, "work/again.json"),
		"through a linked folder": h.at("work/sub/mappings.json"),
		"what the config links to": func() string {
			h.link(h.at("dotfiles/keys.json"), "config/c3/keys.json")
			return h.at("dotfiles/keys.json")
		}(),
		"a link the config leads to":  h.at("config/c3/vault/notes.txt"),
		"a hard link":                 hardLink(token, "work/token.pdf"),
		"web: CA key":                 h.write("state/c3/web/ca.key"),
		"web: server key":             h.write("state/c3/web/server.key"),
		"web: sessions":               h.write("state/c3/web/sessions.json"),
		"web: board key":              h.write("state/c3/web/boards/capability.key"),
		"web: a cut-off CA key":       h.write("state/c3/web/.ca.key-123"),
		"web: damaged sessions":       h.write("state/c3/web/sessions.json.corrupt-1767225600"),
		"speech keys":                 h.write(".claude/stt.env"),
		"speech keys elsewhere":       h.write("speech/in.env"),
		"voice keys":                  h.write(".claude/tts.env"),
		"voice keys elsewhere":        h.write("speech/out.env"),
		"the prototype's bot token":   h.write(".claude/channels/telegram/.env"),
		"web: upload links":           h.write("state/c3/web/uploads/state.json"),
		"web: cut-off sessions":       h.write("state/c3/web/.sessions.json-123.tmp"),
		"web: cut-off sessions tmp":   h.write("state/c3/web/.sessions.json.123.tmp"),
		"web: a cut-off board key":    h.write("state/c3/web/boards/.capability.key-123.tmp"),
		"web: cut-off board key tmp":  h.write("state/c3/web/boards/.capability.key.123.tmp"),
		"web: a hard link to the key": hardLink(h.write("state/c3/web/boards/capability.key"), "work/x.pdf"),
	} {
		t.Run(name, func(t *testing.T) {
			if _, _, err := (secretHome{t, h.path}).send(path); err == nil || !strings.Contains(err.Error(), "never go to a chat") {
				t.Fatalf("err = %v, want a refusal", err)
			}
		})
	}
}

// The keys are listed where the programs that write them get the path from.
func TestTheListedKeysAreTheOnesWritten(t *testing.T) {
	h := newSecretHome(t)
	if stt.EnvPath() != h.at(".claude/stt.env") || telegram.LegacyEnvPath() != h.at(".claude/channels/telegram/.env") {
		t.Fatalf("%s, %s", stt.EnvPath(), telegram.LegacyEnvPath())
	}
}

func TestReplyRefusesWhatLinuxShowsOfProcesses(t *testing.T) {
	if _, err := os.Stat("/proc/self/environ"); err != nil {
		t.Skip("no /proc here")
	}
	h := newSecretHome(t)
	for _, path := range []string{
		"/proc/self/environ", "/proc/thread-self/environ", fmt.Sprintf("/proc/self/task/%d/environ", os.Getpid()),
		"/proc/self/root/proc/self/environ", h.link("/proc/self/environ", "work/notes.txt"), h.link("/proc/self", "work/me") + "/cmdline",
	} {
		if sent, _, err := h.send(path); err == nil {
			t.Errorf("%s was sent as %v", path, sent)
		}
		if item, err := h.openIn("/", path); err == nil {
			t.Errorf("%s was opened as %s", path, item.Path)
		}
	}
	if sent, _, err := h.send("/proc/self/cwd/report.pdf"); err != nil || sent[1] != h.at("work/report.pdf") {
		t.Errorf("sent %v (%v), want the file outside /proc", sent, err)
	}
}

func TestReplySendsNoLocalFileByItsAddress(t *testing.T) {
	h := newSecretHome(t)
	for address, isSent := range map[string]bool{
		"https://example.com/x.jpg": true, "HTTP://example.com/x.jpg": true, "https://example.com/100%.jpg": true,
		"file://" + h.at("config/c3/mappings.json"): false, "FILE:///etc/hostname": false, " file:///etc/hostname": false, "/etc/hostname": false, "attach://x": false,
	} {
		ch := &mediaReplyChannel{}
		_, err := dispatchReply(ch, RouteKey{Channel: "telegram", ChatID: -100}, map[string]any{"text": "x", "media": []any{map[string]any{"url": address}}})
		if (err == nil) != isSent || !isSent && len(ch.sentSnapshot()) != 0 {
			t.Errorf("%q: %v, sent %+v", address, err, ch.sentSnapshot())
		}
	}
}

func TestAFileWhereAKeysFolderWouldBeRefusesNothing(t *testing.T) {
	for _, path := range []string{".claude/channels", "speech", "state"} {
		t.Run(path, func(t *testing.T) {
			h := newSecretHome(t)
			h.write(path)
			if _, _, err := h.send("report.pdf"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestReplyRefusesASecretBehindALinkedConfig(t *testing.T) {
	h := newSecretHome(t)
	h.write("dotfiles/c3/mappings.json")
	if err := os.RemoveAll(h.at("config/c3")); err != nil {
		t.Fatal(err)
	}
	h.link(h.at("dotfiles/c3"), "config/c3")
	if _, _, err := h.send(h.at("dotfiles/c3/mappings.json")); err == nil {
		t.Fatal("the real folder behind a linked config folder was sent from")
	}
	if err := os.Link(h.at("dotfiles/c3/mappings.json"), h.at("work/hard.json")); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	if _, _, err := h.send(h.at("work/hard.json")); err == nil {
		t.Fatal("a hard link to a file in it was sent")
	}
}

// "link/.." is the parent of what the link leads to. Read as text it would be the folder that the link is in.
func TestReplySendsTheVeryFileItChecked(t *testing.T) {
	h := newSecretHome(t)
	h.write("config/keep") // makes the folder
	h.link(h.at("config/c3"), "work/link")
	separator := string(filepath.Separator)
	h.write("work/mappings.json")
	h.write("work/c3/mappings.json")
	for name, path := range map[string]string{
		"absolute": h.at("work/link") + separator + ".." + separator + "c3" + separator + "mappings.json",
		"relative": "link" + separator + ".." + separator + "c3" + separator + "mappings.json",
	} {
		if sent, _, err := h.send(path); err == nil {
			t.Errorf("%s: %s was sent as %v", name, path, sent)
		}
	}
	sent, _, err := h.send("link" + separator + ".." + separator + "keep")
	if err != nil || len(sent) != 2 || sent[1] != h.at("config/keep") {
		t.Errorf("sent %v (%v), want the file that the system would open", sent, err)
	}
}

// openIn opens the file at path for a reply that may only send from a folder.
func (h secretHome) openIn(folder, path string) (item c3types.MediaItem, err error) {
	h.Helper()
	media, err := openableMedia([]c3types.MediaItem{{Kind: c3types.MediaFile, Path: path, Inside: folder}})
	h.Cleanup(func() { _ = media[0].File().Close() })
	return media[0], err
}

func TestAFileFromAFolderIsTheOneThatWasChecked(t *testing.T) {
	h := newSecretHome(t)
	h.link(h.at("work/report.pdf"), "work/link.pdf")
	for _, path := range []string{h.at("work/report.pdf"), h.at("work/link.pdf")} {
		h.write("work/report.pdf")
		item, err := h.openIn(h.at("work"), path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(h.at("work/report.pdf")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(h.at("work/report.pdf"), []byte("another"), 0o600); err != nil {
			t.Fatal(err)
		}
		if data, err := io.ReadAll(item.File()); string(data) != "x" || err != nil {
			t.Errorf("%s: read %q, %v", path, data, err)
		}
	}
}

func TestNoFileFromElsewhereGoesForAFolder(t *testing.T) {
	h := newSecretHome(t)
	t.Setenv("XDG_CONFIG_HOME", h.at("work/config"))
	own, copied := h.write("work/config/c3/mappings.json"), h.at("work/other-name.json")
	if err := os.Link(own, copied); err != nil {
		t.Fatal(err)
	}
	for name, path := range map[string]string{
		"beside it": h.write("other.pdf"), "a link out": h.link(h.at("other.pdf"), "work/out.pdf"), "a folder": h.at("work"),
		"not there": h.at("work/gone.pdf"), "C3's own": own, "C3's own by another name": copied, "a name like it": h.write("work2/report.pdf"),
	} {
		if item, err := h.openIn(h.at("work"), path); err == nil || !strings.HasPrefix(err.Error(), "nothing was sent: ") {
			t.Errorf("%s: %+v, %v", name, item, err)
		}
	}
	// what is swapped in after the check of the path
	for _, path := range []string{h.at("work/out.pdf"), h.at("work/../other.pdf"), h.at("other.pdf")} {
		if file, _, err := openInside(path, h.at("work")); err == nil {
			t.Errorf("%s was opened as %s", path, file.Name())
		}
	}
}

// A thread in the home folder has the messages of all chats in its folder.
func TestNoFileGoesOutOfAFolderWithC3sState(t *testing.T) {
	h := newSecretHome(t)
	h.link(h.path, "work/up")
	path := h.write("disk/state/c3/queue/a.jsonl")
	h.link(h.at("disk/state"), "state") // it can be on another disk
	h.link(filepath.Dir(path), "work/queue")
	for _, folder := range []string{h.path, h.at("work/up"), h.at("disk"), h.at("state/c3"), filepath.Dir(path), h.at("work/queue")} {
		for _, kind := range []c3types.MediaKind{c3types.MediaFile, c3types.MediaPhoto} {
			item, err := openableMedia([]c3types.MediaItem{{Kind: kind, Path: path, Inside: folder}})
			if err == nil {
				t.Errorf("a %s goes out of %s", kind, folder)
			}
			_ = item[0].File().Close()
		}
	}
}

func TestAReplyClosesWhatItOpened(t *testing.T) {
	h, ch := newSecretHome(t), &mediaReplyChannel{}
	for _, path := range []string{h.at("work/report.pdf"), h.at("work/gone.pdf")} {
		_, _ = dispatchReply(ch, RouteKey{Channel: "telegram", ChatID: -100}, map[string]any{"text": "here", "media": []any{
			map[string]any{"path": h.at("work/report.pdf"), "inside": h.at("work")}, map[string]any{"path": path, "inside": h.at("work")}}})
	}
	files := 0
	for _, part := range ch.sentSnapshot() {
		for _, item := range part.Media {
			if files++; item.File() == nil || !errors.Is(item.File().Close(), os.ErrClosed) {
				t.Errorf("%s is still open, or never was", item.Path)
			}
		}
	}
	if files != 2 {
		t.Errorf("%d files were sent", files)
	}
}

func TestReplyWithAMissingFileSendsNothing(t *testing.T) {
	h := newSecretHome(t)
	if _, _, err := h.send(h.at("work/gone.pdf")); err == nil || !strings.Contains(err.Error(), "gone.pdf") {
		t.Fatalf("err = %v, want one that names the file", err)
	}
}

func TestReplyStillSendsTheRestOfC3sState(t *testing.T) {
	h := newSecretHome(t)
	for _, path := range []string{"state/c3/web/boards/plan/pages/3.html", "state/c3/web/board-files/abc", "state/c3/web/ca.crt", "config/c3-notes.txt", "work/capability.key"} {
		if sent, _, err := h.send(h.write(path)); err != nil || len(sent) != 2 || sent[1] != h.at(path) {
			t.Errorf("%s: sent %v (%v)", path, sent, err)
		}
	}
}

func TestReplyNamesAFileAsTheAgentDid(t *testing.T) {
	h := newSecretHome(t)
	h.write("store/6f1e2c")
	sent, names, err := h.send(h.link(h.at("store/6f1e2c"), "work/invoice.pdf"))
	if err != nil || sent[1] != h.at("store/6f1e2c") || names[0] != "report.pdf" || names[1] != "invoice.pdf" {
		t.Fatalf("sent %v named %v (%v), want the real file under the name that was given", sent, names, err)
	}
}
