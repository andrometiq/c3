package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mode"
)

// Claude Code cuts longer instructions without telling the agent, so the
// format rule leads and the whole text fits, even with the longest head.
func TestInstructionsLeadWithTheFormatRuleAndFit(t *testing.T) {
	folder := filepath.Join(t.TempDir(), strings.Repeat("d", 100))
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(folder)
	telegramCaps, webCaps := telegram.New().Capabilities(), web.New().Capabilities()
	for name, ack := range map[string]ipc.HelloAckMsg{
		"connected":     {Capabilities: &telegramCaps},
		"no config":     {Capabilities: &telegramCaps, NoConfig: true},
		"no mapping":    {Capabilities: &telegramCaps, NoMapping: true},
		"web, no topic": {Capabilities: &webCaps, NoMapping: true},
	} {
		a := &adapter{}
		a.HelloAck = ack
		out := a.buildInstructions()
		if !strings.HasPrefix(out, mode.FormatRule) {
			t.Errorf("%s: instructions start with %.80q; want the format rule", name, out)
		}
		if length := utf8.RuneCountInString(out); length > mode.MaxInstructionsRunes {
			t.Errorf("%s: instructions are %d characters; want at most %d", name, length, mode.MaxInstructionsRunes)
		}
	}
}
