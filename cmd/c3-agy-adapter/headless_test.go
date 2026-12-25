package main

import (
	"context"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/adaptercore/adaptertest"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestHeadlessAgyGuard(t *testing.T) {
	orig := agyAncestorCommandLines
	defer func() { agyAncestorCommandLines = orig }()

	t.Run("detects agy -p and refuses attach", func(t *testing.T) {
		agyAncestorCommandLines = func() [][]string {
			return [][]string{{"/usr/local/bin/agy", "--mode=auto", "-p", "run check"}}
		}
		headless, cmdline := headlessAgyRun()
		if !headless || !strings.Contains(cmdline, "-p") {
			t.Fatalf("expected headless=true, got (%v, %q)", headless, cmdline)
		}
		a := newAdapter()
		res, err := a.toolAttach(context.Background(), &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{Arguments: []byte(`{"name":"dev"}`)},
		})
		if err != nil {
			t.Fatal(err)
		}
		if !res.IsError {
			t.Fatal("expected headless toolAttach refusal to set IsError=true")
		}
		blocks := adaptertest.TextBlocks(t, res)
		if len(blocks) != 1 || !strings.Contains(blocks[0], "headless") && !strings.Contains(blocks[0], "non-interactive") {
			t.Fatalf("expected headless refusal, got %v", blocks)
		}
	})

	t.Run("detects agy --print", func(t *testing.T) {
		agyAncestorCommandLines = func() [][]string {
			return [][]string{{"agy", "--print", "hello"}}
		}
		if headless, _ := headlessAgyRun(); !headless {
			t.Fatal("expected headless=true for --print")
		}
	})

	// `agy --help` lists -p and --prompt as aliases of --print, and its flag
	// parser takes one or two dashes with an optional =value. `agy -c --prompt`
	// continues the operator's last conversation headless, so every spelling
	// must be caught.
	t.Run("detects every print-flag spelling", func(t *testing.T) {
		for _, argv := range [][]string{
			{"agy", "--prompt", "review the diff"},
			{"agy", "--prompt=review the diff"},
			{"agy", "-prompt", "review the diff"},
			{"agy", "-p=review the diff"},
			{"agy", "--p", "review the diff"},
			{"agy", "-print", "review the diff"},
			{"agy", "--print=true"},
			{"agy", "-c", "--prompt", "continue"},
			{"agy", "--print-timeout", "30s", "-p", "x"},
		} {
			agyAncestorCommandLines = func() [][]string { return [][]string{{"sh", "-c", "x"}, argv} }
			if headless, _ := headlessAgyRun(); !headless {
				t.Errorf("%q not detected as headless", argv)
			}
		}
	})

	t.Run("interactive flags that only look like print are not headless", func(t *testing.T) {
		for _, argv := range [][]string{
			{"agy", "--prompt-interactive", "start here"},
			{"agy", "-i", "start here"},
			{"agy", "--print-timeout", "30s"},
			{"agy", "--prompt-interactive=--prompt"},
			{"agy", "-c"},
			{"agy", "--", "p"},
		} {
			agyAncestorCommandLines = func() [][]string { return [][]string{argv} }
			if headless, _ := headlessAgyRun(); headless {
				t.Errorf("%q falsely flagged as headless", argv)
			}
		}
	})

	t.Run("interactive agy is not headless", func(t *testing.T) {
		agyAncestorCommandLines = func() [][]string {
			return [][]string{{"/home/user/.local/bin/agy", "--mode=auto"}}
		}
		if headless, _ := headlessAgyRun(); headless {
			t.Fatal("interactive agy falsely flagged as headless")
		}
	})

	t.Run("detects Windows exe basenames", func(t *testing.T) {
		for _, argv := range [][]string{
			{`C:\Users\dev\.local\bin\agy.exe`, "-p", "check"},
			{`C:\Program Files\Antigravity\ANTIGRAVITY.EXE`, "--print", "check"},
			{`antigravity-cli.exe`, "--prompt=check"},
		} {
			agyAncestorCommandLines = func() [][]string { return [][]string{argv} }
			if headless, _ := headlessAgyRun(); !headless {
				t.Errorf("%q not detected as headless", argv)
			}
		}
	})

	t.Run("C3_ALLOW_HEADLESS_ATTACH=1 overrides guard", func(t *testing.T) {
		t.Setenv("C3_ALLOW_HEADLESS_ATTACH", "1")
		agyAncestorCommandLines = func() [][]string {
			return [][]string{{"agy", "-p", "explicitly allowed"}}
		}
		if headless, _ := headlessAgyRun(); headless {
			t.Fatal("expected C3_ALLOW_HEADLESS_ATTACH=1 to disable guard")
		}
	})
}
