package main

import (
	"context"
	"strings"
	"testing"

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
		blocks := textBlocks(t, res)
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

	t.Run("interactive agy is not headless", func(t *testing.T) {
		agyAncestorCommandLines = func() [][]string {
			return [][]string{{"/home/user/.local/bin/agy", "--mode=auto"}}
		}
		if headless, _ := headlessAgyRun(); headless {
			t.Fatal("interactive agy falsely flagged as headless")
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
