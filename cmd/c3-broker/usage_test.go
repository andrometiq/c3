package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strconv"
	"strings"
	"testing"
)

// TestUsageListsAllSubcommands checks that every subcommand dispatched in
// main() (and hookCommands) is documented in usage, except explicit hidden
// test commands and flag aliases.
func TestUsageListsAllSubcommands(t *testing.T) {
	hidden := map[string]bool{
		// Test-only scratch commands for the live matrix harness.
		"inject":     true,
		"test-serve": true,
		// Flag aliases for documented commands.
		"-h":        true,
		"help":      true,
		"-v":        true,
		"--version": true,
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "main.go", nil, 0)
	if err != nil {
		t.Fatalf("parse main.go: %v", err)
	}

	var cmds []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Name.Name != "main" {
			continue
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			sw, ok := n.(*ast.SwitchStmt)
			if !ok {
				return true
			}
			for _, stmt := range sw.Body.List {
				cc, ok := stmt.(*ast.CaseClause)
				if !ok {
					continue
				}
				for _, expr := range cc.List {
					lit, ok := expr.(*ast.BasicLit)
					if !ok || lit.Kind != token.STRING {
						continue
					}
					if name, err := strconv.Unquote(lit.Value); err == nil {
						cmds = append(cmds, name)
					}
				}
			}
			return false
		})
	}
	if len(cmds) == 0 {
		t.Fatal("found no subcommands in main() switch")
	}
	for name := range hookCommands {
		cmds = append(cmds, name)
	}
	for _, h := range hosts {
		if h.installCmd != "" {
			cmds = append(cmds, h.installCmd)
		}
	}

	usageLines := strings.Split(usage, "\n")
	hasCommand := func(name string) bool {
		prefix := "  c3-broker " + name
		for _, line := range usageLines {
			if line == prefix || strings.HasPrefix(line, prefix+" ") {
				return true
			}
		}
		return false
	}

	for _, name := range cmds {
		if hidden[name] {
			continue
		}
		if !hasCommand(name) {
			t.Errorf("subcommand %q is handled in main.go but missing from usage", name)
		}
	}
}
