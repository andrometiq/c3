package mode_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/channel/telegram"
	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/internal/mode/modetest"
)

// The other surfaces are checked where they are made: each adapter's instructions in adaptertest.RunInstructionsLimit, T3's in
// cmd/c3-t3-adapter, and the rules files in cmd/c3-broker.
func TestCombinedHasAllOfTheProtocol(t *testing.T) {
	modetest.Check(t, modetest.Standalone, mode.FormatRule+mode.Combined(telegram.New().Capabilities()))
}

// A new constant has to be in the table, so that somebody decides for each surface.
func TestEachPieceIsInTheTable(t *testing.T) {
	noText := []string{"MaxInstructionsRunes"}
	sources, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, source := range sources {
		if strings.HasSuffix(source, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), source, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, declared := range file.Decls {
			constants, isGroup := declared.(*ast.GenDecl)
			if !isGroup || constants.Tok != token.CONST {
				continue
			}
			for _, spec := range constants.Specs {
				for _, name := range spec.(*ast.ValueSpec).Names {
					if name.IsExported() && !slices.Contains(noText, name.Name) {
						names = append(names, name.Name)
					}
				}
			}
		}
	}
	if len(names) < 11 {
		t.Fatalf("found only %q", names)
	}
	for _, name := range names {
		if !slices.ContainsFunc(modetest.Pieces, func(piece modetest.Piece) bool { return piece.Name == name }) {
			t.Errorf("mode.%s isn't in modetest.Pieces: say there which surfaces have it", name)
		}
	}
	for _, piece := range modetest.Pieces {
		if strings.HasSuffix(piece.Name, "Protocol") || strings.HasSuffix(piece.Name, "Rule") {
			if !slices.Contains(names, piece.Name) {
				t.Errorf("modetest.Pieces has %s, which internal/mode no longer has", piece.Name)
			}
		}
		for surface, why := range piece.Without {
			if why == "" || !slices.Contains(modetest.Surfaces, surface) {
				t.Errorf("%s isn't for %q because %q", piece.Name, surface, why)
			}
		}
	}
}

// Whatever a surface drops shows, and whatever it takes on against the table does too.
func TestTheTableNoticesEachPiece(t *testing.T) {
	for _, surface := range modetest.Surfaces {
		var whole string
		for _, piece := range modetest.Pieces {
			if _, isExempt := piece.Without[surface]; !isExempt {
				whole += piece.Text + "\n\n"
			}
		}
		if problems := modetest.Problems(surface, whole); len(problems) != 0 {
			t.Errorf("with every piece there are %q", problems)
		}
		for _, piece := range modetest.Pieces {
			_, isExempt := piece.Without[surface]
			text := whole + piece.Text
			if !isExempt {
				text = strings.ReplaceAll(whole, piece.Text, "")
			}
			if problems := modetest.Problems(surface, text); !slices.ContainsFunc(problems, func(problem string) bool { return strings.Contains(problem, ": "+piece.Name+" is ") }) {
				t.Errorf("%s: nothing is said of %s", surface, piece.Name)
			}
		}
	}
}
