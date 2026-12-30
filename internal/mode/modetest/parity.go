// Package modetest says which piece of C3's protocol (internal/mode) has to reach which of its agents, and checks a text that
// an agent gets against that. A piece that one place lacks makes the agents there behave otherwise than the user was told, and
// nothing else shows it.
package modetest

import (
	"fmt"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/mode"
)

// Surface is a place where agents read the protocol.
type Surface string

const (
	Standalone     Surface = "the text for a terminal's agent"              // instructions of its adapter, or a rules file of its host
	T3Instructions Surface = "the instructions of C3's MCP server in T3"    // cmd/c3-t3-adapter/entry.go
	T3ChatRules    Surface = "the rules with a chat's message in T3"        // sheetFor in cmd/c3-t3-adapter/inbound.go
	T3AgyRules     Surface = "the rules file of Antigravity's c3-t3 plugin" // cmd/c3-broker/t3agy/rules.md
)

// Surfaces are all of them. Boards aren't there: what is written on one is plain text, with rules of its own
// (channel.BoardRules), and none of this.
var Surfaces = []Surface{Standalone, T3Instructions, T3ChatRules, T3AgyRules}

// Piece is a piece of the protocol, and Without why a surface doesn't have it. Name is that of the constant in internal/mode,
// or says what is told there in other words.
type Piece struct {
	Name, Text string
	Without    map[Surface]string
}

const (
	perAsker = "in T3 each answer goes to the chat that asked, so there is no output mode"
	inParts  = "it takes the pieces one by one"
	ownWords = "an adapter whose agent needs it says it in words of its own, beside mode.Combined"
	terminal = "it is about T3; a terminal has the original"
)

// Pieces is the table. Each constant in internal/mode has a row: TestEachPieceIsInTheTable.
var Pieces = []Piece{
	{"FormatRule", mode.FormatRule, nil},
	{"CrispProtocol", mode.CrispProtocol, nil},
	{"MultipartProtocol", mode.MultipartProtocol, nil},
	{"WebPageRule", mode.WebPageRule, nil},
	{"ModeProtocol", mode.ModeProtocol, map[Surface]string{T3Instructions: perAsker, T3ChatRules: perAsker, T3AgyRules: perAsker}},
	{"OnTheGoProtocol", mode.OnTheGoProtocol, map[Surface]string{T3Instructions: perAsker, T3ChatRules: perAsker, T3AgyRules: perAsker}},

	{"T3CrispProtocol", mode.T3CrispProtocol, map[Surface]string{Standalone: terminal}},
	{"T3OnTheGoProtocol", mode.T3OnTheGoProtocol, map[Surface]string{Standalone: terminal}},
	{"T3AttachmentRule", mode.T3AttachmentRule, map[Surface]string{Standalone: ownWords}},
	{"T3TapRule", mode.T3TapRule, map[Surface]string{Standalone: ownWords}},
	{"T3Protocol", mode.T3Protocol, map[Surface]string{Standalone: terminal, T3AgyRules: inParts}},

	{"on-the-go mode: what starts it", `only when the user says "start on-the-go mode" / "switch to the web chat"`, nil},
	{"on-the-go mode: +web", `"+web"`, nil},
	{"on-the-go mode: what ends it", `On "end on-the-go mode" / "back to Telegram", call `, nil},
	{"on-the-go mode: detach", `detach`, nil},
	{"on-the-go mode: replies that are read aloud", "write speakable prose", nil},
}

// Problems compares a surface's text with the table: what is missing, and what is there though the table has a reason against it.
func Problems(surface Surface, text string) (problems []string) {
	for _, piece := range Pieces {
		why, isExempt := piece.Without[surface]
		switch has := strings.Contains(text, piece.Text); {
		case !has && !isExempt:
			problems = append(problems, fmt.Sprintf("%s: %s is missing; add it, or say in modetest.Pieces why it doesn't belong there: %q", surface, piece.Name, piece.Text))
		case has && isExempt:
			problems = append(problems, fmt.Sprintf("%s: %s is there, but modetest.Pieces says that it doesn't belong there, because %s", surface, piece.Name, why))
		}
	}
	return problems
}

// Check fails the test for each problem.
func Check(t *testing.T, surface Surface, text string) {
	t.Helper()
	for _, problem := range Problems(surface, text) {
		t.Error(problem)
	}
}
