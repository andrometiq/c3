// Package skills embeds what C3's other agents take from the Claude Code plugin's skills.
package skills

import "embed"

// Board is the board skill's text.
//
//go:embed board/SKILL.md
var Board string

// BoardSamples has the skill's sample pages, under board/samples.
//
//go:embed board/samples/*.html
var BoardSamples embed.FS
