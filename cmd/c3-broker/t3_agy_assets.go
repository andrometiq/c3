package main

import (
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"text/template"

	"github.com/Andrometiq/c3/internal/mode"
	"github.com/Andrometiq/c3/plugins/c3/skills"
)

// t3AgyText has the rules and skills of the c3-t3 plugin: a file for each skill, named like it. The board skill isn't
// there (t3AgyBoardSkill).
//
//go:embed t3agy/rules.md t3agy/skills/*.md
var t3AgyText embed.FS

// t3AgyMark stands in every text of C3's in the plugin, so that a file of the user's in its place is known as theirs.
const t3AgyMark = "<!-- C3 writes this file anew; what you change here is lost. -->"

// t3AgySampleMark is in the opening note of both sample pages, which go into the plugin as they are.
const t3AgySampleMark = "\n  Sample: "

// t3AgyRules is what Antigravity keeps in its system prompt through every compaction, also in the threads that have no
// chat. The rules of a chat itself come with its first message and are in cmd/c3-t3-adapter (sheetFor). Both have the pieces
// of internal/mode/t3.go.
func t3AgyRules() (string, error) {
	text, err := t3AgyText.ReadFile("t3agy/rules.md")
	if err != nil {
		return "", err
	}
	rules, err := template.New("rules").Parse(string(text))
	if err != nil {
		return "", err
	}
	var out strings.Builder
	err = rules.Option("missingkey=error").Execute(&out, map[string]string{
		"Format": mode.FormatRule, "Crisp": mode.T3CrispProtocol, "Multipart": mode.MultipartProtocol, "OnTheGo": mode.T3OnTheGoProtocol,
		"Attachments": mode.T3AttachmentRule, "Taps": mode.T3TapRule})
	return t3AgyMark + "\n\n" + out.String(), err
}

// t3AgySkills returns the plugin's skills by their names.
func t3AgySkills() (map[string]string, error) {
	files, err := fs.Glob(t3AgyText, "t3agy/skills/*.md")
	if err != nil {
		return nil, err
	}
	board, err := t3AgyBoardSkill()
	if err != nil {
		return nil, err
	}
	all := map[string]string{"c3-board": board}
	for _, file := range files {
		text, err := t3AgyText.ReadFile(file)
		if err != nil {
			return nil, err
		}
		all[strings.TrimSuffix(path.Base(file), ".md")] = string(text)
	}
	for name, text := range all {
		head, body, isWhole := strings.Cut(text, "\n---\n") // what names a skill has to come first
		if !isWhole {
			return nil, fmt.Errorf("the skill %s has no head", name)
		}
		all[name] = head + "\n---\n\n" + t3AgyMark + "\n" + body
	}
	return all, nil
}

// t3AgyBoardSkill is Antigravity's own board skill in T3's terms, with the part on options and screens from Claude Code's,
// whose two sample pages come along.
func t3AgyBoardSkill() (string, error) {
	text := ""
	for _, skill := range agyPluginSkills {
		if skill.Name == "board" {
			text = skill.Content
		}
	}
	_, options, _ := strings.Cut(skills.Board, "\n### Options, screens and a canvas\n")
	options, _, isWhole := strings.Cut(options, "\n## 3. ")
	if !isWhole {
		return "", errors.New("the board skill of Claude Code has no part on options and screens")
	}
	for _, change := range [][2]string{
		{"\nname: board\n", "\nname: c3-board\n"},
		{"Boards need C3's own tools (`attach`, `reply`).", "Use the tools of the MCP server `c3_t3` for it (`attach`, `reply`, …). A thread of T3 Code can have boards beside its\nTelegram topic and the web chat."},
		{"It adds the board beside the routes you hold and keeps your output route (if you hold nothing else, the board becomes it).", "It adds the board beside this thread's other chats and changes nothing for them. T3 may ask the user to allow the call."},
		{"\n## 3. Publish", "\n### Options, screens and a canvas\n" + options + "\n## 3. Publish"},
		{"Without it the call goes to your output route.", "Without it the call goes to the chat that asked, which can be another one."},
		{"- Send the owner the link where they are talking to you, following your output mode (never on the board).", "- Give the owner the link in your answer, in T3 or in the chat where they asked (never on the board)."},
		{"Ask for those on the owner's usual route.", "Ask for those in T3 or in the thread's Telegram chat."},
	} {
		if strings.Count(text, change[0]) != 1 {
			return "", fmt.Errorf("Antigravity's board skill no longer has %q once", change[0])
		}
		text = strings.Replace(text, change[0], change[1], 1)
	}
	return text, nil
}
