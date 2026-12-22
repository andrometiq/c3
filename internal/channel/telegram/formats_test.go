package telegram

import "testing"

// Every entry of the format sheet must show as formatting, never as its raw
// markdown. A new entry fails until its example is added here.
func TestEveryTextFormatRenders(t *testing.T) {
	examples := map[string][2]string{
		"**bold**":                      {"**bold**", "<b>bold</b>"},
		"_italic_":                      {"_italic_", "<i>italic</i>"},
		"~~strike~~":                    {"~~strike~~", "<s>strike</s>"},
		"||spoiler||":                   {"||spoiler||", `<span class="tg-spoiler">spoiler</span>`},
		"`code`":                        {"`code`", "<code>code</code>"},
		"```lang⏎code⏎```":              {"```go\nx := 1\n```", `<pre><code class="language-go">x := 1</code></pre>`},
		"[text](url)":                   {"[text](https://x.example)", `<a href="https://x.example">text</a>`},
		"## heading":                    {"## heading", "<b>heading</b>"},
		"- list":                        {"- a\n- b", "• a\n• b"},
		"1. list":                       {"1. a\n2. b", "1. a\n2. b"},
		"| a | b |⏎|---|---|⏎| 1 | 2 |": {"| a | b |\n|---|---|\n| 1 | 2 |", "<pre>a | b\n--+--\n1 | 2</pre>"}, // a native table is sent as markdown
		"> quote":                       {"> quote", "<blockquote>quote</blockquote>"},
		"> long quote|| (folds)":        {"> long\n> quote||", "<blockquote expandable>long\nquote</blockquote>"},
	}
	for _, format := range textFormats {
		example, ok := examples[format]
		if !ok {
			t.Errorf("no example for %q", format)
			continue
		}
		if got := mdToTelegramHTML(example[0]); got != example[1] {
			t.Errorf("%s: %q rendered as %q; want %q", format, example[0], got, example[1])
		}
	}
}

func TestHeadings(t *testing.T) {
	for in, want := range map[string]string{
		"## A **b** `c`": "<b>A b <code>c</code></b>", "# Title #": "<b>Title</b>", "# C#": "<b>C#</b>",
		"#1 is open": "#1 is open", "# ": "# ", "```\n# comment\n```": "<pre># comment</pre>",
	} {
		if got := mdToTelegramHTML(in); got != want {
			t.Errorf("%q rendered as %q; want %q", in, got, want)
		}
	}
}
