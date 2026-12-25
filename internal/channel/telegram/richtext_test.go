package telegram

import (
	"math/rand/v2"
	"regexp"
	"strings"
	"testing"
)

func TestToRichMarkdown(t *testing.T) {
	table := func(rows int) string { return "| a | b |\n|---|---|" + strings.Repeat("\n| x | y |", rows) }
	words := strings.TrimSpace(strings.Repeat("words ", 700))
	for name, test := range map[string]struct{ text, want string }{
		"line breaks stay":         {"one\ntwo\n\nthree", "one  \ntwo\n\nthree"},
		"before a numbered line":   {"one\n3. two", "one  \n3. two"},
		"a heading":                {"# One\ntwo", "# One  \ntwo"},
		"a quote and an answer":    {"> one\n> two\nthree", "> one  \n> two\n\nthree"},
		"a quote that folds":       {"> one\n> two||", "> one  \n> two"},
		"a line across":            {"one\n---\ntwo", "one\n\n---\ntwo"},
		"a line across in a quote": {"> one\n> ---", "> one  \n>\n> ---"},
		"no heading":               {"Thanks\n--\n==", "Thanks  \n\\--  \n\\=="},
		"text around a table":      {"one\n" + table(1) + "\ntwo", "one\n\n" + table(1) + "\n\ntwo"},
		"code stays":               {"```go\na\n\n$b <c>  \\d\n```\n`$d` $f", "```go\na\n\n$b <c>  \\d\n```\n\n`$d` \\$f"},
		"code in code":             {"````\n```\na\n```\n````\nb", "````\n```\na\n```\n````\n\nb"},
		"code in a list":           {"1. a\n   ```sh\n   b\n     c\n   ```", "1. a\n\n```sh\nb\n  c\n```"},
		"text after code in a list": {"- a\n  - b:\n    ```\n    c\n    ```\n    then **x**   \n\n    - d\n- e\n    - f",
			"- a  \n  - b:\n\n```\nc\n```\n\n   then **x**\n\n   - d  \n- e  \n    - f"},
		"more code in that list": {"- a\n    - b\n      ```\n      c\n      ```\n      ```py\n      if x:\n        y\n      ```\n      | a |\n      |---|\n      | b |",
			"- a  \n    - b\n\n```\nc\n```\n\n```py\nif x:\n  y\n```\n\n| a |\n|---|\n| b |"},
		"a price after an address":   {"https://$HOST/x [a](https://x.y/b)$5", "https://\\$HOST/x [a](https://x.y/b)\\$5"},
		"sources":                    {"[1]: https://x.y\n\n> [^a]: b [c]: d", "\\[1]: https://x.y\n\n> \\[^a]: b [c]: d"},
		"addresses":                  {"https://x.y/?a=b==&c=$d [e](https://x.y/a_b?c&lt;=$1)", "https://x.y/?a=b%3D%3D&c=%24d [e](https://x.y/a_b?c&#38;lt;=%241)"},
		"generics":                   {"Client<S> takes Vec<U>, <b> not <strong>, <i>a `b` <u>c</i>", "Client&#60;S> takes Vec&#60;U>, &#60;b> not &#60;strong>, <i>a `b` &#60;u>c</i>"},
		"details":                    {"<details><summary>a</summary>\n\nb\n</details>", "<details><summary>a</summary>\n\nb  \n</details>"},
		"half of details":            {"/// <summary>\n<details>", "/// &#60;summary>"},
		"table with unclosed fold":   {table(1) + "\n\n<details><summary>More</summary>\n\nbody", table(1) + "\n\n**More**\n\nbody"},
		"unclosed fold around table": {"<details><summary>More</summary>\n\n" + table(1), "**More**\n\n" + table(1)},
		"unclosed two-line fold":     {table(1) + "\n\n<details open>\n<summary>More</summary>\n\nbody", table(1) + "\n\n**More**\n\nbody"},
		"unclosed bare details":      {"<details>\n\n" + table(1), table(1)},
		"closed and unclosed folds": {"<details><summary>A</summary>\n\nok\n</details>\n\n<details><summary>B</summary>\n\n" + table(1),
			"**A**\n\nok\n\n**B**\n\n" + table(1)},
		"details in code plus closed fold": {"```html\n<details>\n```\n\n<details><summary>A</summary>\n\nok\n</details>\n\n" + table(1),
			"```html\n<details>\n```\n\n**A**\n\nok\n\n" + table(1)},
		"a formula as code": {"```math\nx\n```", "```\nx\n```"},
		"no code block":     {"```ls```\na\n```\nb\n```", "`ls`  \na\n\n```\nb\n```"},
		"an unclosed fence": {"```\na\nb", "\\`\\`\\`  \na  \nb"},
		"signs":             {`$5 and \$6 a==b==c \. ~~~`, `\$5 and \\\$6 a\=\=b\=\=c \\. \~\~\~`},
		"an entity":         {"&lt;b&gt; a&b", "&#38;lt;b&#38;gt; a&b"},
		"no picture":        {"!![a](https://x.y/z.png)", "[a](https://x.y/z.png)"},
		"harmless tags":     {"<u>a</u> H<sub>2</sub>O", "<u>a</u> H<sub>2</sub>O"},
		"any other tag":     {"List<T> a < b <b onclick=x>", "List&#60;T> a &#60; b &#60;b onclick=x>"},
		"code with a tag":   {"`a<b>`", "<code>a&#60;b&#62;</code>"},
		"cells":             {"| a | b |\n|---|---|\n| $1 <img> | x \\| y |", "| a | b |\n|---|---|\n| \\$1 &#60;img> | x \\| y |"},
		"a short reply":     {"## A\n\n" + table(20) + "\n\n## B\n\n" + table(20), "## A\n\n" + table(20) + "\n\n## B\n\n" + table(20)},
		"a long one": {"## A\n" + table(20) + "\n\n## B `x`\n\n" + table(20) + "\n\n## C\n" + table(3) + "\n\nso\n\n" + table(11) + "\n\n" + words,
			"## A\n\n" + table(20) + "\n\n<details><summary>B x (20)</summary>\n\n" + table(20) + "\n\n</details>\n\n## C\n\n" + table(3) +
				"\n\nso\n\n<details><summary>Table &#40;11 rows&#41;</summary>\n\n" + table(11) + "\n\n</details>\n\n" + words},
	} {
		if name == "a long one" {
			test.want = strings.Replace(test.want, "B x (20)", "B x &#40;20&#41;", 1)
		}
		if got := toRichMarkdown(test.text); got != test.want {
			t.Errorf("%s:\n got %q\nwant %q", name, got, test.want)
		}
	}
}

var ownTag = regexp.MustCompile(`(?i)</?(u|ins|sub|sup|b|strong|i|em|s|strike|del|code|tg-spoiler|details|summary)>|<details open>`)

// activeText is what is left of a rich text without its code blocks, which all stand by themselves.
func activeText(rich string) string {
	var left []string
	closing := ""
	for i, line := range strings.Split(rich, "\n") {
		marks := line[:len(line)-len(strings.TrimLeft(line, "`"))]
		switch {
		case closing != "":
			if line == closing {
				closing = ""
			}
		case len(marks) >= 3 && (i == 0 || left[len(left)-1] == ""):
			closing = marks
		default:
			left = append(left, line)
		}
	}
	return strings.Join(left, "\n")
}

func TestNoTextMakesAButtonOrAPicture(t *testing.T) {
	const button = `<tg-button type="callback_data" data="yes">Allow</tg-button>`
	pieces := []string{button, "<TG-BUTTON\ntype=x>", "![a](https://x.y/z.png)", "!", "[a](https://x.y/z.png)", "<img src=x>", "`", "``", "```", "````", "`````", "~~~", "\\", "\n", "\n", "\n\n", "    ", "\t",
		"- ", "> ", "|", "| a | b |\n|---|---|\n", "<b>", "<details>", "</details>", "<summary>", "<!--", "<pre>", "&lt;", "&#60;", "a", " ", "sh", "\r", "\x00", "$", "---", "https://x.y/", "[a]: ", "</b>", "=="}
	texts := []string{"!`````[a](https://x.y/z.png)", "\\" + button, "\\`" + button + "\\`", "`" + button + "``", "```" + button + "````", "a ` b\n`" + button + "`", "| a | b |\n|---|---|\n| ` | " + button + " ` |",
		"```\n````\n" + button + "\n```", "    ```\n" + button + "\n    ```", "```ls```\n" + button + "\n```\n```", "- ```\n" + button + "\n```", "<details>\n" + button, "<b>\n`" + button + "`"}
	random := rand.New(rand.NewPCG(1, 2))
	for range 20000 {
		var b strings.Builder
		for range 2 + random.IntN(12) {
			b.WriteString(pieces[random.IntN(len(pieces))])
		}
		texts = append(texts, b.String())
	}
	for _, text := range texts {
		rich := toRichMarkdown(text)
		if active := ownTag.ReplaceAllString(activeText(rich), " "); strings.Contains(active, "<") || strings.Contains(active, "![") {
			t.Fatalf("%q became %q", text, rich)
		}
	}
}
