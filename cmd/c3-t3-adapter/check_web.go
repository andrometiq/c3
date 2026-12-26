package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"slices"
	"strings"
	"time"
)

// webPage is the web chat in a browser that is signed in.
type webPage struct {
	*lab
	address string
	client  http.Client
}

// signIn opens the link that C3 sent to the owner's private chat.
func (l *lab) signIn() (*webPage, error) {
	var token string
	page := &webPage{lab: l}
	page.client.Jar, _ = cookiejar.New(nil)
	err := l.waitFor("the owner gets the link", func() bool {
		for _, text := range l.bot.Texts(0) {
			for _, word := range strings.Fields(text) {
				if address, after, isLink := strings.Cut(word, "/auth#"); isLink {
					page.address, token = address, after
				}
			}
		}
		return token != ""
	})
	if err != nil {
		return nil, err
	}
	return page, page.post("/auth", map[string]any{"token": token})
}

func (p *webPage) post(path string, body map[string]any) error {
	data, _ := json.Marshal(body)
	request, err := http.NewRequestWithContext(p.ctx, http.MethodPost, p.address+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	request.Header.Set("Origin", p.address)
	request.Header.Set("Content-Type", "application/json")
	answer, err := p.client.Do(request)
	if err != nil {
		return err
	}
	defer answer.Body.Close()
	if said, _ := io.ReadAll(answer.Body); answer.StatusCode >= 300 {
		return fmt.Errorf("the web chat says to %s: %s %s", path, answer.Status, said)
	}
	return nil
}

func (p *webPage) says(text string) error {
	return p.post("/send", map[string]any{"text": text, "client_id": fmt.Sprint("check-", time.Now().UnixNano())})
}

// texts are what the page shows of the agent and of C3, the page's own messages left out.
func (p *webPage) texts() (texts []string) {
	ctx, cancel := context.WithTimeout(p.ctx, time.Second) // the stream has no end
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.address+"/events", nil)
	if err != nil {
		return nil
	}
	answer, err := p.client.Do(request)
	if err != nil {
		return nil
	}
	defer answer.Body.Close()
	kind := ""
	for lines := bufio.NewReader(answer.Body); ; {
		line, err := lines.ReadString('\n')
		if err != nil {
			return texts
		}
		if after, isKind := strings.CutPrefix(line, "event: "); isKind {
			kind = strings.TrimSpace(after)
		}
		var shown struct{ Text string }
		if data, isData := strings.CutPrefix(line, "data: "); isData && kind == "message" && json.Unmarshal([]byte(data), &shown) == nil {
			texts = append(texts, shown.Text)
		}
	}
}

func (p *webPage) shows(word string) error {
	has := func(text string) bool { return strings.Contains(text, word) }
	if err := p.waitFor("the web chat shows "+word, func() bool { return slices.ContainsFunc(p.texts(), has) }); err != nil {
		return fmt.Errorf("%w; it has %q", err, p.texts())
	}
	return p.isIdle(1)
}

func (l *lab) checkWeb() error {
	hasChats := func(count int) func() bool {
		return func() bool { return len(l.states().thread(l.threads[0]).Chats) == count }
	}
	l.bot.Says(1, "/web")
	if err := errors.Join(l.waitFor("the thread has the web chat", hasChats(2)), l.sees("This thread has the web chat too.")); err != nil {
		return err
	}
	page, err := l.signIn()
	if err != nil {
		return err
	}
	before := len(l.bot.Texts(1))
	if err := errors.Join(page.says("Reply to this with exactly: BY-WEB"), page.shows("BY-WEB")); err != nil {
		return err
	}
	ask := "Ask me with your AskUserQuestion tool, not with C3's, whether I want tea or coffee, with the options Tea and Coffee. Then reply with exactly the word I-WANT- followed by what I chose, in capitals."
	if err := errors.Join(page.says(ask), page.waitFor("the question", func() bool {
		return slices.ContainsFunc(page.texts(), func(text string) bool { return strings.Contains(text, "Your next message here is the answer.") })
	})); err != nil {
		return err
	}
	time.Sleep(2 * time.Second) // nobody answers within the same one
	if err := errors.Join(page.says("coffee"), page.shows("I-WANT-COFFEE")); err != nil {
		return err
	}
	// The value comes from the context of the message alone.
	if err := errors.Join(page.post("/voice", map[string]any{"enabled": true}), page.says("Reply with exactly the word VOICE- followed by the value of spoken_replies that came with this message."), page.shows("VOICE-ON")); err != nil {
		return err
	}
	time.Sleep(2 * time.Second)
	if now := l.bot.Texts(1); len(now) != before {
		return fmt.Errorf("the topic got %q too", now[before:])
	}

	count := len(page.texts())
	l.bot.Says(1, "Reply to this with exactly: BY-TOPIC")
	if err := errors.Join(l.sees("BY-TOPIC"), l.isIdle(1)); err != nil {
		return err
	}
	if now := page.texts(); len(now) != count {
		return fmt.Errorf("the web chat got %q too", now[count:])
	}
	l.bot.Says(1, "From now on send everything to the web chat: call C3's output tool with target set to web. Then reply with exactly: ALL-THERE")
	if err := page.shows("ALL-THERE"); err != nil {
		return err
	}
	l.bot.Says(1, "Each answer goes where I asked again: call C3's output tool with target set to asker. Then reply with exactly: HERE-AGAIN")
	if err := errors.Join(l.sees("HERE-AGAIN"), l.isIdle(1)); err != nil {
		return err
	}

	l.bot.Says(1, "/web off")
	return errors.Join(l.waitFor("the web chat is gone", hasChats(1)), l.sees("The web chat is off this thread."), l.catchUp())
}
