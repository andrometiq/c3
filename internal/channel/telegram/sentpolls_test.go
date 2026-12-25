package telegram

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

func TestAPollResultComesAfterARestart(t *testing.T) {
	for _, name := range []string{"HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"} {
		t.Setenv(name, t.TempDir())
	}
	t.Setenv("C3_TELEGRAM_API_URL", "")
	closed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		result := "true"
		switch path.Base(r.URL.Path) {
		case "sendPoll":
			result = `{"message_id":42,"date":1,"chat":{"id":555,"type":"private"},"poll":{"id":"p1","question":"Lunch?","options":[]}}`
		case "getUpdates":
			result = "[]"
			select {
			case <-closed:
				result = `[{"update_id":7,"poll":{"id":"p1","question":"Lunch?","options":[{"text":"Pizza","voter_count":2}],"total_voter_count":2,"is_closed":true}}]`
			case <-time.After(20 * time.Millisecond):
			}
		}
		fmt.Fprintf(w, `{"ok":true,"result":%s}`, result)
	}))
	defer server.Close()
	start := func() (*Channel, *fakeHost) {
		c, host := &Channel{}, &fakeHost{decision: channel.GateInboundAllow}
		c.cfg.BotToken, c.cfg.APIBaseURL = "1:TEST", server.URL
		if err := c.Start(context.Background(), host); err != nil {
			t.Fatal(err)
		}
		return c, host
	}
	first, _ := start()
	_, err := first.sendPoll(c3types.ReplyArgs{ChatID: 555, Poll: &c3types.PollSpec{Question: "Lunch?", Options: []string{"Pizza", "Tacos"}}})
	_ = first.Stop()
	if err != nil {
		t.Fatal(err)
	}
	second, host := start()
	defer func() { _ = second.Stop() }()
	close(closed)
	for deadline := time.Now().Add(10 * time.Second); host.emitCount() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no result")
		}
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if in := host.emitted[0]; in.Kind != c3types.InboundPollResult || in.ChatID != 555 || in.MessageID != 42 {
		t.Errorf("it came as %+v", in)
	}
}

func TestSentPollsSurviveARestart(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	before, err := loadSentPolls("telegram")
	if err != nil {
		t.Fatal(err)
	}
	topic := int64(7)
	for i := range maxSentPolls + 1 {
		if i > 1 && i < maxSentPolls-1 {
			before.polls = append(before.polls, sentPoll{PollID: strconv.Itoa(i)}) // without a write for each
			continue
		}
		if err := before.Add(sentPoll{PollID: strconv.Itoa(i), ChatID: -100, TopicID: &topic, MessageID: int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	after, err := loadSentPolls("telegram")
	if err != nil || len(after.polls) != maxSentPolls {
		t.Fatalf("%v; it knows %d polls", err, len(after.polls))
	}
	if _, isKnown := after.Get("0"); isKnown {
		t.Error("the oldest one is still there")
	}
	want := sentPoll{PollID: "1000", ChatID: -100, TopicID: &topic, MessageID: 1000}
	if got, _ := after.Get("1000"); !reflect.DeepEqual(got, want) {
		t.Errorf("the newest is %+v", got)
	}
}

func TestABrokenPollFileOnlyCostsTheOldPolls(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	polls, _ := loadSentPolls("telegram")
	if err := polls.Add(sentPoll{PollID: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(polls.path, []byte("[{"), 0o600); err != nil {
		t.Fatal(err)
	}
	polls, err := loadSentPolls("telegram")
	if err == nil || polls.Add(sentPoll{PollID: "2"}) != nil {
		t.Errorf("reading it: %v", err)
	}
	if data, _ := os.ReadFile(polls.path); !strings.HasPrefix(string(data), `[{"poll_id":"2"`) {
		t.Errorf("it is now %s", data)
	}
}
