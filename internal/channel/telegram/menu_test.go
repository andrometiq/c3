package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/t3"
)

// menuServer is Telegram as far as the menu goes. It tells every request.
type menuServer struct {
	menu     json.RawMessage
	requests chan string
	failures int
}

func (s *menuServer) RequestWithContext(_ context.Context, _, method string, params map[string]any, opts *gotgbot.RequestOpts) (json.RawMessage, error) {
	if opts == nil || opts.APIURL != "http://bot.example" {
		return nil, errors.New("not the address that is set")
	}
	if s.failures > 0 { // as after a start without a network
		s.failures--
		return nil, errors.New("no route")
	}
	if scope, _ := json.Marshal(params["scope"]); string(scope) != `{"type":"default"}` {
		return nil, fmt.Errorf("Telegram refuses the scope %s", scope)
	}
	if method == "getMyCommands" {
		s.requests <- "get"
		return s.menu, nil
	}
	s.menu, _ = json.Marshal(params["commands"])
	var names []string
	var commands []gotgbot.BotCommand
	_ = json.Unmarshal(s.menu, &commands)
	for _, command := range commands {
		if len(command.Description) < 3 || len(command.Description) > 256 {
			return nil, errors.New("Telegram refuses this description")
		}
		names = append(names, command.Command)
	}
	s.requests <- strings.Join(names, " ")
	return json.RawMessage("true"), nil
}

func (s *menuServer) GetAPIURL(*gotgbot.RequestOpts) string { return "" }

func (s *menuServer) FileURL(string, string, *gotgbot.RequestOpts) string { return "" }

func TestTheMenuFollowsT3SupportWithFewRequests(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	tick, check := menuTick, menuCheck
	menuTick = time.Millisecond
	t.Cleanup(func() { menuTick, menuCheck = tick, check })
	server := &menuServer{menu: json.RawMessage("[]"), requests: make(chan string, 100), failures: 5}
	start := func() (stop func()) {
		c := &Channel{host: &fakeHost{}, endpoints: []string{"http://bot.example"}, bot: &gotgbot.Bot{Token: "test", BotClient: server}}
		c.ctx, c.cancel = context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); c.keepMenu() }()
		return func() { c.cancel(); <-done }
	}
	expect := func(wants ...string) {
		t.Helper()
		for _, want := range wants {
			select {
			case got := <-server.requests:
				if got != want {
					t.Errorf("Telegram got %q, want %q", got, want)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("Telegram didn't get %q", want)
			}
		}
		time.Sleep(30 * time.Millisecond) // many ticks
		if len(server.requests) > 0 {
			t.Errorf("Telegram got %q too", <-server.requests)
		}
	}
	stop := start()
	defer func() { stop() }()
	expect("get", "status queue drain private watch")
	if err := t3.SetOn(true); err != nil {
		t.Fatal(err)
	}
	expect("get", "t3 commands stop now sleep wake new model effort options web compact status queue drain private watch")
	stop()
	stop = start() // Telegram has it already
	expect("get")
	stop()
	menuCheck, server.menu = 10*time.Millisecond, json.RawMessage(`[{"command":"other","description":"from elsewhere"}]`)
	stop = start()
	for _, want := range []string{"get", "t3 commands stop now sleep wake new model effort options web compact status queue drain private watch", "get"} {
		if got := <-server.requests; got != want {
			t.Errorf("Telegram got %q, want %q", got, want)
		}
	}
}
