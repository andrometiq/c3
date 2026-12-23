package web

import (
	"context"
	"net"
	"net/http"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// TestStartKeepsTryingUntilItsAddressIsUp: the listen address is a tailnet one
// that comes up after the broker. Web and the boards start at once, the bind is
// retried with a wait that doubles up to 30 s, and then the pages are served.
func TestStartKeepsTryingUntilItsAddressIsUp(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	// The error is the system's own: 192.0.2.10 (TEST-NET-1) is on no host.
	_, notUp := net.Listen("tcp", "192.0.2.10:8371")
	if notUp == nil {
		t.Skip("this host binds addresses it doesn't have")
	}
	synctest.Test(t, func(t *testing.T) {
		host := newFakeBoardHost()
		host.webConfig.Listen = "192.0.2.10:8371"
		c := New()
		const failures = 7
		var waits []time.Duration
		last := time.Now()
		served := newFakeListener()
		c.listenFunc = func(_, _ string) (net.Listener, error) {
			waits = append(waits, time.Since(last))
			last = time.Now()
			if len(waits) <= failures {
				return nil, notUp
			}
			return served, nil
		}
		if err := c.Start(t.Context(), host); err != nil {
			t.Fatalf("Start gave up on an address that isn't up yet: %v", err)
		}
		if err := c.board.Start(t.Context(), host); err != nil {
			t.Fatalf("boards did not start with web: %v", err)
		}
		if _, err := c.MintLoginLink(42); c.MissingAddress() != "192.0.2.10:8371" || err == nil || !strings.Contains(err.Error(), "192.0.2.10:8371") {
			t.Errorf("before the address is up: missing %q, login link error %v", c.MissingAddress(), err)
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if _, err := c.MintLoginLink(42); c.MissingAddress() != "" || err != nil {
			t.Errorf("once it is up: missing %q, login link error %v", c.MissingAddress(), err)
		}
		want := []time.Duration{0, 1, 2, 4, 8, 16, 30, 30}
		for i := range want {
			want[i] *= time.Second
		}
		if !slices.Equal(waits, want) {
			t.Errorf("waits between binds = %v, want %v", waits, want)
		}
		logs := host.logText()
		if got := strings.Count(logs, "retrying until it does"); got != 1 {
			t.Errorf("the failure was logged %d times, want once:\n%s", got, logs)
		}
		if got := strings.Count(logs, "web: listening on 192.0.2.10:8371"); got != 1 {
			t.Errorf("the recovery was logged %d times, want once:\n%s", got, logs)
		}
		if err := c.Stop(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-served.done:
		default:
			t.Error("Stop left the late listener open")
		}
	})
}

func TestALateListenerServesThePages(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	host := newFakeBoardHost()
	c := New()
	address := make(chan string, 1)
	attempts := 0
	c.listenFunc = func(network, _ string) (net.Listener, error) {
		if attempts++; attempts == 1 {
			return nil, &net.OpError{Op: "listen", Net: network, Err: syscall.EADDRNOTAVAIL}
		}
		listener, err := net.Listen(network, "127.0.0.1:0")
		if err == nil {
			address <- listener.Addr().String()
		}
		return listener, err
	}
	if err := c.Start(t.Context(), host); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	select {
	case bound := <-address:
		response, err := http.Get("http://" + bound + "/healthz")
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("healthz = %d", response.StatusCode)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the bind was not retried")
	}
}

func TestStopEndsTheBindRetries(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		c := New()
		attempts := 0
		c.listenFunc = func(_, _ string) (net.Listener, error) {
			attempts++
			return nil, syscall.EADDRNOTAVAIL
		}
		if err := c.Start(context.Background(), newFakeBoardHost()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(1500 * time.Millisecond)
		start := time.Now()
		if err := c.Stop(); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(start); waited != 0 {
			t.Errorf("Stop waited %v for the retry", waited)
		}
		time.Sleep(5 * time.Minute)
		if attempts != 2 {
			t.Errorf("binds = %d, want 2, none after Stop", attempts)
		}
	})
}

// TestStartRefusesAPortInUseAtOnce: only a missing address is waited for.
func TestStartRefusesAPortInUseAtOnce(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	host := newFakeBoardHost()
	host.webConfig.Listen = occupied.Addr().String()
	c := New()
	if err := c.Start(t.Context(), host); err == nil {
		_ = c.Stop()
		t.Fatal("Start accepted a port another process holds")
	}
}
