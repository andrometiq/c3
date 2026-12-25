package main

import (
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func TestNewsOfThreadsWithoutAChat(t *testing.T) {
	const patience = newsPatience * 2 * time.Millisecond
	const (
		failed = `{"id":"a","status":"failed","latestRunCompletedAt":"2026-01-01T00:00:00Z"}`
		asks   = `{"id":"a","activityRunStatus":"waiting","pendingRuntimeRequest":{"id":"request:1","kind":"command","createdAt":"2026-01-01T00:00:00Z"}}`
	)
	server, chat, folder := newFakeT3(), newFakeBroker(t), t.TempDir()
	shows := func(threads string) {
		t.Helper()
		server.set(func() {
			server.shell.Threads = nil
			if err := json.Unmarshal([]byte(`{"threads":[`+threads+`]}`), &server.shell); err != nil {
				t.Fatal(err)
			}
		})
	}
	start := func() *adapter {
		t.Helper()
		a := newAdapter(t, server, folder)
		if err := a.takeRequests(); err != nil {
			t.Fatal(err)
		}
		return a
	}
	expectNews := func(want ...string) {
		t.Helper()
		got := func() (got []string) { chat.set(func() { got = slices.Clone(chat.news) }); return got }
		eventually(t, "news", func() bool { return len(got()) >= len(want) })
		if time.Sleep(4 * patience); !slices.Equal(got(), want) {
			t.Fatalf("got %q, want %q", got(), want)
		}
	}
	shows(`{"id":"b","status":"running","activityRunStatus":"running"},{"id":"` + threadID + `","status":"failed","latestRunCompletedAt":"2026-01-01T00:00:00Z"}`)
	first := start()
	expectNews() // one works, and the other has a chat
	shows(asks[:len(asks)-1] + `,"lastVisitedAt":"2026-01-01T00:00:01Z"}`)
	expectNews() // somebody has it open in T3
	shows(asks)
	time.Sleep(patience / 4)
	shows(`{"id":"a"}`)
	expectNews() // answered at once
	shows(asks)
	expectNews("a " + forApproval)
	first.stop()
	first = start()
	expectNews("a " + forApproval)
	chat.set(func() { chat.isPicky = true }) // Telegram is away, say
	shows(failed)
	eventually(t, "it is tried again", func() (isAgain bool) { chat.set(func() { isAgain = len(chat.news) >= 3 }); return isAgain })
	chat.set(func() { chat.isPicky, chat.news = false, nil })
	expectNews("a failed")
	first.stop()
	start()
	expectNews("a failed")
}
