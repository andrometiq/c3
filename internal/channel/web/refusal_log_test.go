package web

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type loggingBoardHost struct {
	*fakeBoardHost
	lines, bytes int
	last         string
}

func (h *loggingBoardHost) Logf(format string, args ...any) {
	h.last = format
	h.lines++
	h.bytes += len(format)
	for _, arg := range args {
		if text, isText := arg.(string); isText {
			h.bytes += len(text)
		}
	}
}

// A running broker's log only grows, so somebody who isn't signed in must not be able to write to it without limit.
func TestAStrangerCantFillTheLog(t *testing.T) {
	c, host, _ := newBoardTest(t)
	logged := &loggingBoardHost{fakeBoardHost: host}
	c.board.host = logged
	const requests = 500
	path := "/board/" + strings.Repeat("x", 120) + "/act"
	started := time.Now()
	for range requests {
		r := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
		r.Header.Set("X-Board-Part", strings.Repeat("y", 120))
		w := httptest.NewRecorder()
		c.routes().ServeHTTP(w, r)
		if w.Code != http.StatusForbidden && w.Code != http.StatusUnauthorized {
			t.Fatalf("answer %d", w.Code)
		}
	}
	if logged.lines > 2*(refusalsAMinute+1) || logged.lines == 0 {
		t.Errorf("%d requests of a stranger wrote %d lines, %d KB, in %v", requests, logged.lines, logged.bytes>>10, time.Since(started).Round(time.Millisecond))
	}
	if !strings.Contains(logged.last, "not logged") && logged.lines > refusalsAMinute {
		t.Errorf("nothing says that lines are missing; the last is %q", logged.last)
	}
}
