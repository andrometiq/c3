package adaptertest

import (
	"bytes"
	"log"
	"strings"
	"sync"
	"testing"
	"time"
)

// Log is what an adapter has logged; its goroutines may still write to it.
type Log struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

// CaptureLog collects the log until the test ends.
func CaptureLog(t *testing.T) *Log {
	t.Helper()
	l := &Log{}
	before := log.Writer()
	log.SetOutput(l)
	t.Cleanup(func() { log.SetOutput(before) })
	return l
}

func (l *Log) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *Log) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// WaitFor waits until the log contains text.
func (l *Log) WaitFor(t *testing.T, text string) {
	t.Helper()
	for range 400 {
		if strings.Contains(l.String(), text) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("the log never contained %q:\n%s", text, l)
}
