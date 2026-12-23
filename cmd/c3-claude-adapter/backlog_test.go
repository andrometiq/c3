package main

import (
	"strings"
	"testing"
)

func TestDecoratePushContent_CarriesNudgeOnBacklog(t *testing.T) {
	isolateAdapterTest(t)
	got := decoratePushContent("hello", 2, "myproject")
	if !strings.Contains(got, "hello") || !strings.Contains(got, "2 pending") || !strings.Contains(got, "fetch_queue") || !strings.Contains(got, "myproject") {
		t.Errorf("push content = %q, want body + '2 pending' + fetch_queue nudge + topic name", got)
	}
	if got := decoratePushContent("hello", 0, "myproject"); got != "hello" {
		t.Errorf("no-backlog push content = %q, want unchanged 'hello'", got)
	}
}
