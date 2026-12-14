package main

import (
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/mappings"
)

func TestRenderAgyTitle_TopicAndStateIcons(t *testing.T) {
	t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "")
	prevPresence := agyTitleCallerPresence
	agyTitleCallerPresence = func() string { return "conv-1" }
	t.Cleanup(func() { agyTitleCallerPresence = prevPresence })

	tid := int64(101)
	mf := &mappings.MappingsFile{
		SchemaVersion: 1,
		Channels: map[string]mappings.ChannelConfig{
			"telegram": {
				DefaultGroup: "main",
				Topics: []mappings.Topic{
					{ChatID: -100, TopicID: tid, Name: "renamed-topic", Group: "main"},
				},
			},
		},
		SessionAttachmentsByCLI: map[string]map[string]mappings.SessionAttachment{
			"agy": {
				"conv-1": {
					Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "old-name",
					LastAttachedAt: time.Now().UTC(),
				},
				"conv-web-tg": {
					Channel: "web", ChatID: 1, Name: "web",
					Output: &mappings.RouteRef{Channel: "web", ChatID: 1, Name: "web"},
					Routes: []mappings.RouteRef{
						{Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "old-name", Group: "main"},
						{Channel: "web", ChatID: 1, Name: "web"},
					},
					LastAttachedAt: time.Now().UTC(),
				},
				"conv-detached": {
					Channel: "telegram", ChatID: -100, TopicID: &tid, Name: "old-name",
					Detached: true, LastAttachedAt: time.Now().UTC(),
				},
			},
		},
	}
	mpath := writeResumeTestMappings(t, mf)

	cases := []struct {
		name  string
		stdin string
		want  string
	}{
		{
			name:  "idle resolves renamed topic via presence fallback",
			stdin: `{"agent_state":"idle","workspace":{"current_dir":"/work/repo"}}`,
			want:  "✳ renamed-topic",
		},
		{
			name:  "working state shows spinner icon",
			stdin: `{"agent_state":"working","conversation_id":"conv-1"}`,
			want:  "⟳ renamed-topic",
		},
		{
			name:  "tool_use state shows spinner icon",
			stdin: `{"agent_state":"tool_use","conversation_id":"conv-1"}`,
			want:  "⟳ renamed-topic",
		},
		{
			name:  "reviewing state shows pause icon",
			stdin: `{"agent_state":"reviewing","conversation_id":"conv-1"}`,
			want:  "⏸ renamed-topic",
		},
		{
			name:  "tool_confirmation_pending overrides running state with pause icon",
			stdin: `{"agent_state":"working","tool_confirmation_pending":true,"conversation_id":"conv-1"}`,
			want:  "⏸ renamed-topic",
		},
		{
			name:  "error state shows warning icon",
			stdin: `{"agent_state":"error","conversation_id":"conv-1"}`,
			want:  "⚠ renamed-topic",
		},
		{
			name:  "multi-route +web session still prefers Telegram topic name",
			stdin: `{"agent_state":"idle","conversation_id":"conv-web-tg"}`,
			want:  "✳ renamed-topic",
		},
		{
			name:  "detached session falls back to conversation_title then workspace basename",
			stdin: `{"agent_state":"idle","conversation_id":"conv-detached","conversation_title":"Refactor\u001b]0;evil\u0007 auth","workspace":{"current_dir":"/work/repo"}}`,
			want:  "✳ Refactor]0;evil auth",
		},
		{
			name:  "idle with running subagent shows subagent-running icon",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","subagents":[{"name":"research","role":"Reviewer","status":"running"}]}`,
			want:  "⟳🤖 renamed-topic",
		},
		{
			name:  "idle with completed subagent only shows idle star",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","subagents":[{"name":"research","role":"Reviewer","status":"completed"}]}`,
			want:  "✳ renamed-topic",
		},
		{
			name:  "idle with running background task shows task-running icon",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","task_count":1}`,
			want:  "⟳⚙ renamed-topic",
		},
		{
			name:  "idle with both running subagent and running task prefers subagent icon",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","task_count":2,"subagents":[{"name":"self","role":"Builder","status":"running"}]}`,
			want:  "⟳🤖 renamed-topic",
		},
		{
			name:  "idle with completed subagent and running task shows task-running icon",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","task_count":1,"subagents":[{"name":"research","role":"Reviewer","status":"completed"}]}`,
			want:  "⟳⚙ renamed-topic",
		},
		{
			name:  "tool_confirmation_pending beats running subagent and task",
			stdin: `{"agent_state":"idle","tool_confirmation_pending":true,"conversation_id":"conv-1","task_count":1,"subagents":[{"name":"self","status":"running"}]}`,
			want:  "⏸ renamed-topic",
		},
		{
			name:  "idle with camelCase taskCount shows task-running icon",
			stdin: `{"agent_state":"idle","conversation_id":"conv-1","taskCount":2}`,
			want:  "⟳⚙ renamed-topic",
		},
		{
			name:  "error state overrides running subagent and task",
			stdin: `{"agent_state":"error","conversation_id":"conv-1","task_count":1,"subagents":[{"name":"self","status":"running"}]}`,
			want:  "⚠ renamed-topic",
		},
		{
			name:  "active main turn with running subagent keeps working spinner",
			stdin: `{"agent_state":"working","conversation_id":"conv-1","subagents":[{"name":"research","status":"running"}]}`,
			want:  "⟳ renamed-topic",
		},
		{
			name:  "unknown conversation falls back to workspace basename",
			stdin: `{"agent_state":"thinking","conversation_id":"conv-unknown","workspace":{"current_dir":"/work/my-app"}}`,
			want:  "⟳ my-app",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := renderAgyTitle(strings.NewReader(tc.stdin), mpath)
			if got != tc.want {
				t.Fatalf("renderAgyTitle = %q, want %q", got, tc.want)
			}
			if strings.ContainsRune(got, '\x1b') || strings.ContainsRune(got, '\x07') || strings.ContainsRune(got, '\n') {
				t.Fatalf("renderAgyTitle leaked control chars: %q", got)
			}
		})
	}

	// Presence lock must take precedence over an inherited outer ANTIGRAVITY_CONVERSATION_ID.
	t.Run("presence lock beats inherited env var", func(t *testing.T) {
		t.Setenv("ANTIGRAVITY_CONVERSATION_ID", "conv-detached")
		got := renderAgyTitle(strings.NewReader(`{"agent_state":"idle","workspace":{"current_dir":"/work/repo"}}`), mpath)
		if got != "✳ renamed-topic" {
			t.Fatalf("got %q, want presence-resolved topic %q", got, "✳ renamed-topic")
		}
	})
}
