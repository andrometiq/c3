package telegram

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/PaulSonOfLars/gotgbot/v2"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

func TestConvertInbound_TextMessage(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId: 868,
		From:      &gotgbot.User{Id: 42, Username: "alice"},
		Chat:      gotgbot.Chat{Id: -1001234567890},
		Date:      1715151931,
		Text:      "hello",
	}
	in := convertInbound("telegram", msg, "", nil)
	if in == nil {
		t.Fatal("expected Inbound, got nil")
	}
	if in.Text != "hello" {
		t.Errorf("Text=%q", in.Text)
	}
	if in.ChatID != -1001234567890 {
		t.Errorf("ChatID=%d", in.ChatID)
	}
	if in.Sender.UserID != 42 || in.Sender.Username != "alice" {
		t.Errorf("Sender=%+v", in.Sender)
	}
	if in.TopicID != nil {
		t.Errorf("TopicID should be nil for non-topic, got %v", in.TopicID)
	}
}

func TestConvertInbound_TopicMessage(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId:       100,
		MessageThreadId: 281,
		IsTopicMessage:  true,
		From:            &gotgbot.User{Id: 42},
		Chat:            gotgbot.Chat{Id: -100},
		Text:            "in topic",
	}
	in := convertInbound("telegram", msg, "", nil)
	if in.TopicID == nil || *in.TopicID != 281 {
		t.Errorf("TopicID = %v, want &281", in.TopicID)
	}
}

func TestConvertInbound_VoiceMessage(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId: 1,
		From:      &gotgbot.User{Id: 42},
		Chat:      gotgbot.Chat{Id: -100},
		Voice: &gotgbot.Voice{
			FileId:       "AwACAgUAAyEFAAT...",
			FileUniqueId: "u1",
			Duration:     5,
			MimeType:     "audio/ogg",
			FileSize:     2997348,
		},
	}
	in := convertInbound("telegram", msg, "[Transcribed voice]: ", nil)
	if in == nil {
		t.Fatal("nil")
	}
	if len(in.Attachments) != 1 || in.Attachments[0].Kind != "voice" {
		t.Errorf("Attachments = %+v", in.Attachments)
	}
	if in.Attachments[0].FileID != "AwACAgUAAyEFAAT..." {
		t.Errorf("FileID = %q", in.Attachments[0].FileID)
	}
}

func TestConvertInbound_ReplyContext(t *testing.T) {
	parent := &gotgbot.Message{
		MessageId: 281,
		From:      &gotgbot.User{Id: 999, Username: "examplebot"},
		Chat:      gotgbot.Chat{Id: -100},
		Text:      "previous message",
	}
	msg := &gotgbot.Message{
		MessageId:      900,
		From:           &gotgbot.User{Id: 42, Username: "alice"},
		Chat:           gotgbot.Chat{Id: -100},
		ReplyToMessage: parent,
		Text:           "reply",
	}
	in := convertInbound("telegram", msg, "", nil)
	if in.ReplyTo == nil {
		t.Fatal("ReplyTo nil")
	}
	if in.ReplyTo.MessageID != 281 {
		t.Errorf("ReplyTo.MessageID=%d", in.ReplyTo.MessageID)
	}
	if in.ReplyTo.User.Username != "examplebot" {
		t.Errorf("ReplyTo.User=%+v", in.ReplyTo.User)
	}
	if in.ReplyTo.Text != "previous message" {
		t.Errorf("ReplyTo.Text=%q", in.ReplyTo.Text)
	}
}

func TestConvertInbound_PhotoPicksHighestResolution(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId: 1,
		From:      &gotgbot.User{Id: 42},
		Chat:      gotgbot.Chat{Id: -100},
		Photo: []gotgbot.PhotoSize{
			{FileId: "small", Width: 100, Height: 100},
			{FileId: "big", Width: 1024, Height: 1024},
			{FileId: "med", Width: 500, Height: 500},
		},
		Caption: "look",
	}
	in := convertInbound("telegram", msg, "", nil)
	if len(in.Attachments) != 1 || in.Attachments[0].Kind != "photo" {
		t.Fatalf("Attachments=%+v", in.Attachments)
	}
	if in.Attachments[0].FileID != "big" {
		t.Errorf("expected highest-res FileID=big, got %q", in.Attachments[0].FileID)
	}
	if in.Text != "look" {
		t.Errorf("Caption should populate Text, got %q", in.Text)
	}
}

func TestConvertInbound_ServiceMessageDropped(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId:         5,
		Chat:              gotgbot.Chat{Id: -100},
		ForumTopicCreated: &gotgbot.ForumTopicCreated{Name: "new topic", IconColor: 0},
	}
	if in := convertInbound("telegram", msg, "", nil); in != nil {
		t.Errorf("expected nil for forum_topic_created service message, got %+v", in)
	}
}

func TestConvertInbound_NilMessageReturnsNil(t *testing.T) {
	if in := convertInbound("telegram", nil, "", nil); in != nil {
		t.Errorf("expected nil, got %+v", in)
	}
}

func TestConvertInbound_RichMessage(t *testing.T) {
	msg := &gotgbot.Message{
		MessageId: 5,
		From:      &gotgbot.User{Id: 42, Username: "alice"},
		Chat:      gotgbot.Chat{Id: -100},
		Date:      1715151931,
		// No Text — the body is in rich_message (captured separately by poll.go).
	}
	rich := json.RawMessage(`{"blocks":[{"type":"heading","size":1,"text":"Hi"},{"type":"paragraph","text":"there"}]}`)
	in := convertInbound("telegram", msg, "", rich)
	if in == nil {
		t.Fatal("nil")
	}
	if in.Text != "# Hi\n\nthere" {
		t.Errorf("Text=%q", in.Text)
	}
}

func TestConvertInbound_RichMessageWithMedia(t *testing.T) {
	msg := &gotgbot.Message{MessageId: 6, From: &gotgbot.User{Id: 1}, Chat: gotgbot.Chat{Id: -100}}
	rich := json.RawMessage(`{"blocks":[{"type":"photo","photo":[{"file_id":"pid","file_size":3,"width":9,"height":9}],"caption":{"text":"pic"}}]}`)
	in := convertInbound("telegram", msg, "", rich)
	if in.Text != "[photo: pic]" {
		t.Errorf("Text=%q", in.Text)
	}
	if len(in.Attachments) != 1 || in.Attachments[0].FileID != "pid" {
		t.Fatalf("Attachments=%+v", in.Attachments)
	}
}

func TestConvertInbound_NoRichRawUsesPlainText(t *testing.T) {
	msg := &gotgbot.Message{MessageId: 7, From: &gotgbot.User{Id: 1}, Chat: gotgbot.Chat{Id: -100}, Text: "plain"}
	in := convertInbound("telegram", msg, "", nil) // toggle-off / non-rich path
	if in.Text != "plain" {
		t.Errorf("Text=%q", in.Text)
	}
}

func TestConvertInbound_RichDecodeFailFallsBackToMarker(t *testing.T) {
	msg := &gotgbot.Message{MessageId: 8, From: &gotgbot.User{Id: 1}, Chat: gotgbot.Chat{Id: -100}}
	in := convertInbound("telegram", msg, "", json.RawMessage(`{bad`))
	if in.Text != "[rich message]" {
		t.Errorf("Text=%q", in.Text)
	}
}

func TestConvertInbound_CapturesMediaGroupAndForwardOrigins(t *testing.T) {
	tests := []struct {
		name   string
		origin gotgbot.MessageOrigin
		want   *c3types.ForwardOrigin
	}{
		{
			name: "user full name",
			origin: gotgbot.MessageOriginUser{SenderUser: gotgbot.User{
				FirstName: "Alice", LastName: "Example", Username: "alice",
			}},
			want: &c3types.ForwardOrigin{Kind: "user", Name: "Alice Example"},
		},
		{
			name:   "user username fallback",
			origin: gotgbot.MessageOriginUser{SenderUser: gotgbot.User{Username: "fallback"}},
			want:   &c3types.ForwardOrigin{Kind: "user", Name: "fallback"},
		},
		{
			name:   "hidden user",
			origin: gotgbot.MessageOriginHiddenUser{SenderUserName: "Hidden Sender"},
			want:   &c3types.ForwardOrigin{Kind: "hidden_user", Name: "Hidden Sender"},
		},
		{
			name:   "chat",
			origin: gotgbot.MessageOriginChat{SenderChat: gotgbot.Chat{Title: "Source Group"}},
			want:   &c3types.ForwardOrigin{Kind: "chat", Name: "Source Group"},
		},
		{
			name:   "channel",
			origin: gotgbot.MessageOriginChannel{Chat: gotgbot.Chat{Title: "Source Channel"}},
			want:   &c3types.ForwardOrigin{Kind: "channel", Name: "Source Channel"},
		},
		{name: "absent"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			msg := &gotgbot.Message{
				MessageId: 12, From: &gotgbot.User{Id: 42}, Chat: gotgbot.Chat{Id: -100},
				Text: "forwarded", MediaGroupId: "album-7", ForwardOrigin: test.origin,
			}
			in := convertInbound("telegram", msg, "", nil)
			if in.MediaGroupID != "album-7" {
				t.Fatalf("MediaGroupID = %q, want album-7", in.MediaGroupID)
			}
			if !reflect.DeepEqual(in.ForwardOrigin, test.want) {
				t.Fatalf("ForwardOrigin = %+v, want %+v", in.ForwardOrigin, test.want)
			}
		})
	}
}

// A message without text or a file still says something. The updates are decoded
// from Telegram's JSON, as the poll loop does.
func TestDispatchMessage_ContentWithoutText(t *testing.T) {
	for name, tc := range map[string]struct {
		fields string
		want   string // "" = not passed on
		edited bool
	}{
		"location":      {fields: `"location":{"latitude":12.9716,"longitude":-80.25}`, want: "[location] 12.971600, -80.250000"},
		"live location": {fields: `"location":{"latitude":1,"longitude":2,"live_period":900}`, want: "[live location, as of this message] 1.000000, 2.000000"},
		// Each move of a live location comes as an edit; one message must not wake the agent all day.
		"live location moved": {fields: `"edit_date":1700000100,"location":{"latitude":3,"longitude":4,"live_period":900}`, edited: true},
		"venue": {fields: `"location":{"latitude":1,"longitude":2},"venue":{"location":{"latitude":1,"longitude":2},"title":"Cafe","address":"1 Main St"}`,
			want: "[place] Cafe, 1 Main St: 1.000000, 2.000000"},
		"contact":       {fields: `"contact":{"phone_number":"+15550100","first_name":"Ada","last_name":"L"}`, want: "[contact] Ada L: +15550100"},
		"short contact": {fields: `"contact":{"phone_number":"+15550100","first_name":"Ada"}`, want: "[contact] Ada: +15550100"},
		"poll":          {fields: `"poll":{"id":"1","question":"Lunch?","options":[{"text":"Rice"},{"text":"Soup"}],"type":"regular"}`, want: "[poll] Lunch?\n- Rice\n- Soup"},
		"checklist": {fields: `"checklist":{"title":"Trip","tasks":[{"id":1,"text":"Pack"},{"id":2,"text":"Book","completion_date":1700000000}]}`,
			want: "[checklist] Trip\n- Pack\n- Book (done)"},
		"dice": {fields: `"dice":{"emoji":"🎲","value":4}`, want: "[dice] 🎲 4"},
		"text": {fields: `"text":"hi"`, want: "hi"},

		"pinned":             {fields: `"pinned_message":{"message_id":3,"date":1700000000,"chat":{"id":7,"type":"private"},"text":"old"}`},
		"pinned, old":        {fields: `"pinned_message":{"message_id":3,"date":0,"chat":{"id":7,"type":"private"}}`},
		"video chat began":   {fields: `"video_chat_started":{}`},
		"video chat ended":   {fields: `"video_chat_ended":{"duration":5}`},
		"video chat planned": {fields: `"video_chat_scheduled":{"start_date":1700000000}`},
		"video chat invite":  {fields: `"video_chat_participants_invited":{"users":[]}`},
		"timer":              {fields: `"message_auto_delete_timer_changed":{"message_auto_delete_time":60}`},
		"background":         {fields: `"chat_background_set":{"type":{"type":"chat_theme","theme_name":"x"}}`},
		"boost":              {fields: `"boost_added":{"boost_count":1}`},
		"write access":       {fields: `"write_access_allowed":{}`},
		"group made":         {fields: `"group_chat_created":true`},
		"group moved":        {fields: `"migrate_to_chat_id":-1001`},
	} {
		t.Run(name, func(t *testing.T) {
			h := &fakeHost{decision: channel.GateInboundAllow}
			c := makeChannel(h)
			c.offTrk = newOffsetTracker(0)
			c.offTrk.Register(5)
			c.msgToUpdate = map[seamKey][]int64{}
			var msg gotgbot.Message
			if err := json.Unmarshal([]byte(`{"message_id":9,"date":1700000000,"from":{"id":7},"chat":{"id":7,"type":"private"},`+tc.fields+`}`), &msg); err != nil {
				t.Fatal(err)
			}
			c.dispatchMessage(5, &msg, tc.edited, nil)
			if tc.want == "" {
				if h.emitCount() != 0 || c.offTrk.Committed() != 5 {
					t.Fatalf("emitted %d, offset %d; want nothing passed on and the update done", h.emitCount(), c.offTrk.Committed())
				}
				return
			}
			if h.emitCount() != 1 || h.emitted[0].Text != tc.want {
				t.Fatalf("emitted %d with %+v, want text %q", h.emitCount(), h.emitted, tc.want)
			}
		})
	}
}
