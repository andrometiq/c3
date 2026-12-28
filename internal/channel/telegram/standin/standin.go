// Package standin plays Telegram for checks that run a whole C3 with no account.
package standin

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// PrivateTopic is the first topic of the owner's private chat; lower numbers are the group's.
const PrivateTopic = 100

// Bot is as much of Telegram's Bot API as the live checks need: one group with topics, and its owner's private chat.
type Bot struct {
	Address string // for api_base_url
	chat    int64
	owner   int64
	log     *json.Encoder

	mu      sync.Mutex
	updates []map[string]any
	last    int // id given to a message or an update
	sent    map[int64][]map[string]string
	file    string // what the last file sent holds
	menu    []any  // the commands
	typed   map[int64]int
	lists   map[int64][]string // of what the agent does, by message: each text that it had
	listed  map[int64][]int64  // the numbers of these messages, by topic
}

// Start serves on loopback until ctx ends, and writes every call down in a file.
func Start(ctx context.Context, logPath string, chat, owner int64) (*Bot, error) {
	log, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	b := &Bot{chat: chat, owner: owner, Address: "http://" + listener.Addr().String(), log: json.NewEncoder(log), sent: map[int64][]map[string]string{}, typed: map[int64]int{}, lists: map[int64][]string{}, listed: map[int64][]int64{}}
	server := &http.Server{Handler: b}
	context.AfterFunc(ctx, func() { _ = server.Close(); _ = log.Close() })
	go func() { _ = server.Serve(listener) }()
	return b, nil
}

func (b *Bot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fields, raw := map[string]string{}, map[string]any{}
	if strings.Contains(r.Header.Get("Content-Type"), "json") {
		_ = json.NewDecoder(r.Body).Decode(&raw)
		for name, value := range raw {
			fields[name] = fmt.Sprint(value)
		}
	} else {
		_ = r.ParseMultipartForm(1 << 20)
		for name, values := range r.Form {
			fields[name] = values[0]
		}
		if r.MultipartForm != nil && r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:] == "sendDocument" { // a file shows as text
			for _, files := range r.MultipartForm.File {
				if file, err := files[0].Open(); err == nil {
					content, _ := io.ReadAll(file)
					fields["text"] = "file " + files[0].Filename + ": " + string(content)
				}
			}
		}
	}
	var rich struct{ Markdown, HTML string }
	if json.Unmarshal([]byte(fields["rich_message"]), &rich) == nil { // like a list, it comes as text
		fields["text"] = cmp.Or(rich.Markdown, rich.HTML)
	}
	method := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	if method == "getUpdates" {
		time.Sleep(100 * time.Millisecond)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if strings.HasPrefix(r.URL.Path, "/file/") {
		_, _ = w.Write([]byte(b.file))
		return
	}
	var result any = true
	switch {
	case method == "getUpdates":
		offset, _ := strconv.Atoi(fields["offset"])
		b.updates = slices.DeleteFunc(b.updates, func(update map[string]any) bool { return update["update_id"].(int) < offset })
		result = append([]map[string]any{}, b.updates...)
	case method == "getMe":
		result = map[string]any{"id": 1000, "is_bot": true, "first_name": "check", "username": "check_bot", "has_topics_enabled": true}
	case method == "setMyCommands":
		_ = json.Unmarshal([]byte(fields["commands"]), &b.menu) // gotgbot sends lists as text
	case method == "getMyCommands":
		result = append([]any{}, b.menu...)
	case method == "createForumTopic": // only the first is asked for
		result = map[string]any{"message_thread_id": PrivateTopic + 1, "name": fields["name"], "icon_color": 0}
	case method == "getFile":
		result = map[string]any{"file_id": fields["file_id"], "file_unique_id": fields["file_id"], "file_size": len(b.file), "file_path": "documents/file"}
	case method == "sendChatAction":
		topic, _ := strconv.ParseInt(fields["message_thread_id"], 10, 64)
		b.typed[topic]++
	case method == "deleteMessage":
		id, _ := strconv.ParseInt(fields["message_id"], 10, 64)
		if texts := b.lists[id]; texts != nil {
			b.lists[id] = append(texts, "")
		}
		for topic, msgs := range b.sent {
			b.sent[topic] = slices.DeleteFunc(msgs, func(m map[string]string) bool { return m["id"] == fields["message_id"] })
		}
	case fields["disable_notification"] == "true" && rich.HTML != "": // lists of what the agent does
		id, _ := strconv.ParseInt(fields["message_id"], 10, 64)
		topic, _ := strconv.ParseInt(fields["message_thread_id"], 10, 64)
		if id == 0 {
			b.last++
			id = int64(b.last)
			b.listed[topic] = append(b.listed[topic], id)
		}
		b.lists[id] = append(b.lists[id], rich.HTML)
		result = b.message(topic, int(id))
	case strings.HasPrefix(method, "send"):
		b.last++
		topic, _ := strconv.ParseInt(fields["message_thread_id"], 10, 64)
		b.sent[topic] = append(b.sent[topic], fields)
		result = b.message(topic, b.last)
		fields["id"] = strconv.Itoa(b.last)
	case strings.HasPrefix(method, "edit"):
		id, _ := strconv.Atoi(fields["message_id"])
		result = b.message(0, id)
		for _, topic := range b.sent {
			for _, sent := range topic {
				if sent["id"] == fields["message_id"] {
					if fields["text"] != "" {
						sent["text"] = fields["text"]
					}
					sent["reply_markup"] = fields["reply_markup"]
				}
			}
		}
	}
	if method != "getUpdates" {
		_ = b.log.Encode(map[string]any{"at": time.Now(), "method": method, "fields": fields})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
}

func (b *Bot) message(topic int64, id int) map[string]any {
	chat := map[string]any{"id": b.chat, "type": "supergroup", "title": "lab", "is_forum": true}
	if topic >= PrivateTopic {
		chat = map[string]any{"id": b.owner, "type": "private", "first_name": "Owner"}
	}
	return map[string]any{"message_id": id, "date": time.Now().Unix(), "message_thread_id": topic, "is_topic_message": true, "chat": chat}
}

// Texts are what a topic got, without the broker's own lines about a session.
func (b *Bot) Texts(topic int64) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	texts := []string{}
	for _, fields := range b.sent[topic] {
		if text := cmp.Or(fields["text"], fields["caption"]); !strings.HasPrefix(text, "📨 Held") && !strings.HasPrefix(text, "🔄 Resumed") {
			texts = append(texts, text)
		}
	}
	return texts
}

// Lists are the messages about what the agent does in a topic, each with every text that it had, and "" once it is deleted.
func (b *Bot) Lists(topic int64) (lists [][]string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, id := range b.listed[topic] {
		lists = append(lists, slices.Clone(b.lists[id]))
	}
	return lists
}

// HasCommand says whether the bot's menu offers a command.
func (b *Bot) HasCommand(name string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.ContainsFunc(b.menu, func(command any) bool { return command.(map[string]any)["command"] == name })
}

// Says has the owner write to a topic.
func (b *Bot) Says(topic int64, text string) { b.Sends(topic, text, "", "") }

// Sends has the owner write to a topic, with a file if it has a name.
func (b *Bot) Sends(topic int64, text, file, content string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.last++
	message := b.message(topic, b.last)
	message["from"] = map[string]any{"id": b.owner, "first_name": "Owner"}
	message["text"] = text
	if file != "" {
		delete(message, "text")
		b.file, message["caption"] = content, text
		message["document"] = map[string]any{"file_id": file, "file_unique_id": file, "file_name": file, "mime_type": "text/plain", "file_size": len(content)}
	}
	b.updates = append(b.updates, map[string]any{"update_id": b.last, "message": message})
}

// Typed counts how often typing was shown in a topic.
func (b *Bot) Typed(topic int64) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.typed[topic]
}

// Shows says whether a button in a topic holds a word.
func (b *Bot) Shows(topic int64, label string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, _, isThere := b.button(topic, label)
	return isThere
}

// Taps has the owner tap the last button in a topic whose label holds a word.
func (b *Bot) Taps(topic int64, label string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	message, data, isThere := b.button(topic, label)
	if !isThere {
		return fmt.Errorf("no button in topic %d says %q", topic, label)
	}
	b.last++
	b.updates = append(b.updates, map[string]any{"update_id": b.last, "callback_query": map[string]any{"id": strconv.Itoa(b.last), "chat_instance": "1", "data": data,
		"from": map[string]any{"id": b.owner, "first_name": "Owner"}, "message": b.message(topic, message)}})
	return nil
}

func (b *Bot) button(topic int64, label string) (message int, data string, isThere bool) {
	for _, sent := range slices.Backward(b.sent[topic]) {
		var keyboard struct {
			Rows [][]struct {
				Text string `json:"text"`
				Data string `json:"callback_data"`
			} `json:"inline_keyboard"`
		}
		_ = json.Unmarshal([]byte(sent["reply_markup"]), &keyboard) // most messages have none
		for _, row := range keyboard.Rows {
			for _, button := range row {
				if strings.Contains(button.Text, label) {
					message, _ = strconv.Atoi(sent["id"])
					return message, button.Data, true
				}
			}
		}
	}
	return 0, "", false
}
