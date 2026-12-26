package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
)

// setUpCodex gives the real Codex a home of its own and a stand-in for its model, so that it needs no login.
// It has C3's direct adapter in its settings too.
func (l *lab) setUpCodex() error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := &http.Server{Handler: http.HandlerFunc(actAsModel)}
	context.AfterFunc(l.ctx, func() { _ = server.Close() })
	go func() { _ = server.Serve(listener) }()
	config := fmt.Sprintf(`model = "stand-in"
model_provider = "check"
[model_providers.check]
name = "check"
base_url = "http://%s/v1"
wire_api = "responses"
requires_openai_auth = false
[mcp_servers.c3_codex]
command = "%s"
`, listener.Addr(), l.path("bin", "c3-codex-adapter"))
	return os.WriteFile(l.path("codex", "config.toml"), []byte(config), 0o600)
}

type modelInput struct {
	Role    string
	Content []struct{ Text string }
	Output  any
}

type modelTool struct {
	Name  string
	Tools []modelTool
}

// actAsModel is a model that knows three things: "CALL <words>" makes it call C3's reply with those words, after "ON telegram" with that as the channel, and asked
// "Which word?" it answers with the one that it was told before to remember. After "SAY " it says what stands before " END",
// with a new line for each " / ".
func actAsModel(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"stand-in","object":"model"}],"models":[]}`))
		return
	}
	var request struct {
		Input []json.RawMessage
		Tools []modelTool
	}
	_ = json.NewDecoder(r.Body).Decode(&request)
	var last modelInput
	if len(request.Input) > 0 {
		_ = json.Unmarshal(request.Input[len(request.Input)-1], &last)
	}
	words, answer := "", fmt.Sprint("the tool said: ", last.Output)
	for _, part := range last.Content {
		if strings.Contains(part.Text, "APPROVAL REQUEST START") { // Codex has a model review some calls
			words, answer = "", `{"outcome":"allow"}`
			break
		}
		if strings.Contains(part.Text, "Which word?") {
			answer = "none"
			for _, input := range request.Input {
				if _, word, isThere := strings.Cut(string(input), "Remember the word "); isThere {
					answer, _, _ = strings.Cut(word, ".")
				}
			}
		}
		if _, after, isSaid := strings.Cut(part.Text, "SAY "); isSaid && last.Role == "user" {
			after, _, _ = strings.Cut(after, " END")
			answer = strings.ReplaceAll(after, " / ", "\n")
		}
		if _, after, isCall := strings.Cut(part.Text, "CALL "); isCall && last.Role == "user" {
			words, _, _ = strings.Cut(after, "\n")
		}
	}
	id := fmt.Sprint(len(request.Input)) // grows with the conversation
	item := map[string]any{"type": "message", "role": "assistant", "id": "msg_" + id, "content": []any{map[string]string{"type": "output_text", "text": answer}}}
	if words != "" {
		reply := map[string]string{"text": words}
		if named, isNamed := strings.CutPrefix(words, "ON telegram "); isNamed {
			reply = map[string]string{"text": named, "channel": "telegram"}
		}
		arguments, _ := json.Marshal(reply)
		item = map[string]any{"type": "function_call", "id": "fc_" + id, "call_id": "call_" + id, "arguments": string(arguments)}
		for _, group := range append(request.Tools, modelTool{Tools: request.Tools}) {
			for _, tool := range group.Tools {
				if strings.HasSuffix(tool.Name, "reply") {
					item["name"] = tool.Name
					if group.Name != "" {
						item["namespace"] = group.Name
					}
				}
			}
		}
	}
	w.Header().Set("Content-Type", "text/event-stream")
	usage := map[string]int{"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}
	for _, event := range []map[string]any{
		{"type": "response.created", "response": map[string]any{"id": "resp_" + id}},
		{"type": "response.output_item.done", "output_index": 0, "item": item},
		{"type": "response.completed", "response": map[string]any{"id": "resp_" + id, "usage": usage}},
	} {
		data, _ := json.Marshal(event)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event["type"], data)
	}
}
