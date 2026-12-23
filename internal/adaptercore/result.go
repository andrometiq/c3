package adaptercore

import (
	"encoding/json"
	"errors"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TextResult is a tool answer of one text.
func TextResult(text string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}

// ErrorResult is a failed tool call; msg tells the agent why. It is not a
// protocol error, which the model may never see: this it can read and act on.
func ErrorResult(msg string) *mcp.CallToolResult {
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: msg}},
	}
}

// ErrNoAnswer is the GetError of a failed call that the broker may have carried
// out: it was sent, and nothing says what became of it.
var ErrNoAnswer = errors.New("the broker didn't answer")

func (s *Session) noAnswer(msg string) *mcp.CallToolResult {
	result := s.ToolError(msg)
	result.SetError(ErrNoAnswer) // the text stays
	return result
}

// resultFromMap converts a broker-returned result map into a CallToolResult. The
// broker always returns the standard MCP shape
// `{"content":[{"type":"text","text":…}]}` (internal/broker/dispatch.go mcpText),
// never a top-level "text" key, so each content element becomes an SDK text
// block. The JSON dump is only for a result without usable "content".
func resultFromMap(result map[string]any) *mcp.CallToolResult {
	if result == nil {
		return TextResult("")
	}
	if contentRaw, ok := result["content"]; ok {
		if items, ok := contentRaw.([]any); ok {
			var blocks []mcp.Content
			for _, item := range items {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				text, _ := m["text"].(string)
				blocks = append(blocks, &mcp.TextContent{Text: text})
			}
			if len(blocks) > 0 {
				return &mcp.CallToolResult{Content: blocks}
			}
		}
	}
	enc, err := json.Marshal(result)
	if err != nil {
		return ErrorResult("marshal result: " + err.Error())
	}
	return TextResult(string(enc))
}
