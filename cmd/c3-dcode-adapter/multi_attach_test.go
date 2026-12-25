package main

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func multiRouteToolRequest(t *testing.T, name string, args map[string]any) *mcp.CallToolRequest {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	return &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: name, Arguments: raw}}
}

func multiRouteResultText(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if result == nil || len(result.Content) == 0 {
		t.Fatalf("empty tool result: %+v", result)
	}
	text, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("tool content type=%T, want *mcp.TextContent", result.Content[0])
	}
	return text.Text
}

func TestMultiRouteToolSchemas(t *testing.T) {
	a := newAdapter()
	srv := a.buildMCPServer()
	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = srv.Run(ctx, serverTransport) }()
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "0"}, nil)
	session, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}

	schemas := map[string]string{}
	descriptions := map[string]string{}
	for _, tool := range list.Tools {
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		schemas[tool.Name] = string(raw)
		descriptions[tool.Name] = tool.Description
	}
	if _, ok := schemas["output"]; !ok {
		t.Fatal("tools/list missing output")
	}
	for tool, property := range map[string]string{
		"attach": "add", "detach": "target", "output": "target",
		"reply": "channel", "react": "channel", "edit_message": "channel",
		"fetch_queue": "channel",
	} {
		schema, ok := schemas[tool]
		if !ok {
			t.Errorf("tools/list missing %s", tool)
			continue
		}
		if !strings.Contains(schema, "\""+property+"\"") {
			t.Errorf("%s schema missing %q: %s", tool, property, schema)
		}
	}
	if !strings.Contains(descriptions["reply"], "whenever it makes the reply easier to read") {
		t.Errorf("reply description lost formatting nudge: %q", descriptions["reply"])
	}
	if _, ok := schemas["send_typing"]; ok {
		t.Fatal("send_typing must remain absent")
	}
}
