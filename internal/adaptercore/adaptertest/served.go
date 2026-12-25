package adaptertest

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/adaptercore"
	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
)

// Variant is a state in which an adapter serves something else. Set puts the adapter in it.
type Variant struct {
	Name string
	Set  func()
}

// RunServed compares, byte for byte, what an adapter serves before any tool is called with testdata/served.txt:
// its answer to initialize, its tools, prompts and resources, for each answer to its hello, then for each variant.
// Hosts keep these lists and texts. A new tool of the table changes every adapter's file; UPDATE_SERVED=1 writes it anew.
// heard must be set by then, or the adapter would end its session after the first minute.
func RunServed(t *testing.T, build func() *mcp.Server, ack *ipc.HelloAckMsg, heard *adaptercore.HostHeard, variants ...Variant) {
	t.Helper()
	// Not the channels' own sheets, whose words are free to change.
	telegramCaps := c3types.Capabilities{
		Channel: "telegram", RichText: true, Formats: []string{"**bold**", "a pipe table"}, RichMessages: true, RichTables: true,
		MaxMessageRunes: 5000, MaxCaptionRunes: 900, AutoChunks: true, InlineKeyboards: true, SpokenReplies: true,
		CompressedPhoto: true, OriginalFile: true,
		Polls: true, Reactions: true, ReactionsSingle: true, EditMessages: true,
		Inbound: c3types.InboundCaps{SupportsReplyContext: true, DeliversPollResults: true, DeliversReactions: true, DeliversCallbacks: true},
	}
	webCaps := c3types.Capabilities{Channel: "web", MediaKinds: []c3types.MediaKind{c3types.MediaFile}}
	connected := ipc.HelloAckMsg{Capabilities: &telegramCaps}
	states := []struct {
		name string
		ack  ipc.HelloAckMsg
		set  func()
	}{
		{name: "connected", ack: connected},
		{name: "no capabilities"},
		{name: "no config", ack: ipc.HelloAckMsg{Capabilities: &telegramCaps, NoConfig: true}},
		{name: "web, no mapping", ack: ipc.HelloAckMsg{Capabilities: &webCaps, NoMapping: true}},
	}
	for _, variant := range variants {
		states = append(states, struct {
			name string
			ack  ipc.HelloAckMsg
			set  func()
		}{variant.Name, connected, variant.Set})
	}
	var out strings.Builder
	first := map[string]string{}
	for _, state := range states {
		*ack = state.ack
		if state.set != nil {
			state.set()
		}
		for _, answer := range served(t, build()) {
			if first[answer.method] == "" {
				first[answer.method] = answer.result
			} else if first[answer.method] == answer.result {
				answer.result = "as " + states[0].name
			}
			fmt.Fprintf(&out, "%s: %s\n%s\n", state.name, answer.method, inLines.Replace(answer.result))
		}
	}
	if !heard.Load() {
		t.Error("the adapter didn't notice that its host sent something")
	}
	path := filepath.Join("testdata", "served.txt")
	if os.Getenv("UPDATE_SERVED") == "1" {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(out.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	const renew = "if that is wanted, run this test again with UPDATE_SERVED=1 and look at the file's diff"
	golden, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v; %s", err, renew)
	}
	if out.String() == string(golden) {
		return
	}
	got, want := strings.Split(out.String(), "\n"), strings.Split(string(golden), "\n")
	line := 0
	for line < min(len(got), len(want))-1 && got[line] == want[line] {
		line++
	}
	at := 0
	for at < min(len(got[line]), len(want[line])) && got[line][at] == want[line][at] {
		at++
	}
	from := max(0, at-60)
	t.Fatalf("%s:%d differs at character %d:\nserves …%.200q\nwant   …%.200q\n%s", path, line+1, at+1, got[line][from:], want[line][from:], renew)
}

// inLines breaks a result, which has no line breaks of its own, after each line of a text and between the items of a list.
var inLines = strings.NewReplacer(`\n`, "\\n\n", `},{`, "},\n{")

// ownVersion is an adapter's version in its answer to initialize; a new one is no change of what it serves.
var ownVersion = regexp.MustCompile(`("serverInfo":\{"name":"[^"]*","version":")[0-9.]+`)

type answered struct{ method, result string }

func served(t *testing.T, server *mcp.Server) (answers []answered) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	clientSide, serverSide := mcp.NewInMemoryTransports()
	go func() { _ = server.Run(ctx, serverSide) }()
	conn, err := clientSide.Connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for i, method := range []string{"initialize", "tools/list", "prompts/list", "resources/list"} {
		params := `{}`
		if method == "initialize" {
			params = `{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"0"}}`
		}
		id, err := jsonrpc.MakeID(float64(i + 1))
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.Write(ctx, &jsonrpc.Request{ID: id, Method: method, Params: json.RawMessage(params)}); err != nil {
			t.Fatal(err)
		}
		message, err := conn.Read(ctx)
		response, ok := message.(*jsonrpc.Response)
		if err != nil || !ok || response.ID != id {
			t.Fatalf("%s: %+v, %v", method, message, err)
		}
		result := ownVersion.ReplaceAllString(string(response.Result), "${1}VERSION")
		if response.Error != nil {
			result = response.Error.Error()
		}
		answers = append(answers, answered{method, result})
	}
	return answers
}
