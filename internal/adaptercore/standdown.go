package adaptercore

import (
	"context"
	"log"
	"os"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Andrometiq/c3/internal/buildidentity"
)

const standDownText = "C3's tools come from T3 here, so this server has none."

// StandDown is all that a direct adapter does when hostid.StandsDownForT3 says
// so. It is an MCP server without tools, and not an error, because the agent's
// program would report that one as broken. It returns when the program ends it.
func StandDown() error {
	log.Printf("adapter: pid=%d stands down: C3's tools come from T3", os.Getpid())
	server := mcp.NewServer(&mcp.Implementation{Name: "c3", Version: buildidentity.Current()},
		&mcp.ServerOptions{Instructions: standDownText, Capabilities: &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}})
	return server.Run(context.Background(), &mcp.StdioTransport{})
}
