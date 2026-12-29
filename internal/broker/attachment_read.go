package broker

import (
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/ipc"
)

// maxStubAttachments bounds the attachments remembered per connection; the
// oldest is dropped first.
const maxStubAttachments = 512

// t3Threads is the family (sessionFamily) of T3's stubs, whose session id is the thread's.
const t3Threads = "t3#thread"

// stubAttachment is one recorded download: the conversation it was returned
// to (the stub's stable session id then) and the resolved path.
type stubAttachment struct {
	sessionID string
	path      string
}

// rememberAttachment records the file a successful download_attachment on
// route returned to stub, for the conversation stub is on now, when it is a
// regular file in that channel's attachment cache (a voice inbox path is not).
// A download before the conversation is known records nothing.
func rememberAttachment(stub *Stub, route RouteKey, result map[string]any) {
	dir, err := channel.AttachmentCacheDir(route.Channel)
	if err != nil {
		return
	}
	path, ok := channel.ResolveAttachment(dir, mcpTextOf(result))
	sessionID := stub.StableSessionIDValue()
	if !ok || sessionID == "" {
		return
	}
	key := stubAttachment{sessionID: sessionID, path: path}
	stub.stubMu.Lock()
	defer stub.stubMu.Unlock()
	if _, isKnown := stub.attachments[key]; isKnown {
		return
	}
	if stub.attachments == nil {
		stub.attachments = map[stubAttachment]string{}
	}
	stub.attachments[key] = route.Channel
	stub.attachmentOrder = append(stub.attachmentOrder, key)
	if len(stub.attachmentOrder) > maxStubAttachments {
		delete(stub.attachments, stub.attachmentOrder[0])
		stub.attachmentOrder = stub.attachmentOrder[1:]
	}
}

func isAttachmentReadTool(cli, toolName string) bool {
	switch cli {
	case "agy":
		return toolName == "read_file"
	default:
		return toolName == "Read"
	}
}

// isSessionAttachment reports whether req is a Read (or agy read_file) of a file
// download_attachment returned to the same conversation on its session's one
// live adapter, so a /clear or a /resume of another conversation on that
// connection does not inherit it, and switching back restores it. The hook's
// path counts only when that record holds it and it still resolves, to itself,
// to a regular file in the recorded channel's attachment cache.
//
// In T3 the thread's stub fetched the file, so the record is there, under the
// thread's id; without C3's T3 adapter the plugin's own did, under the session's. A project's settings can give its hooks another thread's id, but
// then the agent still has to know that id and the file's exact path, and gets no
// more than what C3 fetched from a chat.
func (b *Broker) isSessionAttachment(req ipc.GrantCheckReq) bool {
	if req.AttachmentPath == "" || !isAttachmentReadTool(req.CLI, req.ToolName) || req.SessionID == "" {
		return false
	}
	channelName, isKnown := b.fetchedBy(req.CLI, req.SessionID, req.AttachmentPath)
	if !isKnown && (req.CLI == "claude" || req.CLI == "agy") && req.T3Thread != "" {
		channelName, isKnown = b.fetchedBy(t3Threads, req.T3Thread, req.AttachmentPath)
	}
	if !isKnown {
		return false
	}
	dir, err := channel.AttachmentCacheDir(channelName)
	if err != nil {
		return false
	}
	path, ok := channel.ResolveAttachment(dir, req.AttachmentPath)
	return ok && path == req.AttachmentPath
}

// fetchedBy returns the channel from which a session's adapter fetched the file at path.
func (b *Broker) fetchedBy(family, sessionID, path string) (channelName string, isKnown bool) {
	stub := b.sessionAdapter(family, sessionID)
	if stub == nil {
		return "", false
	}
	stub.stubMu.Lock()
	defer stub.stubMu.Unlock()
	channelName, isKnown = stub.attachments[stubAttachment{sessionID: sessionID, path: path}]
	return channelName, isKnown
}
