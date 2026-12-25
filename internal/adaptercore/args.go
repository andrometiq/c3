package adaptercore

import (
	"encoding/json"
	"strings"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mcptools"
)

// DecodeArgs decodes a tool call's arguments. Absent and null arguments are an
// empty map, never nil.
func DecodeArgs(raw json.RawMessage) (map[string]any, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return map[string]any{}, nil
	}
	var args map[string]any
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, err
	}
	if args == nil {
		args = map[string]any{}
	}
	return args, nil
}

// ParseAttachArgs reads the attach tool's arguments; cwd is the session's folder.
func ParseAttachArgs(args map[string]any, cwd string) ipc.AttachReq {
	req := ipc.AttachReq{Op: ipc.OpAttach, CWD: cwd}
	req.Expr, _ = args["expr"].(string)
	req.Target, _ = args["target"].(string)
	req.Name, _ = args["name"].(string)
	req.Group, _ = args["group"].(string)
	req.Create = argBool(args, "create")
	req.Steal = argBool(args, "steal")
	req.Add = argBool(args, "add")
	req.PolicyRejected = argBool(args, "policy_rejected")
	switch id := args["topic_id"].(type) {
	case float64:
		topicID := int64(id)
		req.TopicID = &topicID
	case int64:
		req.TopicID = &id
	}
	return req
}

// ParseFetchArgs reads the fetch_queue tool's arguments. A fetch takes what it brings unless told not to.
func ParseFetchArgs(args map[string]any) ipc.FetchQueueReq {
	fq := ipc.FetchQueueReq{Ack: true}
	fq.Channel, _ = args["channel"].(string)
	if ack, ok := args["ack"].(bool); ok {
		fq.Ack = ack
	}
	fq.Limit, fq.All = mcptools.ParseFetchLimit(args["limit"])
	return fq
}

// IsBareAttachReq reports whether an attach request names no target (no Expr,
// Target, Name, TopicID or Create). A bare attach is answered from the session's
// own identity: its own topic, or a picker.
func IsBareAttachReq(req ipc.AttachReq) bool {
	return req.Expr == "" && req.Target == "" && req.Name == "" && req.TopicID == nil && !req.Create
}

// RememberedIdentityReq builds the AttachReq to remember for a route that
// resolved to a concrete identity on channelName, addressing a topic by its stable id + group
// (NOT by name + group). A name+non-default-group replay can't re-claim across
// groups: attachByName's step-1 searches only the default group, and its
// otherGroupHits step excludes same-group hits — so a default-group-name replay
// with a non-default group arg discards the create proposal and the claim is
// silently dropped; and a registry-missing topic synthesizes an unreplayable
// "topic-N" name. attachByTopicID(topic_id, group) validates against the group's
// chat and re-claims cleanly across groups. chatID is an OPTIONAL cross-check
// (ipc.AttachReq.ChatID): a replay whose group resolves to a DIFFERENT chat than
// the topic lived in is refused instead of binding a same-id thread in the wrong
// chat.
func RememberedIdentityReq(cwd, channelName string, chatID int64, topicID *int64, group string) ipc.AttachReq {
	req := ipc.AttachReq{Op: ipc.OpAttach, CWD: cwd, Channel: channelName}
	if channelName == "web" {
		return req // The web chat has no topic either, but is no DM: its channel names it.
	}
	if topicID == nil {
		req.Target = "dm" // DM has no topic; replay by target, not by a "dm" name.
		return req
	}
	tid := *topicID
	req.TopicID = &tid
	req.Group = group
	req.ChatID = chatID
	return req
}

// ResolvedAttachReq picks the request to remember for reconnect replay. An
// explicit request is remembered verbatim. A BARE request that resolved to a
// real route is remembered as the resolved identity, so that a replay landing on
// a fresh broker (which knows nothing of this session) re-binds the same topic
// explicitly instead of getting a picker and dropping the claim. This also stops
// a later idempotent bare OK from replacing a remembered explicit request with a
// bare one.
func ResolvedAttachReq(req ipc.AttachReq, attached ipc.AttachedMsg) ipc.AttachReq {
	if !IsBareAttachReq(req) {
		return req
	}
	return RememberedIdentityReq(req.CWD, attached.Channel, attached.ChatID, attached.TopicID, attached.Group)
}

func argStringList(v any) []string {
	list, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]string, 0, len(list))
	for _, it := range list {
		if s, ok := it.(string); ok && strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}

func argString(args map[string]any, key string) string {
	s, _ := args[key].(string)
	return s
}

func argBool(args map[string]any, key string) bool {
	b, _ := args[key].(bool)
	return b
}
