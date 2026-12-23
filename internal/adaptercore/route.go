package adaptercore

import "github.com/Andrometiq/c3/internal/ipc"

// RouteKey identifies a route by value, so it can be compared and used as a map
// key; ipc.RouteRef holds its topic id behind a pointer.
type RouteKey struct {
	Channel  string
	ChatID   int64
	TopicID  int64
	HasTopic bool
}

// RouteKeyFor returns the key of a route; topicID is nil for a chat without topics.
func RouteKeyFor(channel string, chatID int64, topicID *int64) RouteKey {
	key := RouteKey{Channel: channel, ChatID: chatID}
	if topicID != nil {
		key.TopicID = *topicID
		key.HasTopic = true
	}
	return key
}

// CloneRouteRef copies route, its topic id included.
func CloneRouteRef(route ipc.RouteRef) ipc.RouteRef {
	copy := route
	if route.TopicID != nil {
		topicID := *route.TopicID
		copy.TopicID = &topicID
	}
	return copy
}

// CloneRouteRefs copies routes; the result is never nil.
func CloneRouteRefs(routes []ipc.RouteRef) []ipc.RouteRef {
	cloned := make([]ipc.RouteRef, 0, len(routes))
	for _, route := range routes {
		cloned = append(cloned, CloneRouteRef(route))
	}
	return cloned
}
