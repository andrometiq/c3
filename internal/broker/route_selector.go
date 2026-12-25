package broker

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// orderedHeldRoutes returns the held set with output first and every other
// route in claim order. It is the shared ordering for queue drains and
// keyboard-capability selection.
func orderedHeldRoutes(stub *Stub) []RouteKey {
	if stub == nil {
		return nil
	}
	routes, output := stub.RouteSnapshot()
	if output == nil {
		return routes
	}
	ordered := make([]RouteKey, 0, len(routes))
	ordered = append(ordered, *output)
	for _, route := range routes {
		if route != *output {
			ordered = append(ordered, route)
		}
	}
	return ordered
}

func sameRouteOrder(a, b []RouteKey) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// recordedBoardsNotHeld compares a session's record with the stub's held set.
// isMatch is true when every held route is recorded, every recorded route the
// stub does not hold is a board, and the held output is the recorded output
// unless the recorded output is one of those boards. unheld lists those boards
// in record order. A replay never carries a board (only recovery restores one),
// so a board missing from the held set says nothing about whose routes these
// are; any other difference does.
func recordedBoardsNotHeld(attachment mappings.SessionAttachment, stub *Stub) (unheld []RouteKey, isMatch bool) {
	routes, output := stub.RouteSnapshot()
	if output == nil {
		return nil, false
	}
	held := make(map[RouteKey]bool, len(routes))
	for _, route := range routes {
		held[route] = true
	}
	recorded := make(map[RouteKey]bool)
	for _, ref := range routeRefsFromSessionAttachment(attachment) {
		key := routeKeyFromRef(ref)
		if recorded[key] {
			continue
		}
		recorded[key] = true
		if held[key] {
			continue
		}
		if !isBoardRoute(key) {
			return nil, false
		}
		unheld = append(unheld, key)
	}
	for _, route := range routes {
		if !recorded[route] {
			return nil, false
		}
	}
	storedOutput := routeKeyFromSessionAttachment(attachment)
	if *output != storedOutput && !slices.Contains(unheld, storedOutput) {
		return nil, false
	}
	return unheld, true
}

// resolveHeldRoute is the trust boundary for caller-supplied route selectors.
// A selector may name a held channel, a held Telegram topic or a held board
// (board:<name>, which never matches a topic), or be the route's id
// (ipc.RouteID). Exactly one held route must match; unknown and ambiguous
// values fail closed and never fall back to the output route.
func (b *Broker) resolveHeldRoute(stub *Stub, selector string) (RouteKey, error) {
	selector = strings.TrimSpace(selector)
	if selector == "" {
		return RouteKey{}, fmt.Errorf("route selector is empty")
	}
	if stub == nil {
		return RouteKey{}, fmt.Errorf("route %q is not held by this session", selector)
	}
	var matches []RouteKey
	isBoard := isBoardSelector(selector)
	for _, route := range stub.Routes() {
		matched := strings.EqualFold(route.Channel, selector) || selector == ipc.RouteID(route.Channel, route.ChatID, topicPointer(route))
		if !matched && (route.Channel == "telegram" && !isBoard || isBoardRoute(route)) {
			ref := b.routeRefForKey(route)
			matched = ref.Name != "" && strings.EqualFold(ref.Name, selector)
		}
		if matched {
			matches = append(matches, route)
		}
	}
	if len(matches) == 0 {
		return RouteKey{}, fmt.Errorf("route %q is not held by this session", selector)
	}
	if len(matches) > 1 {
		return RouteKey{}, fmt.Errorf("route selector %q is ambiguous across held routes", selector)
	}
	return matches[0], nil
}

var errOtherChat = errors.New("nothing was sent: this session has another chat now")

// resolveToolRoute validates and removes the dormant `channel` selector before
// channel dispatch. Raw chat_id/topic_id remain in args so the existing
// rejectDestinationOverride gate continues to reject them on presence.
func (b *Broker) resolveToolRoute(stub *Stub, args map[string]any) (RouteKey, map[string]any, error) {
	if stub == nil {
		return RouteKey{}, nil, fmt.Errorf("tool_call before attach: no route claimed")
	}
	value, selected := args["channel"]
	var route RouteKey
	if selected {
		selector, ok := value.(string)
		if !ok {
			return RouteKey{}, nil, fmt.Errorf("channel must be a held-route selector string")
		}
		resolved, err := b.resolveHeldRoute(stub, selector)
		if err != nil {
			return RouteKey{}, nil, err
		}
		route = resolved
	} else {
		output := stub.OutputRoute()
		if output == nil || !stub.HasRoute(*output) {
			return RouteKey{}, nil, fmt.Errorf("tool_call before attach: no route claimed")
		}
		route = *output
	}
	holder, held := b.Routes.Holder(route)
	if !held || holder != stub {
		return RouteKey{}, nil, fmt.Errorf("selected route is no longer held by this session")
	}
	if only, has := args["only_route"]; has && only != ipc.RouteID(route.Channel, route.ChatID, topicPointer(route)) {
		return RouteKey{}, nil, errOtherChat
	}
	forwarded := make(map[string]any, len(args))
	for key, value := range args {
		if key != "channel" && key != "only_route" {
			forwarded[key] = value
		}
	}
	return route, forwarded, nil
}

func (b *Broker) routeRefForKey(key RouteKey) mappings.RouteRef {
	ref := mappings.RouteRef{Channel: key.Channel, ChatID: key.ChatID}
	if key.HasTopic {
		topicID := key.TopicID
		ref.TopicID = &topicID
		if topic, ok := b.Mappings().LookupTopicByID(key.Channel, key.ChatID, key.TopicID); ok {
			ref.Name = topic.Name
			ref.Group = topic.Group
		} else {
			ref.Name = fmt.Sprintf("topic-%d", key.TopicID)
		}
	} else {
		ref.Name = b.nonTopicRouteName(key)
	}
	return ref
}

func routeKeyFromRef(ref mappings.RouteRef) RouteKey {
	return MakeRouteKey(ref.Channel, ref.ChatID, ref.TopicID)
}

func (b *Broker) routeSetRefs(stub *Stub) ([]mappings.RouteRef, *mappings.RouteRef) {
	routes, output := stub.RouteSnapshot()
	refs := make([]mappings.RouteRef, 0, len(routes))
	for _, route := range routes {
		refs = append(refs, b.routeRefForKey(route))
	}
	var outputRef *mappings.RouteRef
	if output != nil {
		ref := b.routeRefForKey(*output)
		outputRef = &ref
	}
	return refs, outputRef
}

func (b *Broker) withRouteSet(stub *Stub, msg ipc.AttachedMsg) ipc.AttachedMsg {
	routes, output := b.routeSetRefs(stub)
	if msg.OK {
		for _, key := range stub.Routes() {
			b.wakeDelivery(key)
		}
	}
	if !stub.negotiated() && msg.OK && stub.RenderRoute().State != ipc.RenderCapable {
		b.notifyRenderRoute(stub)
	}
	if stub.negotiated() && msg.OK {
		key := MakeRouteKey(msg.Channel, msg.ChatID, msg.TopicID)
		route := stub.RenderRouteFor(key)
		msg.DeliveryRoute = &route
	}
	if key := MakeRouteKey(msg.Channel, msg.ChatID, msg.TopicID); msg.OK && b.isGuestChat(key) {
		msg.Notice = b.guestAttachNotice(key)
	} else if msg.OK && key.Channel == "telegram" && b.Mappings().IsGroupAllowed(key.ChatID) && len(b.Mappings().AllowlistOrEmpty().Users) == 0 {
		msg.Notice = noOperatorText
	}
	msg.Routes = routes
	msg.Output = output
	msg.ChannelCaps = b.channelCaps(routes)
	return msg
}

// channelCaps has the capabilities of each channel that routes name.
func (b *Broker) channelCaps(routes []mappings.RouteRef) map[string]*c3types.Capabilities {
	caps := map[string]*c3types.Capabilities{}
	for _, route := range routes {
		if known := b.capsForChannel(route.Channel); known != nil {
			caps[route.Channel] = known
		}
	}
	return caps
}

func (b *Broker) routeLabel(key RouteKey) string {
	ref := b.routeRefForKey(key)
	if isBoardRoute(key) {
		return ref.Name
	}
	if ref.Name == "" || strings.EqualFold(ref.Name, ref.Channel) {
		return ref.Channel
	}
	return ref.Channel + " · " + ref.Name
}
