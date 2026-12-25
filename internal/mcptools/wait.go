package mcptools

import (
	"errors"
	"time"
)

// RouteResultTimeout bounds additive state-change operations that an older
// protocol-v1 broker may not understand. Those brokers answer unknown ops with
// OpError today, but the timeout also covers older builds that stay silent.
const RouteResultTimeout = 30 * time.Second

// ErrRouteResultTimeout is surfaced verbatim as the MCP tool error when a
// broker never answers set_output_route or targeted release.
var ErrRouteResultTimeout = errors.New("broker did not answer; it may predate set_output_route/release_result — update the broker")
