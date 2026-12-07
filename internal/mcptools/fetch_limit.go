package mcptools

import (
	"strconv"
	"strings"
)

// ParseFetchLimit normalizes the fetch_queue `limit` tool argument into
// (limit, all). The caller may pass "all" (case-insensitive), a JSON number
// (float64), or a numeric string such as "5" (some MCP clients serialize
// integer arguments as strings). A parseable numeric value is honored and
// clamped to [1, 50]; anything unparseable or absent yields the spec default
// of 3. It NEVER returns a negative limit — the broker worker treats n < 0 as
// the consume-all sentinel.
func ParseFetchLimit(v any) (limit int, all bool) {
	switch t := v.(type) {
	case string:
		if strings.EqualFold(t, "all") {
			return 0, true
		}
		if n, err := strconv.Atoi(strings.TrimSpace(t)); err == nil {
			if n < 1 {
				n = 1
			}
			if n > 50 {
				n = 50
			}
			return n, false
		}
	case float64:
		limit = int(t)
	}
	if limit <= 0 {
		limit = 3
	}
	if limit > 50 {
		limit = 50
	}
	return limit, false
}
