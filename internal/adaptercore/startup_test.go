package adaptercore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func TestASilentHostEndsTheAdapterAfterAMinute(t *testing.T) {
	for _, isHeard := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var heard HostHeard
			heard.Store(isHeard)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			start := time.Now()
			out := logged(t, func() { heard.CancelIfSilent(ctx, cancel, "Grok") })
			if ended := ctx.Err() != nil; ended == isHeard || time.Since(start) != time.Minute {
				t.Errorf("heard %v: ended %v after %v", isHeard, ended, time.Since(start))
			}
			if !isHeard {
				requireText(t, out, "no MCP frame in 1m0s", "so Grok can respawn")
			}
		})
	}
}

func TestEndedNamesTheReason(t *testing.T) {
	broken := errors.New("broken pipe")
	for _, test := range []struct {
		err, want error
		reason    string
	}{
		{nil, nil, "reason=stdin-eof (clean)"},
		{fmt.Errorf("read: %w", io.EOF), nil, "reason=context-canceled-or-eof"},
		{context.Canceled, nil, "reason=context-canceled-or-eof"},
		{broken, broken, "reason=mcp-error err=broken pipe"},
	} {
		out := logged(t, func() {
			if got := Ended(test.err); got != test.want {
				t.Errorf("Ended(%v) = %v, want %v", test.err, got, test.want)
			}
		})
		requireText(t, out, test.reason)
	}
}
