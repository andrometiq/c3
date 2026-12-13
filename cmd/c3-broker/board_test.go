package main

import (
	"strings"
	"testing"
)

func TestRunBoardUsageValidation(t *testing.T) {
	cases := []struct {
		args    []string
		wantErr string
	}{
		{nil, "usage: c3-broker board"},
		{[]string{"bogus"}, "unknown board subcommand"},
		{[]string{"share"}, "usage: c3-broker board share"},
		{[]string{"share", "demo", "--ttl", "notaduration"}, "invalid --ttl"},
		{[]string{"share", "demo", "--ttl", "500ms"}, "--ttl must be at least 1s"},
		{[]string{"shares"}, "usage: c3-broker board shares"},
		{[]string{"revoke", "demo"}, "usage: c3-broker board revoke"},
	}
	for _, tc := range cases {
		err := runBoard(tc.args)
		if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
			t.Errorf("runBoard(%v) = %v, want substring %q", tc.args, err, tc.wantErr)
		}
	}
}
