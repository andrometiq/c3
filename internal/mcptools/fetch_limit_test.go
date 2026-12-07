package mcptools

import "testing"

func TestParseFetchLimit(t *testing.T) {
	cases := []struct {
		in        any
		wantLimit int
		wantAll   bool
	}{
		{nil, 3, false},
		{"all", 0, true},
		{"ALL", 0, true},
		{"5", 5, false},
		{" 12 ", 12, false},
		{"0", 1, false},
		{"-5", 1, false},
		{"999", 50, false},
		{"bogus", 3, false},
		{float64(7), 7, false},
		{float64(0), 3, false},
		{float64(-1), 3, false},
		{float64(200), 50, false},
	}
	for _, tc := range cases {
		gotLimit, gotAll := ParseFetchLimit(tc.in)
		if gotLimit != tc.wantLimit || gotAll != tc.wantAll {
			t.Errorf("ParseFetchLimit(%#v) = (%d, %v), want (%d, %v)", tc.in, gotLimit, gotAll, tc.wantLimit, tc.wantAll)
		}
	}
}
