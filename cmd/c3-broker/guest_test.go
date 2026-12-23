package main

import (
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
)

func TestParseGuest(t *testing.T) {
	for _, c := range []struct {
		args []string
		want ipc.GuestReq
	}{
		{[]string{"add", "Mary", "Ann"}, ipc.GuestReq{Action: "add", Name: "Mary Ann"}},
		{[]string{"list"}, ipc.GuestReq{Action: "list"}},
		{[]string{"remove", "-100"}, ipc.GuestReq{Action: "remove", Name: "-100"}},
	} {
		if got, err := parseGuest(c.args); err != nil || got != c.want {
			t.Errorf("%q: %+v, %v", c.args, got, err)
		}
	}
	for _, args := range [][]string{nil, {"add"}, {"remove"}, {"list", "x"}, {"board", "x"}} {
		if _, err := parseGuest(args); err == nil {
			t.Errorf("%q was taken", args)
		}
	}
}
