package broker

import (
	"testing"
	"time"
)

// A fetch asks for the holder while it keeps the claims steady. A claim that waits
// at that moment must not stop both for ever.
func TestAskingForAHolderDuringConfirmedWork(t *testing.T) {
	r := NewRoutes()
	key := RouteKey{Channel: "telegram", ChatID: -100}
	stub := &Stub{ConnID: 1}
	r.Claim(key, stub)
	stub.AddRoute(key)
	stub.MarkRouteConfirmed(key)
	done := make(chan bool, 2)
	go func() {
		r.withConfirmedHolder(key, stub, func() {
			go func() {
				r.ForceReleaseKey(key)
				done <- true
			}()
			time.Sleep(50 * time.Millisecond) // the release waits by now
			if holder, held := r.Holder(key); !held || holder != stub {
				t.Error("the holder changed under the work")
			}
		})
		done <- true
	}()
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("both wait for ever")
		}
	}
	if _, held := r.Holder(key); held {
		t.Fatal("the release didn't happen")
	}
}
