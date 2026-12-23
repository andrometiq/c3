package broker

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

// takenSession is one side of a steal. Its stable id is the thread, or its name.
type takenSession struct {
	cli, name, thread string
	pid               int
}

func (s takenSession) connect(t *testing.T, b *Broker) *ipc.Conn {
	t.Helper()
	peer, done := peerPair(t, b)
	t.Cleanup(done)
	if err := peer.WriteJSON(ipc.HelloMsg{Op: ipc.OpHello, CLI: s.cli, PID: s.pid, CWD: "/work", Thread: s.thread, ProtocolVersion: ipc.ProtocolVersion}); err != nil {
		t.Fatal(err)
	}
	readOp(t, peer, ipc.OpHelloAck)
	return peer
}

// comeBack does what an adapter does after C3 restarted: it asks for its last
// route again, then names its session.
func (s takenSession) comeBack(t *testing.T, b *Broker, last ipc.AttachReq) (*ipc.Conn, bool) {
	t.Helper()
	peer := s.connect(t, b)
	last.Replay = true
	isBack := attachThread(t, peer, last).OK
	return peer, recoverThread(t, peer, s.name).Recovered || isBack
}

// restartedBroker is the next broker, which knows what b has saved.
func restartedBroker(t *testing.T, b *Broker) *Broker {
	t.Helper()
	raw, err := json.Marshal(b.Mappings())
	if err != nil {
		t.Fatal(err)
	}
	mf := &mappings.MappingsFile{}
	if err := json.Unmarshal(raw, mf); err != nil {
		t.Fatal(err)
	}
	return takenRouteBroker(t, mf)
}

func takenRouteBroker(t *testing.T, mf *mappings.MappingsFile) *Broker {
	t.Helper()
	b := newTestBroker(t, mf)
	t.Cleanup(b.Shutdown)
	registerTestChannel(b, &fakeChannel{})
	registerTestChannel(b, &webFakeChannel{fakeChannel: &fakeChannel{}})
	return b
}

func TestTakenRoute_StaysWithTheOneThatTookItAfterARestart(t *testing.T) {
	topic := RouteKey{Channel: "telegram", ChatID: -100, TopicID: 281, HasTopic: true}
	web := RouteKey{Channel: "web", ChatID: 42}
	attach := ipc.AttachReq{Name: "c3"}
	for name, pair := range map[string][2]takenSession{
		"two processes": {{"claude", "one", "", os.Getpid()}, {"claude", "two", "", os.Getppid()}},
		"two threads":   {{"t3", "one", "one", os.Getpid()}, {"t3", "two", "two", os.Getpid()}},
	} {
		one, two := pair[0], pair[1]
		// setUp has one attach the topic, and the web chat first when it holds both.
		setUp := func(t *testing.T, hasBoth bool) (*Broker, *ipc.Conn) {
			mf := multiMappings()
			mf.AddAllowedUser(42)
			b := takenRouteBroker(t, mf)
			peer := one.connect(t, b)
			recoverThread(t, peer, one.name)
			if hasBoth {
				if got := attachThread(t, peer, ipc.AttachReq{Channel: "web"}); !got.OK {
					t.Fatalf("the web chat was refused: %+v", got)
				}
			}
			if got := attachThread(t, peer, ipc.AttachReq{Name: "c3", Add: hasBoth}); !got.OK {
				t.Fatalf("the topic was refused: %+v", got)
			}
			return b, peer
		}
		steal := func(t *testing.T, b *Broker) {
			t.Helper()
			peer := two.connect(t, b)
			recoverThread(t, peer, two.name)
			if got := attachThread(t, peer, ipc.AttachReq{Name: "c3", Steal: true}); !got.OK {
				t.Fatalf("the steal was refused: %+v", got)
			}
		}

		t.Run(name+"/the topic was all it had", func(t *testing.T) {
			b, _ := setUp(t, false)
			steal(t, b)
			b = restartedBroker(t, b)
			if _, isBack := one.comeBack(t, b, attach); isBack {
				t.Fatal("it was first, and has the topic again")
			}
			if _, isBack := two.comeBack(t, b, attach); !isBack {
				t.Fatal("the one that took the topic lost it by the restart")
			}
		})
		t.Run(name+"/it had another route", func(t *testing.T) {
			b, _ := setUp(t, true)
			steal(t, b)
			b = restartedBroker(t, b)
			if _, isBack := one.comeBack(t, b, ipc.AttachReq{Name: "c3", Add: true}); !isBack {
				t.Fatal("it lost its other route as well")
			}
			if _, isHeld := b.Routes.Holder(topic); isHeld {
				t.Fatal("it has the topic again")
			}
			if _, isHeld := b.Routes.Holder(web); !isHeld {
				t.Fatal("it lost its other route")
			}
		})
		t.Run(name+"/its adapter was away", func(t *testing.T) {
			b, peer := setUp(t, false)
			_ = peer.Close()
			eventually(t, func() bool {
				holder, ok := b.Routes.Holder(topic)
				return ok && !holder.IsConnected()
			})
			steal(t, b)
			if _, isBack := one.comeBack(t, restartedBroker(t, b), attach); isBack {
				t.Fatal("it has the topic again")
			}
		})
		t.Run(name+"/asked for anew", func(t *testing.T) {
			b, _ := setUp(t, false)
			steal(t, b)
			b = restartedBroker(t, b)
			peer, _ := one.comeBack(t, b, attach)
			if got := attachThread(t, peer, attach); !got.OK {
				t.Fatalf("it can't have the free topic: %+v", got)
			}
			// The adapter's own replay must do, for a session without a stable id.
			again := attach
			again.Replay = true
			if got := attachThread(t, one.connect(t, restartedBroker(t, b)), again); !got.OK {
				t.Fatalf("it lost the topic by the next restart: %+v", got)
			}
		})
		t.Run(name+"/nobody took it", func(t *testing.T) {
			b, peer := setUp(t, false)
			_ = peer.Close()
			if _, isBack := one.comeBack(t, restartedBroker(t, b), attach); !isBack {
				t.Fatal("a session that was only away lost its topic")
			}
			fresh := one
			fresh.pid = os.Getppid()
			if got := recoverThread(t, fresh.connect(t, restartedBroker(t, b)), one.name); !got.Recovered {
				t.Fatal("a session that was only away lost its record")
			}
		})
	}
}
