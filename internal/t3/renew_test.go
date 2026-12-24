package t3

import (
	"bytes"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestAClientWithoutAUsableKeySendsNothing(t *testing.T) {
	fake := newFakeT3(t)
	if err := result(t, fake.run().ended); err != ErrNoKey {
		t.Errorf("without a key it ended with %v", err)
	}
	if runtime.GOOS != "windows" {
		fake.giveKey(30 * day)
		asked := fake.asked()
		if err := os.Chmod(fake.keys.Path, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := result(t, fake.run().ended); err == nil || fake.asked() != asked {
			t.Errorf("with a key open to others it ended with %v after %d requests", err, fake.asked()-asked)
		}
	}
}

func TestNothingPrintsTheKeyOfAConnection(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	conn, _ := client.current()
	requireNoKey(t, conn.token, struct{ conn struct{ token *Token } }{struct{ token *Token }{&conn.token}})
}

func TestRenewalStoresTheNewKeyBeforeItRevokesTheOldOne(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(8 * day)
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	time.Sleep(5 * client.renewCheck)
	if commands := fake.commandNames(); len(commands) != 1 {
		t.Fatalf("8 days before its end the key was renewed: %v", commands)
	}
	atRevoke := make(chan Key, 10)
	fake.set(func() {
		fake.answer = func(name string, _ http.ResponseWriter, _ *http.Request) bool {
			if name == "revoke" {
				key, _ := fake.keys.Load()
				atRevoke <- key
			}
			return false
		}
	})
	key := stored(t, fake.keys)
	key.ExpiresAt = time.Now().Add(6 * day)
	if err := fake.keys.save(key); err != nil {
		t.Fatal(err)
	}
	fake.dropSockets()
	eventually(t, "a socket with the new key", func() bool { sockets := fake.opened(); return strings.HasSuffix(sockets[len(sockets)-1].token, "-2") })
	if key := <-atRevoke; key.SessionID != sessionID(2) || !slices.Equal(key.Replaced, []string{sessionID(1)}) {
		t.Errorf("when the old key was revoked the file held %v", key)
	}
	if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue", "issue", "revoke 1"}) {
		t.Errorf("T3's command did %v", commands)
	}
	if key := stored(t, fake.keys); key.SessionID != sessionID(2) || len(key.Replaced) != 0 {
		t.Errorf("stored in the end: %v", key)
	}
	for _, s := range fake.opened()[:len(fake.opened())-1] {
		select {
		case <-s.gone:
		case <-time.After(10 * time.Second):
			t.Error("a socket of the old key stays open")
		}
	}
	for _, err := range client.seen() {
		if err != nil && !errors.Is(err, ErrLost) {
			t.Errorf("notified of %v", err)
		}
	}
}

func TestAFailedRevokeIsTriedAgain(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(6 * day)
	refusals := 3
	fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
		isRefused := false
		fake.set(func() {
			if isRefused = name == "revoke" && refusals > 0; isRefused {
				refusals--
			}
		})
		if isRefused {
			w.WriteHeader(http.StatusInternalServerError)
		}
		return isRefused
	})
	client := fake.run()
	eventually(t, "the old key revoked", func() bool { return fake.isRevoked(1) })
	eventually(t, "nothing left to revoke", func() bool { return len(stored(t, fake.keys).Replaced) == 0 })
	eventually(t, "a connection", client.isConnected)
	if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue", "issue", "revoke 1", "list", "revoke 1", "list", "revoke 1", "list", "revoke 1"}) {
		t.Errorf("T3's command did %v", commands)
	}
}

func TestAFailedRenewalKeepsTheOldKey(t *testing.T) {
	for name, fail := range map[string]func(fake *fakeT3, name string, w http.ResponseWriter, r *http.Request) bool{
		"T3's command fails": func(_ *fakeT3, name string, w http.ResponseWriter, _ *http.Request) bool {
			if name == "issue" {
				w.WriteHeader(http.StatusInternalServerError)
			}
			return name == "issue"
		},
		"T3 refuses the new key": func(_ *fakeT3, name string, w http.ResponseWriter, r *http.Request) bool {
			isNew := name == "/api/auth/session" && !strings.HasSuffix(r.Header.Get("Authorization"), "-1")
			if isNew {
				w.WriteHeader(http.StatusUnauthorized)
			}
			return isNew
		},
		"the file can't be written": func(fake *fakeT3, name string, _ http.ResponseWriter, _ *http.Request) bool {
			if name == "issue" {
				_ = os.MkdirAll(filepath.Join(fake.keys.Path+".tmp", "in the way"), 0o700)
			}
			return false
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(6 * day)
			fake.answers(func(name string, w http.ResponseWriter, r *http.Request) bool { return fail(fake, name, w, r) })
			client := fake.run()
			eventually(t, "a notice of the failure", func() bool { return len(client.seen()) >= 2 })
			if err := client.seen()[1]; err == nil || errors.Is(err, ErrKeyRefused) {
				t.Errorf("notified of %v", err)
			}
			requireNoKey(t, client.seen()[1])
			if !client.isConnected() || fake.count("/ws") != 1 {
				t.Error("the connection with the old key ended")
			}
			if key := stored(t, fake.keys); key.SessionID != sessionID(1) {
				t.Errorf("stored %v", key)
			}
			eventually(t, "every unused key revoked", func() bool {
				fake.mu.Lock()
				defer fake.mu.Unlock()
				return !slices.ContainsFunc(fake.sessions[1:], func(s *session) bool { return !s.isRevoked })
			})
			if fake.isRevoked(1) {
				t.Error("the old key is revoked")
			}
		})
	}
}

// The owner revokes the key in T3: C3 stops, and makes no new one even when a renewal was due.
func TestARevokedKeyIsNotReplaced(t *testing.T) {
	for name, left := range map[string]time.Duration{"fresh": 30 * day, "due for renewal": 6 * day} {
		for _, isWhileConnected := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, while connected: %v", name, isWhileConnected), func(t *testing.T) {
				fake := newFakeT3(t)
				fake.giveKey(30 * day)
				key := stored(t, fake.keys)
				key.ExpiresAt = time.Now().Add(left)
				var client *running
				if isWhileConnected {
					client = fake.run()
					eventually(t, "a connection", client.isConnected)
				}
				if err := fake.keys.save(key); err != nil {
					t.Fatal(err)
				}
				fake.set(func() { fake.sessions[0].isRevoked = true })
				if client == nil {
					client = fake.run()
				}
				fake.dropSockets() // as T3 does on a revoke
				if err := result(t, client.ended); !errors.Is(err, ErrKeyRefused) {
					t.Errorf("ended with %v", err)
				}
				asked := fake.asked()
				time.Sleep(10 * client.firstDelay)
				if fake.asked() != asked {
					t.Error("C3 goes on calling T3")
				}
				if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue"}) {
					t.Errorf("T3's command did %v", commands)
				}
				if err := client.Call(t.Context(), "m", nil, nil); err != ErrDown {
					t.Errorf("a call afterwards: %v", err)
				}
				if err := client.Follow(t.Context(), "thread:1", 0, nil); !errors.Is(err, ErrKeyRefused) {
					t.Errorf("following afterwards: %v", err)
				}
			})
		}
	}
}

func TestA401OnTheSocketStopsTheClient(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	fake.answers(func(name string, w http.ResponseWriter, _ *http.Request) bool {
		if name == "/ws" {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"_tag":"EnvironmentAuthInvalidError","code":"auth_invalid","reason":"invalid_credential"}`)
		}
		return name == "/ws"
	})
	if err := result(t, fake.run().ended); !errors.Is(err, ErrKeyRefused) {
		t.Errorf("ended with %v", err)
	}
	if commands := fake.commandNames(); len(commands) != 1 || fake.count("/ws") != 1 {
		t.Errorf("T3's command did %v after %d upgrades", commands, fake.count("/ws"))
	}
}

func TestAKeyTheOwnerMadeMeanwhileIsUsed(t *testing.T) {
	fake := newFakeT3(t)
	fake.giveKey(30 * day)
	client := fake.run()
	eventually(t, "a connection", client.isConnected)
	fake.giveKey(30 * day)
	fake.dropSockets()
	eventually(t, "a socket with the owner's new key", func() bool { sockets := fake.opened(); return strings.HasSuffix(sockets[len(sockets)-1].token, "-2") })
	if commands := fake.commandNames(); !slices.Equal(commands, []string{"issue", "issue", "revoke 1"}) {
		t.Errorf("T3's command did %v", commands)
	}
}

// Every way a call to T3 or its command can fail, each time with the key in all that T3 says.
func TestNoErrorCarriesTheKey(t *testing.T) {
	var logged bytes.Buffer
	log.SetOutput(&logged)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	const token = "cGF5bG9hZA." + secret
	respond := func(on string, status int, body string) func(string, http.ResponseWriter, *http.Request) bool {
		return func(name string, w http.ResponseWriter, _ *http.Request) bool {
			if name == on {
				w.Header().Set("Location", "/"+token)
				w.Header().Set("X-Key", token)
				w.WriteHeader(status)
				fmt.Fprint(w, body)
			}
			return name == on
		}
	}
	failing := map[string]func(string, http.ResponseWriter, *http.Request) bool{}
	for _, path := range []string{"/.well-known/t3/environment", "/api/auth/session", "/ws"} {
		for _, status := range []int{200, 307, 401, 403, 426, 500, 503} {
			failing[fmt.Sprint(path, " answers ", status)] = respond(path, status, `{"message":"`+token+`"`)
		}
	}
	failing["another protocol"] = respond("/.well-known/t3/environment", 200, `{"serverVersion":"9.0.0","orchestrationProtocolVersion":9}`)
	failing["more scopes"] = respond("/api/auth/session", 200, `{"authenticated":true,"scopes":["orchestration:operate","orchestration:read","`+token+`"]}`)
	failing["not accepted"] = respond("/api/auth/session", 200, `{"authenticated":false,"reason":"`+token+`"}`)
	for name, answer := range failing {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			fake.answers(answer)
			client := NewClient(fake.keys, func(error) {})
			err := client.connect(t.Context(), stored(t, fake.keys))
			if err == nil {
				t.Fatal("no error")
			}
			requireNoKey(t, err, errors.Unwrap(err))
			if name == "more scopes" && !errors.Is(err, errRights) {
				t.Errorf("ended with %v", err)
			}
			_, off := client.Offers()
			requireNoKey(t, off)
			if name != "another protocol" && !strings.HasPrefix(name, "/ws") {
				err := fake.keys.Issue(t.Context())
				requireNoKey(t, err)
			}
		})
	}

	expires := time.Now().Add(30 * day).UTC().Format(time.RFC3339)
	for name, answer := range map[string]func(string, http.ResponseWriter, *http.Request) bool{
		"issue fails":                 respond("issue", 500, token),
		"issue answers no JSON":       respond("issue", 200, token),
		"issue gives no end":          respond("issue", 200, `{"sessionId":"1","token":"`+token+`"}`),
		"issue gives no session":      respond("issue", 200, `{"token":"`+token+`","expiresAt":"`+expires+`"}`),
		"the key is the session":      respond("issue", 200, `{"sessionId":"`+token+`","token":"`+token+`","expiresAt":"`+expires+`"}`),
		"the session is a flag":       respond("issue", 200, `{"sessionId":"--all","token":"`+token+`","expiresAt":"`+expires+`"}`),
		"the key can't be a header":   respond("issue", 200, `{"sessionId":"1","token":"`+token+`\n","expiresAt":"`+expires+`"}`),
		"revoke of the old one fails": respond("revoke", 500, token),
	} {
		t.Run(name, func(t *testing.T) {
			fake := newFakeT3(t)
			fake.giveKey(30 * day)
			fake.answers(answer)
			err := fake.keys.Issue(t.Context())
			if err == nil {
				t.Fatal("no error")
			}
			requireNoKey(t, err, errors.Unwrap(err))
			if arguments := fmt.Sprint(fake.arguments()); strings.Contains(arguments, secret) || strings.Contains(arguments, "--all") {
				t.Errorf("on a command line: %s", arguments)
			}
		})
	}

	t.Run("no such command", func(t *testing.T) {
		fake := newFakeT3(t)
		fake.keys.Command = filepath.Join(t.TempDir(), "t3")
		err := fake.keys.Issue(t.Context())
		if err == nil {
			t.Fatal("no error")
		}
		requireNoKey(t, err)
	})
	t.Run("nobody at the address", func(t *testing.T) {
		fake := newFakeT3(t)
		fake.giveKey(30 * day)
		key := stored(t, fake.keys)
		fake.http.Close()
		_, dialError := fake.keys.Server.dial(t.Context(), key.Token, time.Minute)
		checkError := fake.keys.Server.checkKey(t.Context(), key.Token)
		if dialError == nil || checkError == nil {
			t.Fatal("no error")
		}
		requireNoKey(t, dialError, checkError)
	})
	t.Run("a damaged file", func(t *testing.T) {
		fake := newFakeT3(t)
		fake.giveKey(30 * day)
		data, _ := os.ReadFile(fake.keys.Path)
		if err := os.WriteFile(fake.keys.Path, data[:len(data)/2], 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := fake.keys.Load()
		if err == nil {
			t.Fatal("no error")
		}
		requireNoKey(t, err)
	})
	t.Run("refused calls", func(t *testing.T) {
		fake := newFakeT3(t)
		fake.giveKey(30 * day)
		mine := stored(t, fake.keys).Token.secret()
		fake.serves(func(s *socket, id, method string, _ map[string]any) {
			switch method {
			case "fail":
				s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Fail","error":{"message":"bad `+mine+`"}}]}`)
			case "die":
				s.exit(id, `{"_tag":"Failure","cause":[{"_tag":"Die","defect":"bad `+mine+`"}]}`)
			case "answer":
				s.exit(id, `{"_tag":"Success","value":"`+mine+`"}`)
			default:
				s.write(`{"_tag":"Defect","defect":"` + mine + `"}`)
			}
		})
		client := fake.run()
		for _, method := range []string{"fail", "die", "answer", "defect"} {
			eventually(t, "a connection", client.isConnected)
			var answer struct{ A string }
			err := client.Call(t.Context(), method, nil, &answer)
			if err == nil {
				t.Fatalf("%s: no error", method)
			}
			requireNoKey(t, err)
			var refusal *CallError
			if errors.As(err, &refusal) {
				requireNoKey(t, *refusal)
				if refusal.Reason != "bad [token]" {
					t.Errorf("%s: %q", method, refusal.Reason)
				}
			}
		}
	})
	log.SetOutput(os.Stderr) // a client that still winds down must not write while logged is read
	if strings.Contains(logged.String(), secret) {
		t.Errorf("logged: %s", logged.String())
	}
}
