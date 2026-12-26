package t3

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// secret is in every key the fake T3 makes, so a search for it finds any of them.
const secret = "k3yk3yk3y"

// TestMain also plays T3's command: the client starts this binary, which passes its arguments to the
// fake server and prints what that says.
func TestMain(m *testing.M) {
	server := os.Getenv("C3_TEST_T3")
	if server == "" {
		os.Exit(m.Run())
	}
	arguments, _ := json.Marshal(os.Args[1:])
	response, err := http.Post(server+"/command", "application/json", bytes.NewReader(arguments))
	if err != nil {
		os.Exit(2)
	}
	_, _ = io.Copy(os.Stdout, response.Body)
	if response.StatusCode != http.StatusOK {
		_, _ = io.Copy(os.Stderr, strings.NewReader("failed with "+secret))
		os.Exit(1)
	}
}

type session struct {
	id, token string
	scopes    []string
	isRevoked bool
}

// fakeT3 is a T3 server and its command, as far as the client uses them. A test replaces the parts that
// should misbehave.
type fakeT3 struct {
	t    *testing.T
	http *httptest.Server
	keys *Keys

	environment string
	lifetime    time.Duration
	isDown      bool // answers 503, as while it starts
	// answer replaces the usual answer to a path or a command ("issue", "revoke"); false: the usual one.
	answer func(name string, w http.ResponseWriter, r *http.Request) bool
	// serve handles one request on the socket.
	serve func(s *socket, id, method string, payload map[string]any)

	mu       sync.Mutex
	sessions []*session
	commands [][]string
	requests []string // paths and socket methods, in order
	sockets  []*socket
}

type socket struct {
	*websocket.Conn
	token string
	acks  chan string // the request each names
	gone  chan struct{}
	mu    sync.Mutex
}

func newFakeT3(t *testing.T) *fakeT3 {
	if runtime.GOOS != "linux" {
		t.Skip("T3 peer check and folder lock are Linux-only")
	}
	fake := &fakeT3{t: t, lifetime: 30 * 24 * time.Hour, environment: string(recorded(t, "environment"))}
	fake.serve = func(s *socket, id, _ string, _ map[string]any) {
		s.exit(id, `{"_tag":"Success","value":{"sequence":1835}}`)
	}
	fake.http = httptest.NewServer(fake)
	t.Cleanup(fake.http.Close)
	t.Cleanup(fake.dropSockets)
	t.Setenv("C3_TEST_T3", fake.http.URL)
	t.Setenv("GORACE", "atexit_sleep_ms=0") // the command would wait a second at its end
	command, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	fake.keys = &Keys{Path: filepath.Join(t.TempDir(), "state", "t3", "token.json"), Server: Server(fake.http.URL), Command: command}
	return fake
}

func (f *fakeT3) set(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

func (f *fakeT3) answers(answer func(string, http.ResponseWriter, *http.Request) bool) {
	f.set(func() { f.answer = answer })
}

func (f *fakeT3) serves(serve func(*socket, string, string, map[string]any)) {
	f.set(func() { f.serve = serve })
}

// sessionID and token are those of the nth key the fake made.
func sessionID(n int) string { return fmt.Sprintf("00000000-0000-4000-8000-%012d", n) }
func token(n int) string     { return fmt.Sprintf("cGF5bG9hZA.%s-%d", secret, n) }

func (f *fakeT3) isRevoked(n int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sessions[n-1].isRevoked
}

func (f *fakeT3) asked() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func (f *fakeT3) opened() []*socket {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sockets)
}

func (f *fakeT3) arguments() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.commands)
}

func (f *fakeT3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path
	var arguments []string
	if name == "/command" {
		_ = json.NewDecoder(r.Body).Decode(&arguments)
		name = arguments[2]
	}
	f.mu.Lock()
	if arguments != nil {
		f.commands = append(f.commands, arguments)
	} else {
		f.requests = append(f.requests, name)
	}
	answer, isDown, environment := f.answer, f.isDown, f.environment
	f.mu.Unlock()
	if answer != nil && answer(name, w, r) {
		return
	}
	if isDown && arguments == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"status":"starting","migration":null}`)
		return
	}
	switch name {
	case "issue":
		f.issue(w, arguments)
	case "revoke":
		answer := "No active session found for " + arguments[3] + ".\n"
		f.set(func() {
			for _, s := range f.sessions {
				if s.id == arguments[3] && !s.isRevoked {
					s.isRevoked, answer = true, "Revoked session "+arguments[3]+".\n"
				}
			}
		})
		fmt.Fprintln(w, answer)
	case "list":
		active := []map[string]any{}
		f.set(func() {
			for _, s := range f.sessions {
				if !s.isRevoked {
					active = append(active, map[string]any{"sessionId": s.id, "scopes": s.scopes})
				}
			}
		})
		_ = json.NewEncoder(w).Encode(active)
	case "/.well-known/t3/environment":
		fmt.Fprint(w, environment)
	case "/api/auth/session":
		if s := f.accepted(r); s != nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"authenticated": true, "scopes": s.scopes, "permissions": s.scopes})
		} else {
			fmt.Fprint(w, `{"authenticated":false}`)
		}
	case "/ws":
		f.serveSocket(w, r)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (f *fakeT3) issue(w http.ResponseWriter, arguments []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := &session{id: sessionID(len(f.sessions) + 1), token: token(len(f.sessions) + 1)}
	for i, argument := range arguments {
		if argument == "--scope" {
			s.scopes = append(s.scopes, arguments[i+1])
		}
	}
	f.sessions = append(f.sessions, s)
	_ = json.NewEncoder(w).Encode(map[string]any{"sessionId": s.id, "token": s.token, "method": "bearer-access-token",
		"scopes": s.scopes, "subject": "cli", "client": map[string]string{"label": "C3"}, "expiresAt": time.Now().Add(f.lifetime).UTC().Format("2006-01-02T15:04:05.000Z")})
}

func (f *fakeT3) accepted(r *http.Request) *session {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sessions {
		if !s.isRevoked && r.Header.Get("Authorization") == "Bearer "+s.token {
			return s
		}
	}
	return nil
}

func (f *fakeT3) serveSocket(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("orchestrationProtocol") != "2" {
		w.WriteHeader(http.StatusUpgradeRequired)
		return
	}
	if f.accepted(r) == nil {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"_tag":"EnvironmentAuthInvalidError","code":"auth_invalid","reason":"invalid_credential"}`)
		return
	}
	s := &socket{token: r.Header.Get("Authorization"), acks: make(chan string, 100), gone: make(chan struct{})}
	var err error
	f.set(func() { // in one step, so that a socket the client has is also one dropSockets finds
		if s.Conn, err = (&websocket.Upgrader{}).Upgrade(w, r, nil); err == nil {
			f.sockets = append(f.sockets, s)
		}
	})
	if err != nil {
		return
	}
	defer close(s.gone)
	defer s.Close()
	for {
		var message struct {
			Tag       string `json:"_tag"`
			ID        string
			RequestID string
			Method    string `json:"tag"`
			Payload   map[string]any
		}
		if s.ReadJSON(&message) != nil {
			return
		}
		switch message.Tag {
		case "Ack":
			s.acks <- message.RequestID
		case "Interrupt":
			f.set(func() { f.requests = append(f.requests, "Interrupt "+message.RequestID) })
		case "Request":
			var serve func(*socket, string, string, map[string]any)
			f.set(func() { f.requests, serve = append(f.requests, message.Method), f.serve })
			go serve(s, message.ID, message.Method, message.Payload)
		}
	}
}

func (f *fakeT3) dropSockets() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range f.sockets {
		_ = s.Close()
	}
}

func (s *socket) write(frame string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_ = s.WriteMessage(websocket.TextMessage, []byte(frame))
}

func (s *socket) exit(id, exit string) {
	s.write(`{"_tag":"Exit","requestId":"` + id + `","exit":` + exit + `}`)
}

// chunk sends entries of a stream and waits for the Ack, as T3 does before the next ones.
func (s *socket) chunk(id string, entries ...json.RawMessage) bool {
	values, _ := json.Marshal(entries)
	s.write(`{"_tag":"Chunk","requestId":"` + id + `","values":` + string(values) + `}`)
	select {
	case acked := <-s.acks:
		return acked == id
	case <-s.gone:
		return false
	}
}

// commandNames are the commands C3 gave T3 so far, like "issue" or "revoke 1".
func (f *fakeT3) commandNames() (names []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, arguments := range f.commands {
		name := arguments[2]
		if name == "revoke" {
			name += " " + strings.TrimLeft(arguments[3][len(arguments[3])-12:], "0")
		}
		names = append(names, name)
	}
	return names
}

func (f *fakeT3) count(request string) (count int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, seen := range f.requests {
		if seen == request {
			count++
		}
	}
	return count
}

// giveKey issues a key and has the file say that it ends after what is left.
func (f *fakeT3) giveKey(left time.Duration) {
	f.t.Helper()
	err := f.keys.Issue(f.t.Context())
	if err == nil && left < f.lifetime {
		key := stored(f.t, f.keys)
		key.ExpiresAt = time.Now().Add(left)
		err = f.keys.save(key)
	}
	if err != nil {
		f.t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, holds func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !holds(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("never happened: %s", what)
		}
	}
}

func result(t *testing.T, ended chan error) error {
	t.Helper()
	select {
	case err := <-ended:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("still going")
		return nil
	}
}

// recorded returns one of the frames and events recorded from T3 0.1.17, with its names, paths and ids
// replaced by neutral ones.
func recorded(t *testing.T, name string) json.RawMessage {
	t.Helper()
	var records map[string]json.RawMessage
	readTestdata(t, "records.json", &records)
	if records[name] == nil {
		t.Fatalf("no recorded %q", name)
	}
	return records[name]
}

func readTestdata(t *testing.T, name string, into any) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", name))
	if err == nil {
		err = json.Unmarshal(data, into)
	}
	if err != nil {
		t.Fatal(err)
	}
}

const emptyThread = `{"thread":{"id":"thread:1","title":"demo","runtimeMode":"auto","modelSelection":{"instanceId":"claude","model":"small"},"archivedAt":null,"deletedAt":null},
	"runs":[],"messages":[],"runtimeRequests":[],"providerThreads":[],"turnItems":[]}`
