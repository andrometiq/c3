//go:build !windows

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/Andrometiq/c3/internal/codexlauncher"
	"github.com/Andrometiq/c3/internal/ipc"
)

const adapterLogEnv = "C3_TEST_RUN_AS_ADAPTER_LOGGING_TO"

// callC3 is a message that has the stand-in model call one of C3's tools.
const callC3 = "use a C3 tool"

// Codex starts this test binary as its c3_codex MCP server.
func TestMain(m *testing.M) {
	if path := os.Getenv(adapterLogEnv); path != "" {
		file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			panic(err)
		}
		log.SetOutput(file)
		main()
		return
	}
	for _, variable := range os.Environ() { // C3's launcher sets some for the session that runs the tests
		if name, _, _ := strings.Cut(variable, "="); strings.HasPrefix(name, "C3_CODEX_") {
			_ = os.Unsetenv(name)
		}
	}
	os.Exit(m.Run())
}

// The installed Codex, started fresh and resumed, against a scratch home, a
// stand-in broker and a stand-in model: every adapter it starts must name the
// thread that Codex started it for. No account, no terminal, nothing sent out.
func TestInstalledCodexNamesTheRightThread(t *testing.T) {
	if os.Getenv("C3_LIVE_CODEX") == "" {
		t.Skip("starts the installed Codex; set C3_LIVE_CODEX=1 to run it (docs/OPERATIONS.md)")
	}
	rig := newLiveCodex(t)

	saved := ""
	t.Run("fresh start", func(t *testing.T) {
		server := rig.start(t)
		saved = server.thread(t, "thread/start", map[string]any{"cwd": rig.project})
		rig.wantNamed(t, saved)
		server.turn(t, saved, "hi") // an empty thread is not saved, so it can't be resumed
	})
	if saved == "" {
		return // failed or skipped above
	}
	t.Run("resumed at launch", func(t *testing.T) {
		server := rig.start(t)
		server.thread(t, "thread/resume", map[string]any{"threadId": saved})
		rig.wantNamed(t, saved)
	})
	t.Run("resumed inside Codex", func(t *testing.T) {
		server := rig.start(t)
		first := server.thread(t, "thread/start", map[string]any{"cwd": rig.project})
		rig.wantNamed(t, first)
		server.thread(t, "thread/resume", map[string]any{"threadId": saved})
		server.turn(t, saved, callC3) // Codex starts a second thread's adapter at its first tool call
		rig.wantNamed(t, saved)
	})
}

type liveCodex struct {
	binary, root, project string
	model                 string
	named                 chan string // stable session ids the adapters sent the broker
}

func newLiveCodex(t *testing.T) *liveCodex {
	t.Helper()
	rig := &liveCodex{named: make(chan string, 16)}
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		candidate := filepath.Join(dir, "codex")
		if found, err := exec.LookPath(candidate); err == nil && !codexlauncher.IsC3(found) {
			rig.binary = found
			break
		}
	}
	if rig.binary == "" {
		t.Skip("Codex is not installed")
	}
	root, err := os.MkdirTemp("", "c3-codex") // t.TempDir is too long for a socket path
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	rig.root, rig.project = root, filepath.Join(root, "project")
	for _, dir := range []string{"project", "home", "codex-home", "run", "no-programs"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}

	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			_, _ = io.WriteString(w, `{"object":"list","data":[],"models":[]}`)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var asked struct{ Input []struct{ Type string } }
		_ = json.Unmarshal(body, &asked)
		answer := `{"type":"message","role":"assistant","id":"m1","content":[{"type":"output_text","text":"done"}]}`
		if n := len(asked.Input); n > 0 && asked.Input[n-1].Type == "message" && bytes.Contains(body, []byte(callC3)) {
			answer = `{"type":"function_call","id":"f1","call_id":"call1","namespace":"mcp__c3_codex","name":"codex_forward","arguments":"{}"}`
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, event := range []string{
			`{"type":"response.created","response":{"id":"r1"}}`,
			`{"type":"response.output_item.done","output_index":0,"item":` + answer + `}`,
			`{"type":"response.completed","response":{"id":"r1","usage":{"input_tokens":1,"input_tokens_details":null,"output_tokens":1,"output_tokens_details":null,"total_tokens":2}}}`,
		} {
			_, _ = fmt.Fprintf(w, "data: %s\n\n", event)
		}
	}))
	t.Cleanup(model.Close)
	rig.model = model.URL + "/v1"

	broker, err := net.Listen("unix", filepath.Join(root, "run", "c3.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = broker.Close() })
	go func() {
		for {
			c, err := broker.Accept()
			if err != nil {
				return
			}
			go rig.serveAdapter(ipc.NewConn(c))
		}
	}()
	return rig
}

func (rig *liveCodex) serveAdapter(conn *ipc.Conn) {
	defer conn.Close()
	for {
		raw, err := conn.ReadFrame()
		if err != nil {
			return
		}
		switch op, _ := ipc.PeekOp(raw); op {
		case ipc.OpHello:
			_ = conn.WriteJSON(ipc.HelloAckMsg{Op: ipc.OpHelloAck, ProtocolVersion: ipc.ProtocolVersion})
		case ipc.OpRecoverSession:
			var req ipc.RecoverSessionReq
			_ = json.Unmarshal(raw, &req)
			rig.named <- req.StableSessionID
			_ = conn.WriteJSON(ipc.RecoverSessionResp{Op: ipc.OpRecoverSessionResult})
		}
	}
}

func (rig *liveCodex) wantNamed(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-rig.named:
		if got != want {
			t.Fatalf("the adapter named thread %s, Codex started it for %s", got, want)
		}
	case <-time.After(45 * time.Second):
		adapters, _ := os.ReadFile(rig.adapterLog())
		t.Fatalf("no adapter named thread %s; the adapters logged:\n%s", want, adapters)
	}
}

func (rig *liveCodex) adapterLog() string { return filepath.Join(rig.root, "adapters.log") }

type liveAppServer struct{ *codexWSClient }

// start runs the app-server the way C3's launcher does, with this test binary as
// the adapter, and stops it when the test ends.
func (rig *liveCodex) start(t *testing.T) liveAppServer {
	t.Helper()
	port, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ws := "ws://" + port.Addr().String()
	_ = port.Close()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{}
	set := func(key, value string) { args = append(args, "-c", fmt.Sprintf("%s=%q", key, value)) }
	set("model", "stand-in")
	set("model_provider", "standin")
	set("model_providers.standin.name", "standin")
	set("model_providers.standin.base_url", rig.model)
	set("model_providers.standin.wire_api", "responses")
	args = append(args, "-c", "mcp_servers.c3_codex.args=[]", "-c", "check_for_update_on_startup=false")
	set("mcp_servers.c3_codex.command", self)
	set("mcp_servers.c3_codex.default_tools_approval_mode", "approve")
	for key, value := range map[string]string{
		adapterLogEnv:            rig.adapterLog(),
		"C3_CODEX_APP_SERVER_WS": ws,
		"C3_CODEX_REMOTE_BRIDGE": "1",
		"C3_CODEX_CWD":           rig.project,
		"XDG_RUNTIME_DIR":        filepath.Join(rig.root, "run"),
		"PATH":                   filepath.Join(rig.root, "no-programs"), // no broker to start by accident
	} {
		set("mcp_servers.c3_codex.env."+key, value)
	}
	cmd := exec.Command(rig.binary, append(args, "app-server", "--listen", ws)...)
	cmd.Dir = rig.project
	cmd.Env = []string{
		"PATH=" + os.Getenv("PATH"), // an npm install starts through node
		"HOME=" + filepath.Join(rig.root, "home"),
		"CODEX_HOME=" + filepath.Join(rig.root, "codex-home"),
		"HTTP_PROXY=http://127.0.0.1:9", "HTTPS_PROXY=http://127.0.0.1:9", "NO_PROXY=127.0.0.1", // nothing leaves the machine
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true} // node leaves its child behind when killed alone
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})

	var conn *websocket.Conn
	for deadline := time.Now().Add(45 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if conn, _, err = websocket.DefaultDialer.Dial(ws, nil); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Codex's app-server never listened: %v", err)
		}
	}
	t.Cleanup(func() { _ = conn.Close() })
	server := liveAppServer{&codexWSClient{conn: conn, timeout: 45 * time.Second}}
	hello := server.ask(t, "initialize", codexInitializeParams())
	if !codexNamesThreadAdapters(hello["userAgent"]) {
		t.Skipf("the installed Codex (%v) is older than 0.159", hello["userAgent"])
	}
	if err := server.notify("initialized", nil); err != nil {
		t.Fatal(err)
	}
	return server
}

func (s liveAppServer) ask(t *testing.T, method string, params map[string]any) map[string]any {
	t.Helper()
	result, err := s.request(context.Background(), method, params)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func (s liveAppServer) thread(t *testing.T, method string, params map[string]any) string {
	t.Helper()
	thread, _ := s.ask(t, method, params)["thread"].(map[string]any)
	id, _ := thread["id"].(string)
	if id == "" {
		t.Fatalf("%s named no thread: %v", method, thread)
	}
	return id
}

func (s liveAppServer) turn(t *testing.T, thread, message string) {
	t.Helper()
	s.ask(t, "turn/start", map[string]any{"threadId": thread, "input": []map[string]any{{"type": "text", "text": message, "text_elements": []any{}}}})
	_ = s.conn.SetReadDeadline(time.Now().Add(45 * time.Second))
	for {
		var event struct {
			Method string
			Params struct {
				Turn struct {
					Status string
					Error  any
				}
			}
		}
		if err := s.conn.ReadJSON(&event); err != nil {
			t.Fatalf("the turn never completed: %v", err)
		}
		if event.Method == "turn/completed" {
			if event.Params.Turn.Status != "completed" {
				t.Fatalf("the turn ended as %+v", event.Params.Turn)
			}
			return
		}
	}
}
