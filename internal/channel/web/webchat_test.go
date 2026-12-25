package web

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/intake"
	"github.com/Andrometiq/c3/internal/mappings"
)

// The page learns from every prefs frame whether the authenticated front
// signed it in: the front signs its viewer out too, so the page hides C3's
// logout, which isn't there. C3's own login keeps it.
func TestPrefsTellAFrontViewerItHasNoLogout(t *testing.T) {
	c, _, cookie := newFrontTest(t)
	prefsFrames := func(r *http.Request, then func()) []string {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		recorder := newStreamRecorder()
		done := make(chan struct{})
		go func() {
			c.routes().ServeHTTP(recorder, r.WithContext(ctx))
			close(done)
		}()
		waitFor(t, func() bool {
			_, body := recorder.snapshot()
			return strings.Contains(body, "event: presence")
		})
		then()
		waitFor(t, func() bool {
			_, body := recorder.snapshot()
			return strings.Count(body, "event: prefs") == 2
		})
		cancel()
		<-done
		_, body := recorder.snapshot()
		var frames []string
		for _, frame := range strings.Split(body, "\n\n") {
			if strings.HasPrefix(frame, "event: prefs") {
				frames = append(frames, frame)
			}
		}
		return frames
	}
	turnVoiceOn := func(r *http.Request) func() {
		return func() {
			if w := serve(c, r); w.Code != http.StatusNoContent {
				t.Fatalf("POST /voice=%d %s", w.Code, w.Body.String())
			}
		}
	}
	frontVoice := frontRequest(http.MethodPost, "/voice", `{"enabled":true}`, frontAddress, frontOperator)
	frontVoice.Header.Set("Content-Type", "application/json")
	front := prefsFrames(frontRequest(http.MethodGet, "/events", "", frontAddress, frontOperator), turnVoiceOn(frontVoice))
	own := prefsFrames(request(http.MethodGet, "/events", "", cookie, false), turnVoiceOn(request(http.MethodPost, "/voice", `{"enabled":true}`, cookie, true)))
	for _, frame := range front {
		if !strings.Contains(frame, `"front_viewer":true`) {
			t.Errorf("front prefs frame %q lacks front_viewer", frame)
		}
	}
	for _, frame := range own {
		if strings.Contains(frame, "front_viewer") {
			t.Errorf("C3 login prefs frame %q names a front viewer", frame)
		}
	}
	page, _ := pages.ReadFile("page.html")
	for _, rule := range []string{
		`<button id="logout" type="button" hidden>logout</button>`,
		"logoutButton.hidden = Boolean(data.front_viewer);",
	} {
		if !strings.Contains(string(page), rule) {
			t.Errorf("page is missing logout rule %q", rule)
		}
	}
}

// Live and Hands-free (voice-activity detection) are off until a streaming
// voice model replaces them: their controls are hidden, their code kept.
func TestLiveAndHandsFreeControlsAreHidden(t *testing.T) {
	page, _ := pages.ReadFile("page.html")
	for _, id := range []string{"drive-live", "hands-free-toggle", "hands-free-state"} {
		tag := regexp.MustCompile(`<[a-z]+ id="` + id + `"[^>]*>`).FindString(string(page))
		if !regexp.MustCompile(`\shidden[\s>]`).MatchString(tag) {
			t.Errorf("control %s is shown: %s", id, tag)
		}
	}
}

// A voice row says "Transcribing…" once C3 has the note, then its transcript
// or C3's status in its place; a part of a longer recording names its place;
// a late "slow" never hides a final status.
func TestVoiceRowShowsItsLiveStatusAndPlaceWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH; the executable voice-row test requires Node.js")
	}
	page, _ := pages.ReadFile("page.html")
	duration := regexp.MustCompile(`(?s)  function formatDuration\(seconds\) \{.*?\n  \}\n`).Find(page)
	helpers := regexp.MustCompile(`(?s)  const VOICE_UNSENT_TEXT = .*?  function mergeVoiceData\(known, change\) \{.*?\n  \}\n`).Find(page)
	if duration == nil || helpers == nil {
		t.Fatal("could not extract the voice-row helpers from page.html")
	}
	const cases = `
process.stdout.write(JSON.stringify({
  whole: voiceLabel({duration_seconds: 42}),
  first: voiceLabel({segment: 1, has_more: true, duration_seconds: 300}),
  last: voiceLabel({segment: 3}),
  uploading: voiceShown({isSending: true}),
  taken: voiceShown({}),
  heard: voiceShown({text: 'hello', voice_status: 'heard'}),
  oldHeard: voiceShown({text: 'hello'}),
  quiet: voiceShown({text: 'no speech', voice_status: 'no_speech'}),
  cancelled: voiceShown({segment: 3, unsent: 'cancelled'}),
  refused: voiceShown({segment: 2, has_more: true, unsent: 'refused'}),
  lateSlow: mergeVoiceData({text: 'hello', voice_status: 'heard'}, {text: 'slow', voice_status: 'slow'}).text,
  slow: mergeVoiceData({}, {text: 'slow', voice_status: 'slow'}).voice_status,
  retranscribed: mergeVoiceData({text: 'failed', voice_status: 'failed'}, {text: 'hello', voice_status: 'heard'}).voice_status
}));`
	output, err := exec.Command(nodePath, "-e", string(duration)+string(helpers)+cases).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
	var got map[string]any
	if err := json.Unmarshal(output, &got); err != nil {
		t.Fatalf("decode %s: %v", output, err)
	}
	want := map[string]any{
		"whole": "🎤 Voice note · 0:42", "first": "🎤 Voice note · part 1 · 5:00", "last": "🎤 Voice note · part 3, the last",
		"uploading": nil, "taken": []any{"transcribing", "Transcribing…"}, "heard": []any{"heard", "hello"},
		"oldHeard": []any{"heard", "hello"}, "quiet": []any{"no_speech", "no speech"},
		"cancelled": []any{"unsent", "Cancelled, not sent."}, "refused": []any{"unsent", "Not sent: C3 refused it."},
		"lateSlow": "hello", "slow": "slow", "retranscribed": "heard",
	}
	for name, value := range want {
		if fmt.Sprint(got[name]) != fmt.Sprint(value) {
			t.Errorf("%s = %v, want %v", name, got[name], value)
		}
	}
}

func TestReplayedReplyClearsDriveAndHandsFreeThinkingWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	page, err := pages.ReadFile("page.html")
	if err != nil {
		t.Fatal(err)
	}
	handlers := regexp.MustCompile(`(?s)  function answersAwaited\(data\) \{.*?  function refreshAudioWait\(\)`).Find(page)
	if handlers == nil {
		t.Fatal("could not extract handleHandsFreeReply and handleDriveReply from page.html")
	}
	src := strings.TrimSuffix(string(handlers), "  function refreshAudioWait()") + functionBody(t, string(page), "function renderOwn(") + "\n  }\n"
	script := `
const REPLY_TIMEOUT_MS = 90000;
let handsFreeEnabled = false, state = 'thinking', awaitingMessageID = 0, activeReplyID = 0;
let voiceEnabled = false, driveMuted = false, replyTimer = 123, lateAudioUntil = 0;
let clearedTimers = [], refreshed = 0, notices = [], resets = 0;
const window = { clearTimeout(id) { clearedTimers.push(id); } };
const normaliseDocumentAttachment = (a) => a || null;
const resetReplyTracking = () => { resets++; awaitingMessageID = 0; activeReplyID = 0; };
const setState = (next) => { state = next; };
const localNotice = (n) => { notices.push(n); };
const refreshAudioWait = () => { refreshed++; };
const ownMessageIDs = new Set(), pendingRows = new Map();
const addMessage = () => {}, ownDelivery = () => '';

` + src + `

// 1. Drive mode, muted/voice off, reply arrives as SSE replay after brief disconnect.
handsFreeEnabled = false; state = 'thinking'; awaitingMessageID = 10; activeReplyID = 0; voiceEnabled = false; driveMuted = false; replyTimer = 1;
handleDriveReply({ message_id: 11, reply_to: 10, text: 'done', replay: true });
const driveState = state;

// 2. Hands-free mode, muted, reply arrives as SSE replay after brief disconnect.
handsFreeEnabled = true; state = 'thinking'; awaitingMessageID = 20; activeReplyID = 0; voiceEnabled = true; driveMuted = true; replyTimer = 2;
handleHandsFreeReply({ message_id: 21, reply_to: 20, text: 'done', replay: true });
const hfState = state;

// 3. Drive mode, voice on, reply arrives as SSE replay -> sets activeReplyID and waits briefly for audio.
handsFreeEnabled = false; state = 'thinking'; awaitingMessageID = 30; activeReplyID = 0; voiceEnabled = true; driveMuted = false; replyTimer = 3;
handleDriveReply({ message_id: 31, reply_to: 30, text: 'spoken', replay: true });
const driveAudioReplyID = activeReplyID;

// 4. Drive mode, document attachment arrives as SSE replay -> leaves thinking immediately.
handsFreeEnabled = false; state = 'thinking'; awaitingMessageID = 40; activeReplyID = 0; voiceEnabled = true; driveMuted = false; replyTimer = 4;
handleDriveReply({ message_id: 41, reply_to: 40, attachment: { kind: 'file' }, replay: true });
const driveDocState = state, driveRefreshed = refreshed;

// 5. A reply that names no message, said before the question but missed while the stream was down, is no answer to it.
// One replayed after the question is.
const waits = [];
for (const [isHandsFree, handle] of [[false, handleDriveReply], [true, handleHandsFreeReply]]) {
  ownMessageIDs.clear();
  handsFreeEnabled = isHandsFree; state = 'thinking'; awaitingMessageID = 50; activeReplyID = 0; voiceEnabled = true; driveMuted = false;
  handle({ message_id: 51, text: 'older', replay: true });
  waits.push(activeReplyID);
  renderOwn({ message_id: 50, replay: true });
  handle({ message_id: 52, text: 'the answer', replay: true });
  waits.push(activeReplyID);
}

process.stdout.write(JSON.stringify({ driveState, hfState, driveAudioReplyID, refreshed: driveRefreshed, driveDocState, waits }));
`
	output, err := exec.Command(nodePath, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
	var got map[string]any
	if err := json.Unmarshal(output, &got); err != nil {
		t.Fatalf("decode %s: %v", output, err)
	}
	if got["driveState"] != "idle" || got["hfState"] != "listening" || got["driveAudioReplyID"] != float64(31) || got["refreshed"] != float64(1) || got["driveDocState"] != "idle" {
		t.Fatalf("replayed replies left UI stuck in thinking: %v", got)
	}
	if fmt.Sprint(got["waits"]) != "[0 52 0 52]" {
		t.Fatalf("active reply after the older line, then after the answer (Drive, Hands-free) = %v, want [0 52 0 52]", got["waits"])
	}
}

func TestPushToTalkStopsWhenAudioTrackEndsWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	page, err := pages.ReadFile("page.html")
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)  function stopRecording\(discard, refuse, cancelNotice, saveAsDraft\) \{.*?  // sendRecordingPart sends`).Find(page)
	if block == nil {
		t.Fatal("could not extract stopRecording/startRecording from page.html")
	}
	src := strings.TrimSuffix(string(block), "  // sendRecordingPart sends")
	script := `
const VOICE_PART_MS = 300000;
const MEDIA_RECORDER_TIMESLICE_MS = 250;
let recording = null, recordingStarting = false;
let preserveRecordingWhenStarted = '', drivePendingRecordingAction = '';
let handsFreeEnabled = false, held = false, state = 'idle';
const micButton = { disabled: false, textContent: '', setAttribute() {} };
const handsFreeButton = { disabled: false };
const setState = (s) => { state = s; };
const setVoiceStatus = () => {};
const setDriveLocked = () => {};
const finishVoiceUpload = () => {};
const recorderMimeType = () => 'audio/webm';
const formatDuration = () => '0:00';
const driveIsHeld = () => held;
const uploadRecordingPart = () => {};
const finishRecording = () => {};
const failRecordingPart = () => {};
const sendRecordingPart = () => {};
const timers = new Map();
let nextTimer = 1;
const window = {
  setInterval(fn) { const id = nextTimer++; timers.set(id, fn); return id; },
  clearInterval(id) { timers.delete(id); },
  setTimeout(fn) { const id = nextTimer++; timers.set(id, fn); return id; },
};

let lastTrack = null;
let stopCalls = 0;
class MediaRecorder {
  constructor() { this.state = 'inactive'; this.listeners = new Map(); }
  addEventListener(ev, fn) { this.listeners.set(ev, fn); }
  start() { this.state = 'recording'; }
  stop() { stopCalls++; this.state = 'inactive'; }
}
const navigator = {
  mediaDevices: {
    async getUserMedia() {
      const listeners = new Map();
      lastTrack = {
        addEventListener(ev, fn) { listeners.set(ev, fn); },
        stop() {},
        fire(ev) { listeners.get(ev)?.(); },
      };
      return {
        getAudioTracks: () => [lastTrack],
        getTracks: () => [lastTrack],
      };
    },
  },
};

` + src + `

(async () => {
  // 1. Chat push-to-talk: track ends -> stops recording (refuse=false).
  await startRecording('chat');
  const chatTrack = lastTrack;
  const chatRec = recording;
  chatTrack.fire('ended');
  const chatStopped = stopCalls === 1 && chatRec.recorder.state === 'inactive' && chatRec.refuse === false && timers.size === 0;

  // 2. Drive push-to-talk while held: track ends -> stops recording with refuse=true.
  recording = null; held = true;
  await startRecording('drive');
  const driveTrack = lastTrack;
  const driveRec = recording;
  driveTrack.fire('ended');
  const driveStopped = stopCalls === 2 && driveRec.recorder.state === 'inactive' && driveRec.refuse === true && timers.size === 0;

  process.stdout.write(JSON.stringify({ chatStopped, driveStopped, stopCalls }));
})();
`
	output, err := exec.Command(nodePath, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
	var got map[string]any
	if err := json.Unmarshal(output, &got); err != nil {
		t.Fatalf("decode %s: %v", output, err)
	}
	if got["chatStopped"] != true || got["driveStopped"] != true {
		t.Fatalf("push-to-talk ignored audio track ended: %v", got)
	}
}

// webChatHarnessHost plays the broker at Emit, the boundary the broker
// proves: each voice note gets the broker's STT readback (a transcript naming
// its size) or, once asked, its no-speech status, then every message but a
// part with more to follow an answer. It logs what the session read for the driver to check.
type webChatHarnessHost struct {
	*fakeHost
	c          *Channel
	t          *testing.T
	logPath    string
	mu         sync.Mutex
	isNoSpeech bool
}

func (host *webChatHarnessHost) Emit(inbound *c3types.Inbound, _ ...*intake.Source) bool {
	copy := *inbound
	if copy.Kind != c3types.InboundMessage {
		return true // C3's own system notices (spoken replies on/off) aren't the operator's
	}
	hasVoice := len(copy.Attachments) == 1 && copy.Attachments[0].Kind == "voice"
	line, _ := json.Marshal(map[string]any{"id": copy.MessageID, "text": copy.Text, "voice": hasVoice})
	host.mu.Lock()
	if file, err := os.OpenFile(host.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600); err == nil {
		_, _ = file.Write(append(line, '\n'))
		_ = file.Close()
	}
	isNoSpeech := host.isNoSpeech && hasVoice
	if isNoSpeech {
		host.isNoSpeech = false
	}
	host.mu.Unlock()
	go host.answer(&copy, hasVoice, isNoSpeech)
	return true
}

func (host *webChatHarnessHost) answer(inbound *c3types.Inbound, hasVoice, isNoSpeech bool) {
	replyTo := inbound.MessageID
	if hasVoice {
		time.Sleep(800 * time.Millisecond) // the broker's STT, played: long enough to see "Transcribing…"
		if isNoSpeech {
			_ = host.c.SendVoiceStatus(c3types.VoiceStatusArgs{ChatID: inbound.ChatID, MessageID: replyTo,
				Status: c3types.VoiceStatusNoSpeech, Text: c3types.VoiceNoSpeechNotice})
		} else {
			_, _ = host.c.SendReadback(c3types.ReadbackArgs{ChatID: inbound.ChatID, ReplyTo: &replyTo,
				Transcript: fmt.Sprintf("(harness transcript of %d bytes)", inbound.Attachments[0].Size)})
		}
	}
	if strings.Contains(inbound.Text, "more follows") {
		return // a session waits for a recording's last part before it answers
	}
	time.Sleep(300 * time.Millisecond)
	_, _ = host.c.SendReply(c3types.ReplyArgs{Channel: Name, ChatID: inbound.ChatID, ReplyTo: &replyTo,
		Text: fmt.Sprintf("Answer to msg %d.", inbound.MessageID)})
}

// TestWebChatBrowserHarness serves the web chat for a browser driver
// (check-webchat.mjs); nobody is in the loop. Set C3_WEBCHAT_HARNESS to a file
// path: the test writes {url, cookie, front_url, front_header,
// front_identity, inbounds, control} there and serves until that file is
// removed or C3_WEBCHAT_HARNESS_SECONDS (default 300) pass. C3's own login
// is served on 127.0.0.1; the authenticated front on this host's first
// non-loopback address, which the harness treats as the front's.
// C3_WEBCHAT_HARNESS_PART_MS shortens the page's part length. A "no-speech"
// line in the control file makes the next voice note one STT heard nothing in;
// "reply <text>" and "notice <kind> <text>" send that line to the page.
func TestWebChatBrowserHarness(t *testing.T) {
	infoPath := os.Getenv("C3_WEBCHAT_HARNESS")
	if infoPath == "" {
		t.Skip("set C3_WEBCHAT_HARNESS to an info file path to serve the web chat for a browser driver")
	}
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	ownListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	frontIP := firstNonLoopbackIPv4(t)
	frontListener, err := net.Listen("tcp", net.JoinHostPort(frontIP, "0"))
	if err != nil {
		t.Fatal(err)
	}
	host := &webChatHarnessHost{fakeHost: &fakeHost{telegram: telegramConfig{MasterUserID: 42}, registered: true, allowed: true},
		t: t, logPath: infoPath + ".inbounds"}
	c := New()
	host.c = c
	frontOrigin := "http://" + frontListener.Addr().String()
	c.host, c.operatorID, c.baseURL = host, 42, "http://"+ownListener.Addr().String()
	c.allowedOrigin = map[string]bool{c.baseURL: true, frontOrigin: true}
	c.cfg.Front = mappings.WebFront{Origin: frontOrigin, From: frontIP, IdentityHeader: "X-Harness-Identity", Operator: "operator@harness.test"}
	c.interfaceAddresses = func() ([]net.Addr, error) { return nil, nil } // the front's address counts as another host's
	if err := c.loadState(host); err != nil {
		t.Fatal(err)
	}
	c.SetRouteHolder(42, nil, &channel.RouteHolder{CLI: "harness-agent", CWD: "/harness/webchat", SessionID: "harness", Since: time.Now()})
	handler := shortenVoiceParts(t, c.routes(), os.Getenv("C3_WEBCHAT_HARNESS_PART_MS"))
	for _, listener := range []net.Listener{ownListener, frontListener} {
		server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
		go server.Serve(listener)
		defer server.Close()
	}
	controlPath := infoPath + ".control"
	info, _ := json.Marshal(map[string]any{
		"url": c.baseURL, "cookie": map[string]string{"name": sessionCookieName, "value": loginCookie(t, c).Value},
		"front_url": frontOrigin, "front_header": c.cfg.Front.IdentityHeader, "front_identity": c.cfg.Front.Operator,
		"inbounds": host.logPath, "control": controlPath,
	})
	if err := os.WriteFile(infoPath, info, 0o600); err != nil {
		t.Fatal(err)
	}
	seconds, err := strconv.Atoi(os.Getenv("C3_WEBCHAT_HARNESS_SECONDS"))
	if err != nil || seconds <= 0 {
		seconds = 300
	}
	for deadline := time.Now().Add(time.Duration(seconds) * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if _, err := os.Stat(infoPath); err != nil {
			return
		}
		if commands, err := os.ReadFile(controlPath); err == nil {
			_ = os.Remove(controlPath)
			host.mu.Lock()
			host.isNoSpeech = host.isNoSpeech || strings.Contains(string(commands), "no-speech")
			host.mu.Unlock()
			for _, line := range strings.Split(string(commands), "\n") {
				verb, rest, _ := strings.Cut(line, " ")
				args := c3types.ReplyArgs{Channel: Name, ChatID: 42, Text: rest}
				if verb == "notice" {
					kind, text, _ := strings.Cut(rest, " ")
					args.Notice, args.Text = c3types.NoticeKind(kind), text
				}
				if verb == "reply" || verb == "notice" {
					_, _ = c.SendReply(args)
				}
			}
		}
	}
}

// shortenVoiceParts serves the page with its part length set to partMS (a
// number of milliseconds), so the numbered-parts path runs in seconds; ""
// serves it as is.
func shortenVoiceParts(t *testing.T, handler http.Handler, partMS string) http.Handler {
	if partMS == "" {
		return handler
	}
	if _, err := strconv.Atoi(partMS); err != nil {
		t.Fatalf("C3_WEBCHAT_HARNESS_PART_MS %q is not a number of milliseconds", partMS)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/" {
			handler.ServeHTTP(w, r)
			return
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, r)
		page := recorder.Body.String()
		if recorder.Code == http.StatusOK {
			shortened := strings.Replace(page, "const VOICE_PART_MS = 5 * 60 * 1000;", "const VOICE_PART_MS = "+partMS+";", 1)
			if shortened == page {
				t.Error("page.html has no five-minute VOICE_PART_MS to shorten")
			}
			page = shortened
		}
		for name, values := range recorder.Header() {
			w.Header()[name] = values
		}
		w.WriteHeader(recorder.Code)
		_, _ = io.WriteString(w, page)
	})
}

func firstNonLoopbackIPv4(t *testing.T) string {
	addresses, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, address := range addresses {
		if ip := interfaceIP(address).To4(); ip != nil && !ip.IsLoopback() && !ip.IsLinkLocalUnicast() {
			return ip.String()
		}
	}
	t.Skip("no non-loopback IPv4 address to serve the front on")
	return ""
}

// A transcript can overtake its note's own line when the disk is slow to save
// it. It is drawn as a row then, and must end in the note's row.
func TestAnEarlyTranscriptEndsInItsNotesRowWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	page, err := pages.ReadFile("page.html")
	if err != nil {
		t.Fatal(err)
	}
	src := ""
	for _, name := range []string{"mergeVoiceData", "updateVoiceRow", "recordMessageID", "renderOwn"} {
		function := regexp.MustCompile(`(?s)  function ` + name + `\(.*?\n  \}\n`).Find(page)
		if function == nil {
			t.Fatalf("could not extract %s from page.html", name)
		}
		src += string(function)
	}
	script := `
const rows = new Map(), pendingRows = new Map(), ownMessageIDs = new Set();
const rowKey = (kind, id) => kind + id;
const renderVoice = () => {}, showVoiceInDrive = () => {}, setDelivery = () => {};
const newRow = () => ({ dataset: {}, classList: { toggle() {} }, remove() { this.isGone = true; } });
` + src + `
const result = [];
for (const answers of ["echo", "upload"]) {
  const note = newRow(), early = newRow();
  updateVoiceRow(note, { segment: 1, has_more: true, isSending: true });
  updateVoiceRow(early, { text: "hello", voice_status: "heard" });
  rows.set("mine7", early);
  pendingRows.set("id", note);
  if (answers === "upload") recordMessageID(note, "mine", 7);
  renderOwn({ client_id: "id", message_id: 7, voice: true, segment: 1, has_more: true });
  result.push([early.isGone, rows.get("mine7") === note, note.voiceData.text, note.voiceData.segment, note.voiceData.isSending]);
}
process.stdout.write(JSON.stringify(result));
`
	output, err := exec.Command(nodePath, "-e", script).CombinedOutput()
	if want := `[[true,true,"hello",1,false],[true,true,"hello",1,false]]`; err != nil || string(output) != want {
		t.Fatalf("got %s (%v), want %s", output, err, want)
	}
}

// A note C3 can't take through a fault of its own stays with the operator: as
// the draft, or, when it can't be the draft, on its way as after a 503.
func TestVoiceNoteOutlivesAServerFaultWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	page := readPage(t, "page.html")
	src := ""
	for _, name := range []string{"function settleVoiceUpload(", "function keepAsDraft(", "function failVoiceUpload(", "async function deliverVoice("} {
		src += functionBody(t, page, name) + "\n  }\n"
	}
	script := `
const window = { setTimeout: (work, ms) => { if (ms < 60000) retries += 1; }, clearTimeout() {} };
const voiceUploads = new Set(), pendingRows = new Map(), micButton = { setAttribute() {} };
const recording = null, recordingStarting = false, handsFreeEnabled = false;
const startHandsFreeUploadDeadline = () => {}, finishVoiceUpload = () => {}, voicePartHeaders = () => ({});
const resetReplyTracking = () => {}, setState = () => {}, localNotice = () => {}, sendUnsentPart = () => { refusedParts += 1; };
const setDelivery = (row, text) => { row.delivery = text; };
const keepDriveDraft = (draft) => { driveDraft = draft; };
let driveDraft = null, retries = 0, refusedParts = 0, status = 500, stored = null;
const readStoredDriveDraft = async () => stored;
globalThis.fetch = async () => ({ status, json: async () => ({ error: "voice upload unavailable" }) });
` + src + `
const send = async (id, place) => {
  const pending = { blob: "audio " + id, mimeType: "audio/webm", clientID: id, row: { voiceData: { duration_seconds: 4 } }, attempt: 0, place };
  retries = refusedParts = 0;
  await deliverVoice(pending);
  return [pending.row.delivery, retries, refusedParts, driveDraft];
};
(async () => {
  const draft = (id) => ({ blob: "audio " + id, mimeType: "audio/webm", duration: 4, clientID: id, source: "chat" });
  const result = { whole: await send("a"), second: await send("b") };
  driveDraft = null;
  result.part = await send("c", { segment: 1, has_more: true });
  stored = draft("another tab's");
  result.elsewhere = await send("e");
  stored = null;
  status = 422;
  result.refused = await send("d");
  const want = {
    whole: ["not sent — voice upload unavailable; saved as draft", 0, 0, draft("a")],
    second: ["not delivered — retrying", 1, 0, draft("a")], // the slot holds one note
    part: ["not delivered — retrying", 1, 0, null],
    elsewhere: ["not delivered — retrying", 1, 0, null], // all tabs share the slot
    refused: ["not sent — voice upload unavailable", 0, 0, null], // the note's own fault: another try can't help
  };
  require("node:assert").deepStrictEqual(result, want);
})();
`
	if output, err := exec.Command(nodePath, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
}

// A logout deletes what the browser keeps unsent, so it asks about each kind of
// it: another tab's draft and a file's note in either store too.
func TestLogoutAsksAboutAllItDeletesWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	page := readPage(t, "page.html")
	src := ""
	for _, name := range []string{"function uploadNotes(", "async function keepsUnsent(", "function forgetUnsent("} {
		src += functionBody(t, page, name) + "\n  }\n"
	}
	script := `
class Store { removeItem(key) { delete this[key]; } }
const BOARD_VOICE_DATABASE_NAME = "voices", DRIVE_DRAFT_DATABASE_NAME = "draft";
const window = { localStorage: new Store(), sessionStorage: new Store(), indexedDB: { deleteDatabase() { const request = {}; queueMicrotask(() => request.onsuccess()); return request; } } };
let driveDraft = null, uploadPercent = null, stored = async () => null, voices = 0;
const readStoredDriveDraft = () => stored(), countBoardVoices = async () => voices;
` + src + `
(async () => {
  const asks = {};
  window.localStorage["c3-login-next"] = "/";
  asks.nothing = await keepsUnsent();
  stored = async () => ({ clientID: "another tab's" });
  asks.draft = await keepsUnsent();
  stored = async () => { throw new Error("no storage"); };
  asks.unreadable = await keepsUnsent();
  voices = 1;
  asks.voice = await keepsUnsent();
  voices = 0;
  for (const name of ["localStorage", "sessionStorage"]) {
    window[name]["c3-upload:/board/plan:1"] = "{}";
    asks[name] = await keepsUnsent();
    uploadPercent = 40;
    asks[name + " under way"] = await keepsUnsent();
    uploadPercent = null;
    await forgetUnsent();
    asks[name + " after"] = Object.keys(window[name]).join();
  }
  require("node:assert").deepStrictEqual(asks, { nothing: false, draft: true, unreadable: false, voice: true,
    localStorage: true, "localStorage under way": false, "localStorage after": "c3-login-next",
    sessionStorage: true, "sessionStorage under way": false, "sessionStorage after": "" });
})();
`
	if output, err := exec.Command(nodePath, "-e", script).CombinedOutput(); err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
}
