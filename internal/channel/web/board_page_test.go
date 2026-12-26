package web

import (
	"encoding/json"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/channel"
)

func readPage(t *testing.T, name string) string {
	t.Helper()
	contents, err := pages.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(contents)
}

// The shell writes agent and page strings (title, holder, notices, the chat's
// title, line, quick answers and thread) only as text: the only DOM properties
// it assigns are on this list, its URL sinks are the frame's own page URL and
// its player's board audio, and it calls no HTML or code sink.
func TestShellWritesAgentStringsOnlyToAllowedSinks(t *testing.T) {
	shell := readPage(t, "board.js")
	// Allowed property sinks are shell-only non-HTML properties: text, ARIA/form state, canvas 2D drawing
	// (lineCap/lineJoin/lineWidth/fillStyle/strokeStyle), lazy image hints (loading/decoding/alt — shell constants only),
	// SSE media flags (has_media/media_mime) on log entries, and a big file's own record (fingerprint/over/end/messageID/row/registered).
	allowed := map[string]bool{"textContent": true, "title": true, "hidden": true, "mode": true, "src": true, "typing": true, "holder": true, "rev": true,
		"disabled": true, "ariaPressed": true, "checked": true, "value": true, "placeholder": true, "scrollTop": true, "ariaLabel": true,
		"ariaBusy": true, "width": true, "height": true, "fillStyle": true, "ariaExpanded": true, "lineWidth": true, "lineJoin": true, "lineCap": true,
		"strokeStyle": true, "lineDashOffset": true, "srcObject": true, "muted": true, "playsInline": true, "preload": true, "ariaControlsElements": true,
		"loading": true, "decoding": true, "alt": true, "has_media": true, "media_mime": true, "href": true, "download": true, "ariaLive": true,
		"fingerprint": true, "over": true, "end": true, "messageID": true, "row": true, "registered": true}
	for _, match := range regexp.MustCompile(`\.([A-Za-z_$][\w$]*)\s*=[^=]`).FindAllStringSubmatch(shell, -1) {
		if !allowed[match[1]] {
			t.Errorf("board.js assigns .%s, which is not an allowed sink", match[1])
		}
	}
	// .src assignments are strictly: (1) player's board audio, (2) tray blob preview, (3) applyMediaSrc (checked shell
	// blob: or /board/{name}/media/<positive-int>), and (4) the frame's own page URL.
	if sources := regexp.MustCompile(`\.src\s*=[^=][^\n]*`).FindAllString(shell, -1); strings.Join(sources, " ") != ".src = `${base}/audio/${name}`; .src = url; .src = url; .src = pageURL();" {
		t.Errorf("board.js .src assignments = %q, want only the player's board audio, tray preview, applyMediaSrc and the frame's own page URL", sources)
	}
	applyMedia := functionBody(t, shell, "function applyMediaSrc(")
	if !strings.Contains(applyMedia, "const isMedia = url.startsWith(`${base}/media/`) && /^[1-9]\\d*$/.test(url.slice(base.length + 7));") ||
		!strings.Contains(applyMedia, `if (!url || (!url.startsWith("blob:") && !isMedia)) return false;`) ||
		!strings.Contains(applyMedia, "img.src = url;") {
		t.Error("applyMediaSrc does not restrict image .src strictly to shell blob: URLs or numeric /media/{id}")
	}
	// A tray preview's URL is a blob: URL of the owner's own file, made by the shell; a stream comes only from the camera.
	if calls := regexp.MustCompile(`\bpreview\([^)]*\)`).FindAllString(shell, -1); strings.Join(calls, " ") != `preview(tag, url) preview(kind === "image" ? "img" : "video", item.url)` ||
		!strings.Contains(functionBody(t, shell, "function addToTray("), `url: /^(image|video|audio)\//.test(file.type) ? URL.createObjectURL(file) : ""`) {
		t.Errorf("board.js previews %q, want only the tray's blob: URLs of the owner's files", calls)
	}
	if streams := regexp.MustCompile(`\.srcObject\s*=[^=][^\n]*`).FindAllString(shell, -1); strings.Join(streams, " ") != ".srcObject = stream; .srcObject = null;" {
		t.Errorf("board.js .srcObject assignments = %q, want only the camera's stream", streams)
	}
	// .href and .download assignments are strictly inside downloadBlob(), which creates a local blob: URL from a shell-owned Blob only.
	if hrefs := regexp.MustCompile(`\.href\s*=[^=][^\n]*`).FindAllString(shell, -1); strings.Join(hrefs, " ") != ".href = url;" {
		t.Errorf("board.js .href assignments = %q, want only downloadBlob's local blob: URL", hrefs)
	}
	if downloads := regexp.MustCompile(`\.download\s*=[^=][^\n]*`).FindAllString(shell, -1); strings.Join(downloads, " ") != ".download = filename;" {
		t.Errorf("board.js .download assignments = %q, want only downloadBlob's filename", downloads)
	}
	dlFn := functionBody(t, shell, "function downloadBlob(")
	if !strings.Contains(dlFn, "if (!(blob instanceof Blob)) return;") ||
		!strings.Contains(dlFn, "const url = URL.createObjectURL(blob);") ||
		!strings.Contains(dlFn, "link.href = url;") ||
		!strings.Contains(dlFn, "link.download = filename;") {
		t.Error("downloadBlob does not restrict .href/.download strictly to a local Blob object URL")
	}
	if strings.Contains(shell, "toFrame({ c3: \"voice\", voice })") {
		t.Error("board.js hands raw upload objects (containing Blob/clientId) to the sandboxed frame instead of frameVoice()")
	}
	for _, sink := range []string{"inner" + "HTML", "outer" + "HTML", "insertAdjacent", "document.write", "eval(", "Function(", "srcdoc", "setAttribute", "location.assign", "location.replace", "location.reload", "location.href", "window.open", "createContextualFragment", "setTimeout(\"", "setTimeout('", "setTimeout(`"} {
		if strings.Contains(shell, sink) {
			t.Errorf("board.js uses %q", sink)
		}
	}
	if regexp.MustCompile(`\blocation\s*=[^=]`).MatchString(shell) {
		t.Error("board.js navigates by assigning location")
	}
	// Its three style sinks take numbers only: place() puts its own mic and recording bar and the boxes over what the
	// pencil found (which take no taps), ringTo() sizes the ring behind its mics from the recording's loudness, and
	// shiftStage() translates #pencil-stage on scroll with rounded pixel numbers only.
	place := functionBody(t, shell, "function place(")
	shift := functionBody(t, shell, "function shiftStage(")
	if strings.Count(shell, ".style") != 3 || !strings.Contains(place, ".style.setProperty(side, `${Math.round(box[side])}px`)") ||
		!strings.Contains(functionBody(t, shell, "function ringTo("), `mic.style.setProperty("--level", level.toFixed(2));`) ||
		!strings.Contains(shift, "controls.pencilStage.style.setProperty(\"transform\", `translate3d(${Math.round(x)}px, ${Math.round(y)}px, 0)`);") {
		t.Error("board.js writes a style outside place(), ringTo() and shiftStage(), or one of them writes more than a number")
	}
	if calls := regexp.MustCompile(`\bringTo\([^)]*\)`).FindAllString(shell, -1); strings.Join(calls, " ") != "ringTo(ring) ringTo(0) ringTo(level)" {
		t.Errorf("board.js ringTo() calls = %q, want only the smoothed loudness and 0", calls)
	}
	if calls := regexp.MustCompile(`\bplace\([^)]*\)?\)`).FindAllString(shell, -1); strings.Join(calls, " ") != "place(controls.mic, mic) place(controls.recorder, recorderBox(frameBox, mic)) place(element, box) place(pick, pickBox(box, frameBox, offset))" ||
		!strings.Contains(functionBody(t, shell, "function drawVoice("), "const mic = micBox(frameBox);") {
		t.Errorf("board.js place() calls = %q, want only the mic at micBox, the bar at recorderBox and the pencil's boxes at pickBox", calls)
	}
	if html := readPage(t, "board.html"); !strings.Contains(html, "#pencil-ink, #pencil-picks {") || !regexp.MustCompile(`#pencil-ink, #pencil-picks \{[^}]*pointer-events: none;`).MatchString(html) {
		t.Error("the pencil's boxes take taps")
	}

	html := readPage(t, "board.html")
	if scripts := regexp.MustCompile(`<script[^>]*>`).FindAllString(html, -1); strings.Join(scripts, "") != `<script src="/board/assets/upload.js"><script src="/board/assets/board.js">` ||
		!strings.Contains(html, `<script src="/board/assets/upload.js"></script>`+"\n"+`<script src="/board/assets/board.js"></script>`) {
		t.Errorf("board.html scripts = %q, want only the upload engine's and the shell's, empty", scripts)
	}
	if regexp.MustCompile(`(?i)\son\w+\s*=`).MatchString(html) || strings.Contains(html, "://") || strings.Contains(html, "srcdoc") {
		t.Error("board.html carries an inline handler, an outside URL or srcdoc")
	}
	if frames := regexp.MustCompile(`<iframe[^>]*>`).FindAllString(html, -1); len(frames) != 1 || !strings.Contains(frames[0], `sandbox="allow-scripts"`) || strings.Contains(frames[0], " src=") {
		t.Errorf("board.html frames = %q, want one sandboxed frame whose src only the shell sets", frames)
	}
}

// The shell takes a message only from its sandboxed frame: that frame's window
// and the opaque origin ("null") of a sandbox without allow-same-origin.
func TestShellTakesMessagesOnlyFromItsSandboxedFrame(t *testing.T) {
	shell := readPage(t, "board.js")
	listeners := regexp.MustCompile(`addEventListener\("message", [^\n]*\n([^\n]*)`).FindAllStringSubmatch(shell, -1)
	if len(listeners) != 1 {
		t.Fatalf("board.js has %d message listeners, want one", len(listeners))
	}
	guard := strings.TrimSpace(listeners[0][1])
	if !strings.HasPrefix(guard, "if (event.source !== frame.contentWindow || event.origin !== \"null\" || ") || !strings.HasSuffix(guard, ") return;") {
		t.Fatalf("board.js message guard = %q, want the frame's window and the opaque origin checked first", guard)
	}
}

// The limits the shell checks before posting an act, and the quote limit the
// SDK clips a selection to, are the contract's.
func TestShellAndSDKUseTheContractLimits(t *testing.T) {
	if !strings.Contains(readPage(t, "board-sdk.js"), "const QUOTE_RUNES = "+strconv.Itoa(channel.BoardQuoteMaxRunes)+";") {
		t.Errorf("board-sdk.js QUOTE_RUNES differs from the contract's %d", channel.BoardQuoteMaxRunes)
	}
	shell := readPage(t, "board.js")
	want := map[string]int{
		"textRunes": channel.BoardTextMaxRunes, "quoteRunes": channel.BoardQuoteMaxRunes, "valueBytes": channel.BoardTapValueMaxBytes,
		"keepBytes": channel.BoardKeepMaxBytes, "logEntries": channel.BoardLogHistoryEntries, "fileBytes": boardFileLimit,
		"captionBytes": boardFileCaptionBytes,
	}
	for name, limit := range want {
		match := regexp.MustCompile(name + `: (\d+)(?: << (\d+))?`).FindStringSubmatch(shell)
		if match == nil {
			t.Errorf("board.js has no %s limit", name)
			continue
		}
		value, _ := strconv.Atoi(match[1])
		if match[2] != "" {
			shift, _ := strconv.Atoi(match[2])
			value <<= shift
		}
		if value != limit {
			t.Errorf("board.js %s = %d, contract says %d", name, value, limit)
		}
	}
	if !strings.Contains(shell, "const PART = /"+channel.BoardPartPattern+"/;") {
		t.Errorf("board.js part pattern differs from %s", channel.BoardPartPattern)
	}
}

// C3 inlines the SDK into a <script> element, so its source must not end or
// comment out that element.
func TestSDKCanBeInlinedAsTheFirstScript(t *testing.T) {
	sdk := strings.ToLower(readPage(t, "board-sdk.js"))
	for _, breaker := range []string{"</script", "<!--"} {
		if strings.Contains(sdk, breaker) {
			t.Errorf("board-sdk.js contains %q", breaker)
		}
	}
}

// The starter a new board's attach carries is parts plus one c3.threads()
// call, with nothing the frame blocks or the lint warns about.
func TestStarterIsPartsAndOneThreadsCall(t *testing.T) {
	starter := readPage(t, "board-starter.html")
	if scripts := regexp.MustCompile(`(?s)<script[^>]*>(.*?)</script>`).FindAllStringSubmatch(starter, -1); len(scripts) != 1 || strings.TrimSpace(scripts[0][1]) != "c3.threads();" {
		t.Fatalf("starter scripts = %q, want one c3.threads() call", scripts)
	}
	parts := regexp.MustCompile(`<(\w+)[^>]*\sdata-c3-part="([^"]*)"`).FindAllStringSubmatchIndex(starter, -1)
	if len(parts) < 2 {
		t.Fatalf("starter has %d parts, want at least two", len(parts))
	}
	seen := map[string]bool{}
	for _, part := range parts {
		tag, address := starter[part[2]:part[3]], starter[part[4]:part[5]]
		if !channel.IsValidBoardPart(address) || seen[address] {
			t.Errorf("starter part address %q is invalid or reused", address)
		}
		seen[address] = true
		end := strings.Index(starter[part[1]:], "</"+tag+">")
		if end < 0 || strings.Contains(starter[part[1]:part[1]+end], "<script") {
			t.Errorf("starter part %q is unclosed or holds a script", address)
		}
	}
	for _, blocked := range []string{"://", "localStorage", "sessionStorage", "fetch(", "XMLHttpRequest", "<form", "target="} {
		if strings.Contains(starter, blocked) {
			t.Errorf("starter contains %q", blocked)
		}
	}
}

// Only the shell opens the microphone and the camera, and only from a real
// tap (or hold) on one of its own buttons: the frame gets neither, and no
// frame message reaches the recorder or the camera (the page can only name
// the part it is on).
func TestOnlyTheShellsOwnButtonOpensTheMicrophone(t *testing.T) {
	shell := readPage(t, "board.js")
	if strings.Count(shell, "getUserMedia(") != 3 || !strings.Contains(functionBody(t, shell, "async function startRecording("), "getUserMedia(") ||
		!strings.Contains(functionBody(t, shell, "async function startCameraStream("), "getUserMedia({ video:") ||
		!strings.Contains(functionBody(t, shell, "async function recordVideo("), "getUserMedia({ audio:") {
		t.Fatal("board.js opens the microphone or the camera outside startRecording, startCameraStream and recordVideo")
	}
	// startRecording runs only from beginTalk, which runs from onMicTap after its isTrusted check, or from a hold
	// that onMicPress times only for a trusted press.
	tap, press := functionBody(t, shell, "function onMicTap("), functionBody(t, shell, "function onMicPress(")
	trusted := strings.Index(tap, "if (!event.isTrusted || press?.isHold) return;")
	if starts := regexp.MustCompile(`startRecording\(\)`).FindAllStringIndex(shell, -1); len(starts) != 2 || !strings.Contains(functionBody(t, shell, "function beginTalk("), "startRecording()") {
		t.Fatalf("startRecording is called %d times; want once, from beginTalk", len(starts)-1)
	}
	if talks := regexp.MustCompile(`beginTalk\([^)]*\)`).FindAllString(shell, -1); strings.Join(talks, " ") != "beginTalk(event.currentTarget) beginTalk(mic) beginTalk(mic)" ||
		trusted < 0 || strings.Index(tap, "beginTalk(event.currentTarget)") < trusted ||
		!strings.Contains(press, "micPress = event.isTrusted ? { mic: event.currentTarget, at: pressTime(event) } : null;") ||
		!strings.Contains(press, "if (!micPress || event.button > 0 || recording || micPress.at < micSettlesAt(micPress.mic) || isShadowPress || !canRecord) return;") {
		t.Fatalf("beginTalk calls %q: want only a trusted tap (onMicTap) or a trusted, settled hold (onMicPress)", talks)
	}
	if strings.Count(shell, "onMicTap") != 2 || !strings.Contains(shell, `for (const mic of [controls.mic, controls.chatMic, controls.magicMic]) {
    mic.addEventListener("pointerdown", onMicPress);
    mic.addEventListener("click", onMicTap);`) {
		t.Error("onMicTap is reached from something other than the shell's three mic buttons' clicks")
	}
	// The camera opens only from a trusted tap on the shell's own camera buttons, and the shutter takes only a trusted click.
	if calls := regexp.MustCompile(`[^\n]*\bopenCamera\(\)[^\n]*`).FindAllString(shell, -1); len(calls) != 3 {
		t.Errorf("openCamera() appears %d times, want its definition and two trusted taps", len(calls))
	} else {
		for _, call := range calls[1:] {
			if !strings.Contains(call, "if (event.isTrusted") {
				t.Errorf("the camera opens without a trusted tap: %q", strings.TrimSpace(call))
			}
		}
	}
	if !strings.Contains(functionBody(t, shell, "function onShutter("), "if (!event.isTrusted || !camera?.stream) return undefined;") ||
		strings.Count(shell, "onShutter") != 2 {
		t.Error("the shutter takes an untrusted click, or is reached from elsewhere")
	}
	handler := functionBody(t, shell, "async function onFrameMessage(")
	for _, recorder := range []string{"startRecording", "recording", "getUserMedia", "MediaRecorder", "upload(", "Camera", "camera", "beginTalk", "Tray"} {
		if strings.Contains(handler, recorder) {
			t.Errorf("a frame message reaches %q", recorder)
		}
	}
	frame := regexp.MustCompile(`<iframe[^>]*>`).FindString(readPage(t, "board.html"))
	if strings.Contains(frame, "allow=") || strings.Contains(frame, "allow-same-origin") {
		t.Errorf("board.html frame %q delegates a permission or its origin", frame)
	}
}

// Spoken replies play in the shell, never the frame: the page names only a
// reply's id (a positive integer), the player takes only this board's audio
// (a token C3 gave, checked, or the silent unlock clip), and starting the mic
// stops it first.
func TestOnlyTheShellPlaysRepliesAndThePageNamesOnlyAnID(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "async function onFrameMessage("), "const problem = speakForPage(value, true);") ||
		!strings.Contains(functionBody(t, shell, "function speakForPage("), "if (id !== null && !(Number.isSafeInteger(id) && id > 0)) return \"invalid\";") {
		t.Error("a speak message reaches the player without its id checked")
	}
	if calls := regexp.MustCompile(`playAudio\([^)]*\)`).FindAllString(shell, -1); strings.Join(calls, " ") != `playAudio(token) playAudio(name) playAudio("unlock")` ||
		!strings.Contains(functionBody(t, shell, "async function fetchSpeech("), "/^[0-9a-f]{32}$/.test(body.token)") {
		t.Errorf("playAudio calls = %q, want only a checked token from C3 and the unlock clip", calls)
	}
	if !strings.Contains(functionBody(t, shell, "async function startRecording("), "stopSpeech(); // recording and speaking never overlap") ||
		!strings.Contains(functionBody(t, shell, "async function playNext("), "if (speaking || recording || isAudioBlocked") {
		t.Error("the mic and the player can overlap")
	}
	if !strings.Contains(readPage(t, "board.html"), `<audio id="player" preload="auto" hidden></audio>`) {
		t.Error("board.html has no player of the shell's own")
	}
	if sdk := readPage(t, "board-sdk.js"); !strings.Contains(sdk, `const speak = (id) => request("speak", { value: id ?? null });`) || strings.Contains(sdk, "fetch(") {
		t.Error("board-sdk.js does not ask the shell to speak, or reaches for the network itself")
	}
}

// What the page asks c3.speak for never shows a notice: the page hears its
// own refusals and failures (the promise, c3.on("speech")), so a page can't
// lay a notice over the shell's controls (the docked mic and its Cancel sit in
// the notice's band) or put one in place of C3's own. A reply the owner asked
// for stays theirs when the page asks for it again, and a page's read the
// browser blocked doesn't keep C3's own read-aloud from saying so.
func TestWhatThePageAsksToHearShowsNoNotice(t *testing.T) {
	shell := readPage(t, "board.js")
	page := functionBody(t, shell, "function speakForPage(")
	if !strings.Contains(page, `if (!isPages) notify("Stop recording to listen.", false);`) ||
		!strings.Contains(functionBody(t, shell, "function endSpeech("), "if (error && !isPages) notify(") ||
		!strings.Contains(functionBody(t, shell, "async function playNext("), "if (!entry.isPages) notify(SPEECH_BLOCKED);") {
		t.Error("the page's c3.speak can show a notice")
	}
	if !strings.Contains(page, "const isOwners = !isPages || [speaking, ...speechQueue].some((entry) => entry?.id === id && !entry.isPages);") ||
		!strings.Contains(page, "queueSpeech(id, !isOwners);") {
		t.Error("the page asking again for the owner's reply makes it the page's, and its failure silent")
	}
	queue := functionBody(t, shell, "function queueSpeech(")
	if !strings.Contains(queue, "speechQueue.push({ id, audio: fetchSpeech(id), isPages });") || !strings.Contains(queue, "if (isAudioBlocked && !isPages) notify(SPEECH_BLOCKED);") {
		t.Error("a reply C3 reads aloud after the page's blocked read waits without a word")
	}
	if strings.Count(shell, "notify(SPEECH_BLOCKED)") != 2 || strings.Count(shell, "speakForPage(") != 4 {
		t.Error("a notice or a speak path the pins above don't cover")
	}
}

// The narration card fades narrationMs after it is done (its answer, or C3's
// refusal), and only the owner hearing its answer holds it: the playing state
// of the card's own reply, from an entry the page didn't start. tellSpeech
// moves the fade only when that begins or ends, and nothing else restarts a
// done card's fade (an edit, a reconnect, the page's c3.speak of any id), so
// the page can't keep a card, a false "Not sent" say, on screen.
func TestOnlyTheOwnersHearingHoldsTheCard(t *testing.T) {
	shell := readPage(t, "board.js")
	tell := functionBody(t, shell, "function tellSpeech(")
	if !strings.Contains(tell, `heardReply = phase === "playing" && !speaking?.isPages ? id : 0;`) ||
		!strings.Contains(shell, "const isNarrationHeld = () => Boolean(narration?.reply) && heardReply === narration.reply;") ||
		!strings.Contains(tell, "if (narration && isNarrationHeld() !== wasHeld) scheduleFade();") {
		t.Error("the card's fade moves with speech other than the owner hearing its answer")
	}
	if !strings.Contains(functionBody(t, shell, "function scheduleFade("), "if (fadeKey && !isNarrationHeld()) narrationTimer = setTimeout(hideNarration, PENCIL.narrationMs);") {
		t.Error("a done card's fade waits on something other than the owner hearing its answer")
	}
	draw := functionBody(t, shell, "function drawNarration(")
	if strings.Contains(draw, "clearTimeout(narrationTimer)") || !strings.Contains(draw, "if (done !== fadeKey) {") ||
		strings.Contains(functionBody(t, shell, "function drawNarrationPlay("), "scheduleFade") {
		t.Error("a redraw of the card restarts its fade")
	}
	if calls := strings.Count(shell, "scheduleFade();"); calls != 2 {
		t.Errorf("scheduleFade is called from %d places, want 2 (the card becoming done, the owner's hearing)", calls)
	}
}

// During a docked recording the mic and its Cancel stay where the recording
// began: micBox reads the dock the recording took at its start, and the
// page's later docks (still kept in composer) apply when it ends. So the page
// can neither move Cancel under the owner's finger nor keep the mic's send
// waiting by moving it.
func TestADockedRecordingKeepsItsDock(t *testing.T) {
	shell := readPage(t, "board.js")
	start := functionBody(t, shell, "async function startRecording(")
	if !strings.Contains(start, "const opening = { part, started: performance.now(), isOpening: true, dock: composer.dock, stop: () => {") ||
		!strings.Contains(start, "recording = record(part, stream, opening.dock);") ||
		!strings.Contains(functionBody(t, shell, "function record("), "const handle = { part, started, isOpening: false, sel, dock, stop: finish };") {
		t.Error("a recording doesn't keep the dock it began with")
	}
	if !strings.Contains(functionBody(t, shell, "function micBox("), "const dock = (recording ? recording.dock : composer.dock) ?? corner;") {
		t.Error("the page's dock moves a recording's mic and Cancel")
	}
}

// The status panel's Close is "Make read-only", and its confirm says what it does.
func TestMakeReadOnlySaysItIsForGood(t *testing.T) {
	panel := regexp.MustCompile(`<div id="panel" popover>.*?</div>`).FindString(readPage(t, "board.html"))
	if !strings.Contains(panel, `<button id="close" type="button" hidden>Make read-only</button>`) {
		t.Error("board.html's status panel has no close button labelled Make read-only")
	}
	if !strings.Contains(readPage(t, "board.js"), `confirm("This makes the board read-only for good.")`) {
		t.Error("board.js does not confirm that read-only is for good")
	}
}

// The page fills the window: no strip over it and no bar under it. C3's own
// state is a small circle over its top-right corner, whose panel names the
// board and the live session, and a notice is a toast under the circle.
func TestShellIsTheFrameAndAStatusCircle(t *testing.T) {
	html := readPage(t, "board.html")
	body := html[strings.Index(html, "<body>"):]
	if strings.Contains(html, "<header") || strings.Contains(html, "<footer") || !strings.HasPrefix(body, "<body>\n<iframe id=\"page\"") {
		t.Error("board.html draws a bar around the frame, or the frame is not the body's first element")
	}
	if !regexp.MustCompile(`#page \{[^}]*width: 100%; height: 100%;`).MatchString(html) || !strings.Contains(html, "body { height: 100dvh; overflow: hidden; }") {
		t.Error("board.html's frame does not fill the window")
	}
	status := regexp.MustCompile(`<button id="status"[^>]*>`).FindString(html)
	panel := regexp.MustCompile(`<div id="panel" popover>.*?</div>`).FindString(html)
	if !strings.Contains(status, `popovertarget="panel"`) || !strings.Contains(panel, `id="title"`) || !strings.Contains(panel, `id="session"`) || !strings.Contains(panel, `id="notice"`) {
		t.Errorf("board.html status circle %q and panel %q: want the circle to open a panel naming the board, the session and the notice", status, panel)
	}
	if !strings.Contains(html, `<p id="toast" role="status" hidden></p>`) {
		t.Error("board.html has no toast for notices")
	}
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function receive("), "notify(data.text); // the shell only: never the frame") {
		t.Error("board.js does not keep a notice in the shell")
	}
}

// A page names where its Send sits, but can't use that to hide C3's own
// controls: a malformed spot is refused, and the mic is a circle of a fixed
// size range, kept inside the frame's visible box with its row below the
// status circle, so the recording bar beside it can't meet the circle either.
func TestPageCannotPlaceTheMicOverTheShellsOwnControls(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(shell, "const MIC = { minPx: 44, maxPx: 56,") {
		t.Error("board.js mic size range is not 44 to 56 px")
	}
	read := functionBody(t, shell, "function readComposer(")
	if !strings.Contains(read, `every((side) => Number.isFinite(dock[side]))`) || !strings.Contains(read, `typeof hasText !== "boolean"`) {
		t.Error("readComposer takes a spot or text state without checking it")
	}
	box := functionBody(t, shell, "function micBox(")
	for _, clamp := range []string{
		"const size = clamp(Math.min(dock.width, dock.height), MIC.minPx, MIC.maxPx);",
		"const left = clamp(frameBox.left + dock.x + (dock.width - size) / 2, view.left, view.right - size);",
		"let top = clamp(frameBox.top + dock.y + (dock.height - size) / 2, view.top, view.bottom - size);",
		"const circleBottom = controls.status.getBoundingClientRect().bottom + MIC.marginPx;",
		"if (top < circleBottom) top = circleBottom;",
	} {
		if !strings.Contains(box, clamp) {
			t.Errorf("micBox lacks %q", clamp)
		}
	}
	if !strings.Contains(functionBody(t, shell, "async function onFrameMessage("), "const next = readComposer({ value, dock, hasText });") {
		t.Error("a focus message reaches the composer without readComposer")
	}
}

// A page chooses when the chat sheet opens and, for a page that draws its own
// chat, where the docked mic sits. So a press on a mic counts only if it went
// down on that mic at least 500 ms after that mic appeared or last moved: a
// press that began earlier, or elsewhere, never starts a recording. Each mic
// waits on its own, so the page moving its docked mic never holds the
// toolbar's or the sheet's (no call settles every mic at once).
func TestAMicPressCountsOnlyIfItBeganOnTheSettledMic(t *testing.T) {
	shell := readPage(t, "board.js")
	settle := functionBody(t, shell, "function settleMic(")
	if !strings.Contains(shell, "const MIC_SETTLE_MS = 500;") || !strings.Contains(settle, "function settleMic(...mics) {") ||
		!strings.Contains(settle, "afterPaint(() => { if (micSettles.get(mic) === wait) micSettles.set(mic, { at: performance.now() + MIC_SETTLE_MS }); });") ||
		!strings.Contains(shell, "const micSettlesAt = (mic) => micSettles.get(mic)?.at ?? 0;") {
		t.Fatal("board.js has no 500 ms settle time of each mic's own")
	}
	if calls := regexp.MustCompile(`settleMic\(([^)]*)\)`).FindAllStringSubmatch(shell, -1); len(calls) != 6 {
		t.Errorf("settleMic appears %d times, want its definition and five calls", len(calls))
	} else {
		for _, call := range calls[1:] {
			if !strings.HasPrefix(call[1], "controls.") {
				t.Errorf("settleMic(%s) doesn't name the mics it settles", call[1])
			}
		}
	}
	if !strings.Contains(functionBody(t, shell, "function onMicPress("), "micPress = event.isTrusted ? { mic: event.currentTarget, at: pressTime(event) } : null;") ||
		!strings.Contains(shell, `for (const mic of [controls.mic, controls.chatMic, controls.magicMic]) {
    mic.addEventListener("pointerdown", onMicPress);`) {
		t.Error("a mic press isn't timed when it goes down")
	}
	if !strings.Contains(functionBody(t, shell, "function drawMagic("), "if (wasHidden && !controls.magic.hidden) settleMic(controls.magicMic);") {
		t.Error("the toolbar's mic takes a tap right after the toolbar comes into view")
	}
	if !strings.Contains(functionBody(t, shell, "function onMicTap("), "if (press ? press.mic !== event.currentTarget || press.at < micSettlesAt(press.mic) : event.detail !== 0) return;") {
		t.Error("a tap on the mic is judged by something other than where and when its press began")
	}
	if !strings.Contains(functionBody(t, shell, "function drawVoice("), "if (spot !== placedMic) settleMic(controls.mic); // it appeared or the page moved it") {
		t.Error("the docked mic takes a tap right after it appears or moves")
	}
	if !strings.Contains(functionBody(t, shell, "function openChat("), "if (isNew || isReshaped) settleSheet(isNew);") ||
		!strings.Contains(functionBody(t, shell, "function settleSheet("), "settleMic(controls.chatMic);") ||
		!strings.Contains(functionBody(t, shell, "function drawComposer("), "if (wasMicHidden && !controls.chatMic.hidden) settleMic(controls.chatMic);") {
		t.Error("the chat sheet's mic takes a tap right after the sheet opens or the mic comes back")
	}
}

// The same holds for every button in the chat sheet (Send, a quick answer, a
// proposal's Approve): the page chooses when the sheet opens and can reshape
// it, so a click counts only from a press that began on that button once the
// sheet had sat still, and the page reshaping it, or its own act redrawing the
// thread, starts the wait again. Only a chat the owner opened takes the keyboard.
func TestASheetButtonTakesOnlyASettledPress(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function settleSheet("), "sheetSettlesAt = performance.now() + MIC_SETTLE_MS;") ||
		!strings.Contains(functionBody(t, shell, "function isSettledPress("), "return press.key === (pressKeys.get(button) ?? button) && press.at >= sheetSettlesAt;") ||
		!strings.Contains(functionBody(t, shell, "function isSettledPress("), "if (event.detail === 0) return performance.now() >= sheetSettlesAt;") ||
		!strings.Contains(functionBody(t, shell, "function isSettledPress("), "if (!press) return false;") {
		t.Fatal("a sheet button's click isn't judged by where and when its press began")
	}
	// A press on the box or the thread is spent there, or a later keyboard click on a button would be judged by it.
	if !strings.Contains(shell, `if (!button) { sheetPress = null; return; }`) {
		t.Error("a press off the sheet's buttons outlives its click")
	}
	// A change to the viewport moves the bottom-anchored sheet and toolbar: any change settles them again, judged
	// against the viewport the last event left whether or not the sheet was open.
	if !strings.Contains(shell, `addEventListener("resize", onViewportMove);`) ||
		!strings.Contains(shell, `globalThis.visualViewport?.addEventListener("resize", onViewportMove);`) ||
		!strings.Contains(shell, `if (chat) settleSheet();
    else settleMic(controls.mic, controls.magicMic);`) || strings.Contains(shell, "isShellPointerDown") {
		t.Error("the sheet or the toolbar doesn't settle when the viewport changes")
	}
	// Enter in the box waits out a change the page made to the open sheet (a swapped quote, say).
	if !strings.Contains(functionBody(t, shell, "function settleSheet("), "if (!isOpening) { sheetChangesSettleAt = Infinity; isChangePending = true; }") ||
		!strings.Contains(functionBody(t, shell, "function settleSheet("), "if (isChangePending) sheetChangesSettleAt = sheetSettlesAt;") ||
		!strings.Contains(shell, "if (performance.now() < sheetChangesSettleAt) return;") {
		t.Error("Enter sends right after the page changes the open sheet")
	}
	// A page that shares the shell's thread can't spend the wait by holding the thread busy: the wait starts once a
	// frame showing the change has been drawn, a press is timed by its own input time, and a press that comes before
	// the viewport's resize event is judged against the viewport as it stands.
	if !strings.Contains(shell, "const afterPaint = (run) => requestAnimationFrame(() => requestAnimationFrame(run));") ||
		!strings.Contains(functionBody(t, shell, "function settleSheet("), "sheetSettlesAt = Infinity;") ||
		!strings.Contains(functionBody(t, shell, "function settleMic("), "const wait = { at: Infinity };") ||
		!strings.Contains(shell, "const pressTime = (event) => Math.min(performance.now(), event.timeStamp);") ||
		!strings.Contains(shell, `addEventListener("pointerdown", onViewportMove, true);`) ||
		!strings.Contains(shell, "let viewportSeen = viewportNow();") {
		t.Error("a page holding the shell's thread busy can spend the settle time before the change is drawn")
	}
	if !strings.Contains(shell, `controls.chat.addEventListener("click", (event) => {
    const button = event.target.closest?.("button");
    if (!button) { sheetPress = null; return; } // a press on the box or the thread is spent here
    if (isSettledPress(event, button)) return;
    event.stopImmediatePropagation();`) {
		t.Error("the sheet's buttons aren't all guarded before their own listeners run")
	}
	open := functionBody(t, shell, "function openChat(")
	for _, rule := range []string{
		"const isReshaped = !isNew && sheetShape() !== shape;",
		"if (!isNew && chat.isCommand && !isOwners) return \"\";",
		"if (isNew && isFocused && !isTouch() && !state.closed) controls.chatText.focus();",
	} {
		if !strings.Contains(open, rule) {
			t.Errorf("openChat lacks %q", rule)
		}
	}
	if !strings.Contains(functionBody(t, shell, "function receive("), "if (data.from_page && data.part === chat?.part) settleSheet();") {
		t.Error("the page's own act redraws the open sheet without a new wait")
	}
	// C3's narration card going (a tap on its close, its fade at a time the page can tell) uncovers what the page chose
	// to put under it: the sheet's buttons, its docked mic and that mic's Cancel. A press where the card lay waits
	// (TestTheCardsShadowDropsAPressWhereItLay); nothing else does.
	if hide := functionBody(t, shell, "function hideNarration("); !strings.Contains(hide, `if (narration && !controls.narration.hidden) {
      const gone = cardGone = { box: controls.narration.getBoundingClientRect(), at: Infinity };
      afterPaint(() => { if (cardGone === gone) cardGone = { ...gone, at: performance.now() + MIC_SETTLE_MS }; });`) || strings.Contains(hide, "settle") {
		t.Error("the card's going doesn't cast its shadow where it lay, or makes buttons elsewhere wait")
	}
	// The page chooses when its crop comes and the network when its upload fails: each redraw of the reply bar they
	// cause waits again. A thread picture's box is fixed before it loads, so its row never grows when it lands.
	crop, upload := functionBody(t, shell, "function onPencilCrop("), functionBody(t, shell, "function sendCrop(")
	if !strings.Contains(crop, "drawComposer();\n        settleSheet();") ||
		!strings.Contains(upload, "drawComposer();\n            settleSheet();") {
		t.Error("the page's crop, or its failed upload, reshapes the reply bar without a new wait")
	}
	if !strings.Contains(readPage(t, "board.html"), ".chat-media { display: block; width: 220px; height: 165px;") {
		t.Error("a thread picture's box isn't fixed before it loads")
	}
	// A selection's row gains that box when C3 has stored its crop, on the network's timing or the page's: in a thread
	// that shows, the sheet waits again.
	if !strings.Contains(upload, "if (patchChatRow(id) && isGained) settleSheet();") ||
		!strings.Contains(functionBody(t, shell, "function receive("), "if (isGained && !isBatching && patchChatRow(data.id)) settleSheet();") ||
		!strings.Contains(functionBody(t, shell, "function patchChatRow("), `return controls.chat.dataset.mode === "thread";`) {
		t.Error("a selection's row gains its picture in a thread that shows without a new wait")
	}
	// A selection C3 refused: a recording on its part ends, cancelled; its bar shuts (or, shown as the part's thread, waits
	// again), and no command goes without it.
	if !strings.Contains(functionBody(t, shell, "async function finishPencil("), "drawComposer();\n            settleSheet();") ||
		!strings.Contains(functionBody(t, shell, "async function finishPencil("), "if (isRecording) {\n          refusalsTold.add(sel);\n          recording.stop(true);") ||
		!strings.Contains(functionBody(t, shell, "async function resolveSelectionRef("), "if (posted?.error) return { error: posted.error };") ||
		!strings.Contains(functionBody(t, shell, "async function sendText("), "return tracked(part, isCommand, Promise.resolve({ error: resolved.error }));") {
		t.Error("a refused selection leaves its bar as it was, or its command goes without it")
	}
	// The refusal's notice says why and that the recording was cancelled; a part held for the selection doesn't
	// replace it with one of its own.
	if !strings.Contains(functionBody(t, shell, "async function upload("), `tellVoice({ ...voice, status: "not_sent", error: "selection" }, !refusalsTold.has(sel));`) {
		t.Error("a part held for a refused selection hides the refusal's notice")
	}
	// It is told whether or not its shape is still drawn: Escape and the page's reload put the shape down and keep the
	// bar and its selection; a recording into it that outlived it still ends, and the open bar it changes waits again.
	finish := functionBody(t, shell, "async function finishPencil(")
	if !strings.Contains(finish, "if (selected?.key === key) {\n        if (isMine()) stopPencil();") ||
		!strings.Contains(finish, "} else if (recording?.sel === sel) {") ||
		!strings.Contains(functionBody(t, shell, "function record("), "const handle = { part, started, isOpening: false, sel, dock, stop: finish };") {
		t.Error("a refused selection whose shape was put down is never told, and a recording into it goes on")
	}
	if !strings.Contains(finish, "recording.stop(true);\n        if (chat?.part === part) settleSheet();") {
		t.Error("a recording into a refused selection ends in the open bar without a new wait")
	}
}

// The narration card's shadow: only hideNarration casts it (the page can't),
// and a primary press that began inside the box where the card lay, before
// MIC_SETTLE_MS after the paint without it, is dropped at its click on the
// window's capture, before the sheet's guard and every shell button (a mic,
// Cancel), and starts no hold. The verdict is spent on that click; a keyboard
// or assistive click (detail 0) isn't judged by it.
func TestTheCardsShadowDropsAPressWhereItLay(t *testing.T) {
	shell := readPage(t, "board.js")
	if strings.Count(shell, "cardGone = {") != 2 || strings.Count(functionBody(t, shell, "function hideNarration("), "cardGone = {") != 2 {
		t.Error("something other than the card's going casts its shadow")
	}
	if !strings.Contains(shell, `addEventListener("pointerdown", (event) => {
    if (!event.isPrimary) return;
    const box = cardGone?.box;
    isShadowPress = event.isTrusted && event.button === 0 && Boolean(box) && pressTime(event) < cardGone.at
      && event.clientX >= box.left && event.clientX <= box.right && event.clientY >= box.top && event.clientY <= box.bottom;
  }, true);`) {
		t.Error("a press isn't judged against where the card lay and when it went")
	}
	if !strings.Contains(shell, `addEventListener("click", (event) => {
    if (event.detail === 0) return; // a key or assistive click: no press to judge
    const isDropped = isShadowPress;
    isShadowPress = false;
    if (!isDropped) return;
    sheetPress = null;
    clearTimeout(micPress?.timer);
    micPress = null;
    event.stopImmediatePropagation();
    event.preventDefault();
  }, true);`) {
		t.Error("a click whose press began in the card's shadow reaches a shell button")
	}
	if !strings.Contains(functionBody(t, shell, "function onMicPress("), "|| isShadowPress ||") {
		t.Error("a hold starts from a press in the card's shadow")
	}
}

// The page names the chat's part and may give a title, one line and quick
// answers, nothing more: each string is checked and clipped, each quick answer
// is a tap C3 would take, and they reach the sheet only as text.
func TestThePageGivesTheChatOnlyCheckedText(t *testing.T) {
	shell := readPage(t, "board.js")
	read := functionBody(t, shell, "function readChat(")
	for _, rule := range []string{
		`if (!(value === null || typeof value === "string" && PART.test(value) && value !== GENERAL) || ![title, ask, quote].every(isText)) return null;`,
		"new TextEncoder().encode(choice).length <= LIMITS.valueBytes",
		"choices.length > CHAT.choices",
		"title: clip(title ?? \"\", CHAT.titleRunes), ask: clip(ask ?? \"\", CHAT.askRunes)",
	} {
		if !strings.Contains(read, rule) {
			t.Errorf("readChat lacks %q", rule)
		}
	}
	if !strings.Contains(functionBody(t, shell, "async function onFrameMessage("), "const request = readChat(message);") {
		t.Error("a chat message reaches the sheet without readChat")
	}
	draw := functionBody(t, shell, "function drawChat(")
	if !strings.Contains(draw, "controls.chatAsk.textContent = chat.ask;") || !strings.Contains(draw, "element(\"button\", \"\", choice)") {
		t.Error("drawChat shows the page's line or quick answers other than as text")
	}
	if !strings.Contains(functionBody(t, shell, "function element("), "node.append(...children.filter(Boolean));") {
		t.Error("the chat's rows are not built from text nodes")
	}
}

// Only the agent's replies the owner hasn't seen badge the circle: a read mark
// per part, kept in this browser, and nothing else (waiting actions, notices)
// shows a dot. The panel lists the unread parts and shuts on a tap in the page.
func TestOnlyUnreadRepliesBadgeTheCircle(t *testing.T) {
	shell := readPage(t, "board.js")
	if strings.Count(shell, "controls.badge.hidden") != 1 || !strings.Contains(functionBody(t, shell, "function drawBadge("), "controls.badge.hidden = count === 0;") ||
		!strings.Contains(functionBody(t, shell, "function drawBadge("), "const items = unreadParts();") {
		t.Error("something other than the unread replies sets the circle's badge")
	}
	if !strings.Contains(functionBody(t, shell, "function unreadParts("), "entry.id <= Math.max(marks.from, marks.parts.get(entry.part) ?? 0)") ||
		!strings.Contains(shell, "const READ_KEY = `c3.board.read.${name}`;") {
		t.Error("unread is not counted from the read marks this browser keeps")
	}
	if !strings.Contains(functionBody(t, shell, "function markRead("), "if (document.hidden || !state || part !== readingPart) return;") ||
		!strings.Contains(shell, "const READ_AFTER_MS = 1000;") {
		t.Error("a reply counts as read before its chat has shown for a second in a visible tab")
	}
	html := readPage(t, "board.html")
	if !strings.Contains(html, `<ul id="unread"`) || !strings.Contains(html, `<button id="talk" type="button">`) {
		t.Error("the panel has no unread list or no Talk to the agent")
	}
}

// The panel shuts on a tap anywhere else through a clear shell layer over the
// frame, so the tap never reaches the page and the page can't shut the panel.
func TestThePanelShutsThroughTheShellsOwnLayer(t *testing.T) {
	shell, html := readPage(t, "board.js"), readPage(t, "board.html")
	if !strings.Contains(html, `<div id="shield" hidden></div>`) || !regexp.MustCompile(`#shield \{ position: fixed; z-index: 3; inset: 0; \}`).MatchString(html) ||
		!strings.Contains(shell, "controls.shield.hidden = !isPanelOpen;") {
		t.Error("no shell layer covers the frame while the panel is open")
	}
	if strings.Contains(shell, `addEventListener("blur"`) {
		t.Error("the panel still shuts when the shell loses focus, which the page can cause")
	}
}

// The page can shut or switch any chat (the owner's next words then go to the
// part on screen), but never opens the board-level chat, and its acts are
// marked.
func TestThePageSwitchesChatsButNeverOpensTheBoardLevelOne(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "async function onFrameMessage("), `: request.part === null ? closeChat() : openChat(request.part, request);`) ||
		strings.Contains(shell, `"owner"`) {
		t.Error("the page can't switch a chat the owner opened from the panel, so the sheet keeps the old thread")
	}
	if !strings.Contains(functionBody(t, shell, "function readChat("), "PART.test(value) && value !== GENERAL") {
		t.Error("the page can open the board-level chat")
	}
	if !strings.Contains(functionBody(t, shell, "async function onFrameMessage("), "await postAct({ ...body, from_page: true })") {
		t.Error("the page's acts reach C3 unmarked")
	}
}

// A cached thread row is drawn again when the first line it quotes changes
// (an edit, a transcript, the quoted line leaving the log).
func TestACachedRowRedrawsWhenItsQuoteChanges(t *testing.T) {
	shell := readPage(t, "board.js")
	signature := functionBody(t, shell, "function rowSignature(")
	if !strings.Contains(signature, "const quoted = answeredBy(entry, previous);") || !strings.Contains(signature, "${quoted ? firstLineOf(quoted) : \"\"}") ||
		!strings.Contains(functionBody(t, shell, "function answerable("), "const answered = answeredBy(entry, previous);") {
		t.Error("a cached row keeps the quote it was drawn with")
	}
}

// Every open of the board's stream reads /state again, the browser's own
// reconnects included, so replies missed during a drop are caught up (only the
// newest read aloud) and never taken as new ones.
func TestEveryStreamOpenReadsTheStateAgain(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function connect("), `stream.addEventListener("open", () => sync(stream));`) {
		t.Error("a reconnected stream's replayed lines are taken as new ones")
	}
	// A /state read answers for its own stream only while that stream is open: one that dropped again meanwhile is
	// read again when the browser reopens it, and the circle stays amber till then.
	if !strings.Contains(functionBody(t, shell, "async function sync("), "if (turn !== syncs || stream.readyState !== EventSource.OPEN) return;") {
		t.Error("a /state read turns the tab live though its stream dropped again")
	}
}

// While the stream is down or C3 refuses the tab, the circle stays amber:
// a redraw of the sheet or the status shows the last live state only once
// /state has been read again.
func TestTheCircleStaysOfflineUntilC3Answers(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function drawTypingIndicator("), `document.body.dataset.mode = isOffline ? "offline" :`) ||
		!strings.Contains(functionBody(t, shell, "function showOffline("), "isOffline = true;") ||
		!strings.Contains(functionBody(t, shell, "async function sync("), "isOffline = false;") {
		t.Error("a redraw turns the circle live while the stream is down")
	}
	// The panel's line says why as long as the dot does: a late redraw of the status (a page read, say) keeps it.
	if !strings.Contains(functionBody(t, shell, "function drawStatus("), "if (!isOffline) controls.session.textContent =") {
		t.Error("a redraw puts the live session back in the panel while the stream is down")
	}
}

// While a marked area is open on the part the next command answers it, so a
// Reply pick there is refused with a hint: taken silently it would show one
// message and answer another, and dropping the area for it could lose a drawing.
// A pick made before the area was marked doesn't show in the bar while C3 has
// yet to answer the area's POST: the bar is the area's from the stroke on.
// While the mic records, every part of the recording answers what the bar
// showed when it started, so a pick (the button or the swipe) is refused with
// a hint naming the recorder's own controls.
func TestAReplyPickWhileAnAreaIsMarkedIsRefused(t *testing.T) {
	shell := readPage(t, "board.js")
	reply := functionBody(t, shell, "function replyTo(")
	areaGuard := `if (selected?.part === chat.part) return notify("To answer a message, drop the marked area first.", false);`
	if !strings.Contains(reply, areaGuard) {
		t.Error("a Reply pick is taken while a marked area is open on the part")
	}
	recordingGuard := `if (recording) return notify("To answer a message, send or cancel the recording first.", false);`
	if !strings.Contains(reply, recordingGuard) || strings.Index(reply, recordingGuard) > strings.Index(reply, "replies.set(chat.part, id);") {
		t.Error("a Reply pick is taken while the mic records")
	}
	// Recording into a marked area, × is hidden: the hint to drop the area with
	// it would name a control that isn't there, so the recording's comes first.
	if strings.Index(reply, recordingGuard) > strings.Index(reply, areaGuard) {
		t.Error("a Reply pick while recording into a marked area is told to drop the area, whose × is hidden then")
	}
	if !strings.Contains(functionBody(t, shell, "function drawComposer("), "const answered = isPendingSelection && !selected.id ? undefined : answering(chat.part);") {
		t.Error("the reply bar shows an earlier pick while the marked area's POST is out")
	}
}

// Any send that went with the held selection (a command, a thread comment or
// tray, or a thread or docked voice note) spends the part's reply when that is
// the selection, also when C3 took the selection after a recording into it
// began (matched by key, since finishPencil replaces the selection object once
// C3 gives it an id). Otherwise a later send on the part goes as a second
// command on the old area, its crop included. In sentCommand it runs before
// closeChat, which lets go of the selection.
func TestACommandSpendsItsSelectionAsThePartsReply(t *testing.T) {
	shell := readPage(t, "board.js")
	spend := functionBody(t, shell, "function spendSelection(")
	if !strings.Contains(spend, "if (selected?.part === part && selected.id && replies.get(part) === selected.id) replies.delete(part);") ||
		!strings.Contains(spend, "if (drawing?.isDrawn) stopPencil();") || !strings.Contains(spend, "selected = null;") {
		t.Error("spendSelection doesn't clear the selection as the part's reply and put its shape down")
	}
	sent := functionBody(t, shell, "function sentCommand(")
	if !strings.Contains(sent, "spendSelection(part);") || strings.Index(sent, "spendSelection(part);") > strings.Index(sent, "closeChat();") {
		t.Error("a command sent with the marked area leaves the area as the part's reply")
	}
	if !strings.Contains(functionBody(t, shell, "async function sendText("), "else if (sel) spendSelection(part);") ||
		!strings.Contains(functionBody(t, shell, "async function sendTrayItems("), "else if (sel) spendSelection(part);") ||
		!strings.Contains(functionBody(t, shell, "function record("), "else if (sel && !isDropped && selected?.key === sel.key) spendSelection(part);") {
		t.Error("a thread or docked send with the marked area leaves the area as the part's reply")
	}
}

// Every part of a recording answers what the reply bar showed when it started,
// so while the mic is on the bar's × is hidden (as Redraw is) and drops
// nothing; it keeps its box, so the row and the sheet above it don't move as it
// goes and comes back.
func TestTheReplyBarsCrossIsHiddenWhileRecording(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function drawComposer("), "controls.chatDropReply.hidden = isRecording;") ||
		!strings.Contains(shell, `controls.chatDropReply.addEventListener("click", () => {
    if (recording) return;`) {
		t.Error("× on the reply bar can drop the reply or the selection a recording holds")
	}
	if !strings.Contains(readPage(t, "board.html"), "#chat-drop-reply[hidden] { display: grid !important; visibility: hidden; }") {
		t.Error("× on the reply bar gives up its box while hidden: the bar moves as a recording starts and ends")
	}
}

// × on a command bar's reply bar drops the marked area, and the bar stops
// saying one is marked: its title, its line and its box's placeholder. The
// box's height follows its placeholder, so the new words can move the sheet's
// buttons: they wait again.
func TestDroppingTheMarkedAreaRewordsTheBar(t *testing.T) {
	shell := readPage(t, "board.js")
	start := strings.Index(shell, "controls.chatDropReply.addEventListener(")
	end := strings.Index(shell[max(start, 0):], "\n  });\n")
	if start < 0 || end < 0 {
		t.Fatal("no × handler on the reply bar")
	}
	drop := shell[start : start+end]
	for _, want := range []string{
		"if (chat.isCommand && chat.ask !== COMMAND_ASK) {",
		"chat = { ...chat, ask: COMMAND_ASK };",
		"drawChat();",
		"if (isReworded) settleSheet();",
	} {
		if !strings.Contains(drop, want) {
			t.Errorf("the reply bar's × lacks %q", want)
		}
	}
	if !strings.Contains(functionBody(t, shell, "function drawChat("), `chat.isCommand && part !== GENERAL ? (answersArea(part) ? "Change the marked area" : "Change the page") : titleOf(part);`) {
		t.Error("the bar's title doesn't follow the marked area")
	}
}

// The narration card lies over the sheet, so it steps aside whenever its
// part's sheet shows: when it is drawn, and when that sheet opens with the card
// already up (a refused command's bar coming back under its "Not sent" card,
// whose card would cover the bar's title, ×, expand and close). It steps aside
// for that sheet only: a sheet that opens on another part brings it back, as
// drawNarration does, so the page can't take C3's "Not sent" off the screen
// by moving the sheet; and the part's sheet keeps its failure record across
// page switches and closes (falling back to the card's line when no record is
// kept), also when the card's own "Open the chat" opens it. The owner's own
// words, files or empty-part voice note sent again on the part, or dropping
// the last returned file when the box is empty, end the card and kept failure
// matched by identity; a quick answer or Approve never ends a send failure or
// "Not sent" card, and the owner's own settled close ends the kept line only
// once box and tray are empty.
func TestTheNarrationCardNeverLiesOverItsPartsSheet(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function drawNarration("), "controls.narration.hidden = chat?.part === narration.part;") {
		t.Error("the narration card is drawn over its own part's sheet")
	}
	if !strings.Contains(functionBody(t, shell, "function drawNarration("), `phase === "error"
      ? cardFailure(narration.part)`) {
		t.Error("the card's \"Not sent\" and its part's sheet's are worded in two places")
	}
	if !strings.Contains(shell, "const notSentCard = (part) => (narration?.part === part && narration.phase === \"error\" ? narration : null);") {
		t.Error("no single rule for the part's \"Not sent\" card")
	}
	cardStart := strings.Index(shell, "const cardFailure = (part) => {")
	if cardStart < 0 {
		t.Fatal("cardFailure helper missing from board.js")
	}
	cardFn := shell[cardStart:]
	cardEnd := strings.Index(cardFn, "\n  };")
	if cardEnd < 0 {
		t.Fatal("cardFailure terminator missing from board.js")
	}
	cardFn = cardFn[:cardEnd]
	if !strings.Contains(cardFn, "notSentCard(part)") {
		t.Error("cardFailure doesn't use notSentCard(part)")
	}
	open := functionBody(t, shell, "function openChat(")
	isNew, follows := strings.Index(open, "if (isNew) {"), strings.Index(open, "if (narration) controls.narration.hidden = narration.part === part;")
	if isNew < 0 || follows < isNew || follows > strings.Index(open, "settleSheet(isNew)") {
		t.Error("a sheet opening leaves the narration card over its own part's sheet, or hidden over another part's")
	}
	if says := strings.Index(open, `showChatError(isCommand ? "" : failureOf(part));`); says < isNew || says > follows || strings.Contains(open, "failures.delete(part)") {
		t.Error("a part's sheet doesn't show failureOf(part), or openChat deletes the kept failure on open")
	}
	if !strings.Contains(functionBody(t, shell, "function notifyHiddenFailure("), "pendingActs.get(part)?.ends?.record === kept || sendingTrays.has(part)") {
		t.Error("notifyHiddenFailure fires while the owner's retry is in flight")
	}
	// The owner's own words, files or voice note on the part, once C3 took them, end the captured failure record and card
	// matched by identity. A quick answer or Approve never ends a send failure or "Not sent" card.
	deliver := functionBody(t, shell, "async function deliver(")
	sent, ends := strings.Index(deliver, "const { value, error } = await post();"),
		strings.Index(deliver, "if (!error && pending.ends) endFailure(part, pending.ends);")
	if sent < 0 || ends < sent || !strings.Contains(deliver, `showChatError(pending.ends || pending.file ? "" : failureOf(part));`) ||
		strings.Contains(deliver, "failures.delete(part)") {
		t.Error("deliver clears a kept failure prematurely or doesn't end pending.ends after post()")
	}
	endFn := functionBody(t, shell, "function endFailure(")
	if !strings.Contains(endFn, "if (ends.record && failures.get(part) === ends.record) failures.delete(part);") ||
		!strings.Contains(endFn, "if (ends.card && narration === ends.card) hideNarration();") ||
		!strings.Contains(endFn, "if (chat?.part === part) showChatError(failureOf(part));") {
		t.Error("endFailure doesn't match the kept record and card by identity")
	}
	text := functionBody(t, shell, "async function sendText(")
	if !strings.Contains(text, "const ends = { card: notSentCard(part), record: failures.get(part) ?? null };") || !strings.Contains(text, "deliver(part, { text, ref, ends }, ") {
		t.Error("the owner's words sent again don't capture the part's Not sent card and kept failure")
	}
	tray := functionBody(t, shell, "async function sendTrayItems(")
	if !strings.Contains(tray, "const ends = { card: notSentCard(part), record: failures.get(part) ?? null };") {
		t.Error("the tray's send doesn't capture the part's Not sent card")
	}
	if !strings.Contains(tray, "...(index === items.length - 1 && { ends })") {
		t.Error("a file before the last names the card, so C3 may refuse a later one")
	}
	if !strings.Contains(tray, "if (error) return giveBackFrom(index, error);") {
		t.Error("sendTrayItems doesn't stop at the first refused file")
	}
	choose := functionBody(t, shell, "async function choose(")
	if !strings.Contains(choose, `const ends = kept?.kind === "tap" ? { record: kept } : null;`) || strings.Contains(choose, "notSentCard") {
		t.Error("a tap on the page's quick answer can end a send failure or the card's \"Not sent\"")
	}
	approve := functionBody(t, shell, "async function approveReply(")
	if !strings.Contains(approve, `const ends = kept?.kind === "approve" ? { record: kept } : null;`) ||
		!strings.Contains(approve, "else if (chat?.part === part) showChatError(failureOf(part));") {
		t.Error("Approve clears a send failure or the card's \"Not sent\"")
	}
	// A voice note on an empty part ends its Not sent card and kept failure once C3 takes it; removing the last returned
	// file when the box is empty does too; the owner's own settled close clears the kept line once box and tray are empty.
	if !strings.Contains(functionBody(t, shell, "function record("), "const ends = !isDropped && !last.segment && isPartEmpty(part) ? { card: notSentCard(part), record: failures.get(part) ?? null } : null;") ||
		!strings.Contains(functionBody(t, shell, "async function upload("), "if (ends) endFailure(part, ends);") {
		t.Error("a voice note on an empty part doesn't end its Not sent card and kept failure, or ends it while words/files wait")
	}
	if !strings.Contains(functionBody(t, shell, "function dropFromTray("), "if (kept?.isFilesBack && isPartEmpty(part)) endFailure(part, { card: kept.card, record: kept });") {
		t.Error("dropping the last returned file leaves the part's Not sent card and line")
	}
	closeOwner := functionBody(t, shell, "function closeByOwner(")
	if !strings.Contains(closeOwner, "if (isSettled && isEmpty) {") || !strings.Contains(closeOwner, "failures.delete(part);") ||
		!strings.Contains(shell, `controls.chatClose.addEventListener("click", () => closeByOwner());`) ||
		!strings.Contains(shell, "else if (chat) closeByOwner(performance.now() >= sheetSettlesAt);") {
		t.Error("owner close doesn't gate clearing the kept failure on settled press and empty box/tray")
	}
	// The card's own "Open the chat" opens its part's sheet before the card goes, persists only an error card's failure,
	// and keeps the card when refused while recording.
	start := strings.Index(shell, `controls.narrationOpen.addEventListener("click", () => {`)
	if start < 0 {
		t.Fatal(`no "Open the chat" handler on the card`)
	}
	card := shell[start:]
	card = card[:strings.Index(card, "\n  });")]
	if opens, goes := strings.Index(card, "openChat(part, null, { isOwners: true })"), strings.Index(card, "hideNarration();"); opens < 0 || goes < opens {
		t.Error("the card's \"Open the chat\" ends the card before its part's sheet can say what it said")
	}
	if !strings.Contains(card, `if (problem) notify("Stop recording first.", false);`) || !strings.Contains(card, "const card = part ? notSentCard(part) : null;") ||
		!strings.Contains(card, "if (card && !failures.has(part)) {") {
		t.Error("the card's \"Open the chat\" loses an error card's line, stores one for an answered card, or hides on refusal")
	}
}

// A tray goes as one send: a caption too long for a file header goes first as
// a comment of its own, then the files one after another, and no act of the
// shell holds the part between them. So until the last file is through (or
// one is refused) the part's Send, Enter and quick answers send nothing, and
// no later words go between the caption and the files or end a "Not sent" a
// later file may still earn. The sheet is redrawn before awaiting the selection
// or caption so choices, pickers and tray reflect the wait immediately, and
// redrawn again once the tray is through.
func TestATrayOnItsWayHoldsItsPart(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function drawComposer("),
		"controls.chatSend.disabled = controls.chatAttach.disabled = controls.chatCamera.disabled = pendingActs.has(chat.part) || sendingTrays.has(chat.part);") {
		t.Error("Send, the paperclip or the camera takes a press while the part's tray is on its way")
	}
	if !strings.Contains(functionBody(t, shell, "async function sendText("), "if (!text || state.closed || pendingActs.has(part) || sendingTrays.has(part)) return;") {
		t.Error("Enter sends words on a part whose tray is on its way")
	}
	if !strings.Contains(functionBody(t, shell, "function drawChat("), "button.disabled = state.closed || Boolean(pending) || sendingTrays.has(part);") ||
		!strings.Contains(functionBody(t, shell, "async function choose("), "if (state.closed || pendingActs.has(part) || sendingTrays.has(part)) return;") {
		t.Error("a quick answer is drawn live, or taken, while the part's tray is on its way")
	}
	tray := functionBody(t, shell, "async function sendTrayItems(")
	draw, resolve := strings.Index(tray, "drawChat();"), strings.Index(tray, "await resolveSelectionRef(")
	if draw < 0 || resolve < 0 || draw > resolve {
		t.Error("sendTrayItems doesn't redraw the sheet before awaiting resolveSelectionRef, leaving choices, pickers and tray live")
	}
	if !strings.Contains(functionBody(t, shell, "async function sendTray("), "sendingTrays.delete(part);\n      drawChat();") {
		t.Error("the sheet keeps its tray-time state once the tray is through")
	}
}

// The page's quote never reaches the Magic Pencil's command bar: the bar
// neither shows nor sends it, and it waits for the part's next ordinary
// comment. C3 alone judges a quote: one it won't pass on (it reads as C3's own
// header) gets the comment refused as invalid, and the shell then leaves the
// quote out, keeps the reply, and says so, so the next Send goes without it.
// No mirror of C3's rule in the shell, which could only be laxer.
func TestTheCommandBarNeverCarriesThePagesQuote(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function drawQuote("), `const quote = chat.isCommand || recording ? "" : quotes.get(chat.part) ?? "";`) {
		t.Error("the command bar shows the page's quote")
	}
	text := functionBody(t, shell, "async function sendText(")
	if !strings.Contains(text, "const quote = isCommand ? undefined : quotes.get(part),") || strings.Index(text, "const isCommand = chat.isCommand;") > strings.Index(text, "const quote = ") ||
		!strings.Contains(text, "if (!isCommand) quotes.delete(part);") {
		t.Error("a command sends the page's quote, or spends it")
	}
	back := functionBody(t, shell, "function giveBack(")
	if !strings.Contains(text, `giveBack(part, { text, quote, ref: finalRef, isQuoteJudged: true }, error, isCommand, "Not sent", ends);`) ||
		!strings.Contains(back, `const isQuoteLeftOut = isQuoteJudged && Boolean(quote) && error === "invalid";`) ||
		!strings.Contains(back, "if (quote && !isQuoteLeftOut && !quotes.has(part)) quotes.set(part, quote);") ||
		!strings.Contains(back, `if (ref && (error !== "invalid" || isQuoteLeftOut)) {`) ||
		!strings.Contains(back, "else if (!replies.has(part)) replies.set(part, ref);") ||
		!strings.Contains(functionBody(t, shell, "function tellFailure("), `isQuoteLeftOut ? " The page's quote was left out." : ""`) {
		t.Error("a page quote C3 refused comes back, so every send on the part is refused, or the owner isn't told it was left out")
	}
	if regexp.MustCompile(`board\(\\s\|\$\)|TextCouldForgeBoardHeader`).MatchString(shell) {
		t.Error("the shell mirrors C3's header rule, which only C3 may judge")
	}
}

// While the mic records, the page can't open, switch, shut or redraw the sheet:
// a docked recording stays in view, the sheet's buttons never wait on a change
// the page made then, so Cancel and the mic take the owner's first press, and
// no quote the page gives then rides a later comment. The quote row is decided
// in one place, hidden in the command bar and while recording. A tool that is
// out lays its layer over the page and the sheet: a bar the owner opens, or a
// recording, puts it down first.
func TestThePageCantRedrawTheSheetWhileItRecords(t *testing.T) {
	shell := readPage(t, "board.js")
	open := functionBody(t, shell, "function openChat(")
	refusal := strings.Index(open, `if (recording && (part !== recording.part || !isOwners)) return "recording";`)
	if refusal < 0 || refusal > strings.Index(open, "if (quote) quotes.set(part, quote);") || refusal > strings.Index(open, "chat = { part,") {
		t.Error("the page can open, switch or redraw the sheet, or change its quote, while the mic records")
	}
	if !strings.Contains(functionBody(t, shell, "function drawQuote("), `const quote = chat.isCommand || recording ? "" : quotes.get(chat.part) ?? "";`) ||
		!strings.HasPrefix(strings.TrimSpace(strings.SplitN(functionBody(t, shell, "function drawComposer(")+"\n", "\n", 3)[1]), "drawQuote();") ||
		strings.Contains(functionBody(t, shell, "function drawChat("), "drawQuote();") {
		t.Error("the quote row is decided in more than one place, or shows while the mic records")
	}
	if !strings.Contains(open, "if (isOwners && drawing && !drawing.isDrawn) stopPencil();") ||
		!strings.Contains(functionBody(t, shell, "async function startRecording("), "if (drawing && !drawing.isDrawn) stopPencil();") {
		t.Error("a tool's layer can lie over a bar the owner opened, or over the recorder and its Cancel")
	}
}

// A part's command bar is C3's, so its title is too, chosen by what the bar
// answers and agreeing with its reply row: "Change the marked area" for its
// selection (C3 has it or not yet) or a reply that is a Magic Pencil selection
// (a refused command comes back still answering its area), else "Change the
// page"; never titleOf(part), which is the page's text. General keeps its own.
func TestACommandBarIsTitledByWhatItAnswers(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(shell, `const answersArea = (part) => selected?.part === part || logById.get(answering(part))?.op === "pencil";`) {
		t.Error("the command bar's title doesn't count a reply that is a Magic Pencil selection as a marked area")
	}
	title := functionBody(t, shell, "function drawChat(")
	if !strings.Contains(title, `controls.chatTitle.textContent = chat.isCommand && part !== GENERAL ? (answersArea(part) ? "Change the marked area" : "Change the page") : titleOf(part);`) {
		t.Error("a part's command bar can show the page's title")
	}
	// A Reply pick changes what the bar answers, so it redraws the title too,
	// not only the composer.
	if reply := functionBody(t, shell, "function replyTo("); !strings.Contains(reply, "replies.set(chat.part, id);\n    drawChat();") {
		t.Error("a Reply pick leaves the command bar's title on what it answered before")
	}
}

// A notice sits over the top of the page for a few seconds: while a pencil
// tool is out it lets the stroke through (it has nothing to press, and "Too
// small" sits where the owner draws again); with no tool out it still takes a
// press. The rule needs the drawing layer before the notice in the markup.
func TestANoticeLetsAStrokeThroughWhileAToolIsOut(t *testing.T) {
	html := readPage(t, "board.html")
	if !strings.Contains(html, "#pencil-layer:not([hidden], .drawn) ~ #toast { pointer-events: none; }") {
		t.Error("a notice takes the stroke that starts under it while a tool is out")
	}
	layer, toast := strings.Index(html, `<div id="pencil-layer" hidden>`), strings.Index(html, `<p id="toast" role="status" hidden></p>`)
	if layer < 0 || toast < 0 || layer > toast {
		t.Error("the drawing layer doesn't come before the notice, so the rule can't reach it")
	}
}

// A send or a selection C3 refused because the tab is signed out or the board
// is gone says so in words, not by C3's rule, the same words for a chat send
// and a voice note. Signed out, the tab needs a reload (its stream has stopped
// for good), and the text a refused send gives back lives only in this tab's
// memory: where it comes back (giveBack's line, a refused selection's typed
// words) the line asks the owner to copy it before the reload, and so does the
// notice of a refused selection that says the typed words wait. Files put back
// in the tray can't be copied out (a camera's photo exists only in this tab):
// the callers that refill the tray say so, and the line asks the owner to sign
// in again in another tab and send them before the reload.
func TestChatRefusalsSayWhyInWords(t *testing.T) {
	shell := readPage(t, "board.js")
	voice, chat := regexp.MustCompile(`(?s)const VOICE_REASONS = \{.*?\};`).FindString(shell), regexp.MustCompile(`(?s)const CHAT_REASONS = \{.*?\};`).FindString(shell)
	for _, reason := range []string{`unauthorized: "signed out, reload to sign in"`, `not_found: "this board can't be opened"`} {
		if !strings.Contains(voice, reason) || !strings.Contains(chat, reason) {
			t.Errorf("the chat's and the voice note's refusals don't both say %s", reason)
		}
	}
	for _, reason := range []string{`forbidden: "C3 refused it"`, `conflict: "C3 refused it"`, `unavailable: "C3 couldn't take it, try again"`} {
		if !strings.Contains(chat, reason) {
			t.Errorf("CHAT_REASONS lacks %s", reason)
		}
	}
	if strings.Contains(chat, "unreadable:") {
		t.Error("CHAT_REASONS defines unreadable, overriding VOICE_REASONS on voice command cards")
	}
	if regexp.MustCompile(`\?\?\s*error\b`).MatchString(shell) {
		t.Error("board.js falls back to C3's raw rule word instead of words")
	}
	if !strings.Contains(shell, `const textBack = (error) => (error === "unauthorized" ? "Your text is back in the box: copy it before you reload." : "Your text is back in the box.");`) {
		t.Error("text given back after a signed-out refusal isn't told to be copied before the reload")
	}
	if !strings.Contains(shell, "const keepInTab = (what = \"them\") => `to keep ${what}, sign in again in another tab and send ${what} before you reload.`;") ||
		!strings.Contains(shell, "const filesBack = (isText, verb = \"are back\") => `${isText ? `Your text and files ${verb}` : `Your files ${verb} in the tray`}: ${keepInTab()}`;") {
		t.Error("signed out, files given back or waiting don't share one keep-in-tab sentence")
	}
	tell := functionBody(t, shell, "function tellFailure(")
	if !strings.Contains(tell, `const back = isFilesBack && error === "unauthorized" ? filesBack(isTextBack) : isTextBack ? textBack(error) : "";`) ||
		!strings.Contains(tell, "const why = `${CHAT_REASONS[error] ?? \"C3 refused it\"}.${isQuoteLeftOut ? \" The page's quote was left out.\" : \"\"}${back ? ` ${back}` : \"\"}`;") {
		t.Error("a line that gives text or files back doesn't say why in words and what to do before a reload")
	}
	pencil := functionBody(t, shell, "async function finishPencil(")
	if !strings.Contains(pencil, `const isFiled = error === "unauthorized" && trays.has(part);`) ||
		!strings.Contains(pencil, `const back = isFiled ? filesBack(isTyped, "wait") : textBack(error);`) ||
		!strings.Contains(pencil, "notify(isTyped || isFiled ? waits : why);") ||
		!strings.Contains(pencil, `notify(error === "unauthorized" && (isTyped || isFiled) ? waits : why);`) {
		t.Error("signed out, a refused selection doesn't name waiting files as well as typed words")
	}
	if !strings.Contains(functionBody(t, shell, "function giveBack("), `tellFailure(part, what, error, { isTextBack: Boolean(text), isFilesBack, isQuoteLeftOut, kind: "send", card });`) {
		t.Error("giveBack doesn't tellFailure with its send flags and card")
	}
	tray := functionBody(t, shell, "async function sendTrayItems(")
	if !strings.Contains(tray, `giveBack(part, { text, ref: null, isFilesBack: true }, resolved.error, false, "Selection not sent", ends);`) ||
		!strings.Contains(tray, `giveBack(part, { text: caption, ref: finalRef, isFilesBack: true }, error, isCommand, "Not sent", ends);`) {
		t.Error("a caller that puts files back in the tray doesn't say so")
	}
	// Signed out in the panel: names waiting drafts/files and how to keep them, recomputed when the panel opens; once C3
	// takes an act from the tab again (comment, file or voice), the refused stream comes back.
	if !strings.Contains(shell, "const signedOutLine = () => (hasWaiting() ? `Signed out. What you typed or attached waits only in this tab: ${keepInTab(\"it\")}` : REFUSALS[401]);") ||
		!strings.Contains(shell, "if (refusedStatus === 401) controls.session.textContent = signedOutLine();") ||
		!strings.Contains(functionBody(t, shell, "async function postAct("), "comeBack();") ||
		!strings.Contains(functionBody(t, shell, "async function postFile("), "comeBack();") ||
		!strings.Contains(functionBody(t, shell, "async function postVoice("), "comeBack();") {
		t.Error("a signed-out panel doesn't name waiting work, or a refused tab doesn't reconnect once C3 takes an act")
	}
}

// A part's tray holds files or isn't there: Send and the composer read a tray
// as files waiting, so a pick whose every file is refused (over 20 MB) leaves
// none, or Send would empty the box for no files and send nothing.
func TestAnEmptyTrayIsNeverKept(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function addToTray("), "if (tray.length) trays.set(part, tray);") ||
		!strings.Contains(functionBody(t, shell, "function dropFromTray("), "if (tray.length) trays.set(part, tray);\n    else trays.delete(part);") {
		t.Error("a part keeps an empty tray, and Send drops the words for it")
	}
}

// A page update that renames a part retitles the sheet open on it. The title
// is one clipped line, so the redraw moves no button under it.
func TestAnOpenSheetTakesItsPartsNewHeading(t *testing.T) {
	if !strings.Contains(functionBody(t, readPage(t, "board.js"), "async function showPage("), "drawStatus();\n    drawChat();") {
		t.Error("an open sheet keeps a part's old heading after a page update")
	}
	if !strings.Contains(readPage(t, "board.html"), "#chat-title { flex: 1; min-width: 0; margin: 0; overflow: hidden; font-size: 16px; font-weight: 650; white-space: nowrap; text-overflow: ellipsis;") {
		t.Error("the sheet's title can wrap: a new heading would move the buttons under it")
	}
}

// A recording the session saw no part of ends without a line: a cancel sends
// its "cancelled" line only once a part reached the session. A plain reply that
// left the 500-line log mid-recording is dropped for both uploads and cancelled
// lines (with one retry without ref on invalid, never for a selection), and a
// refused comment's reply waits until a recording on that part ends.
func TestACancelledRecordingNoPartOfWhichWentOutSendsNoLine(t *testing.T) {
	shell := readPage(t, "board.js")
	rec := functionBody(t, shell, "function record(")
	up := functionBody(t, shell, "async function upload(")
	deliver := functionBody(t, shell, "async function deliverVoice(")
	resend := functionBody(t, shell, "function resendVoice(")
	if !strings.Contains(rec, `(await Promise.all(sentParts)).some(Boolean)
          && sendUnsent({ ...last, ref: liveReplyRef(sel, ref) }, "cancelled", Boolean(sel))`) ||
		!strings.Contains(up, "return deliverVoice(") ||
		!strings.Contains(resend, "return deliverVoice(") ||
		!strings.Contains(deliver, "await writeStoredVoice(failed);") ||
		!strings.Contains(functionBody(t, shell, "function discardVoice("), `sendUnsent({`) {
		t.Error("a cancelled recording sends its last part's line though no part of it went out, or a failed voice upload is not persisted until Discard")
	}
	if !strings.Contains(shell, "const liveReplyRef = (sel, ref) => (ref && (sel || logById.has(ref)) ? ref : undefined);") ||
		!strings.Contains(up, "const resolvedRef = liveReplyRef(sel, resolved.ref);") ||
		!strings.Contains(deliver, `if (sent.error === "invalid" && !voice.isSelection && ref) {`) ||
		!strings.Contains(functionBody(t, shell, "async function sendUnsent("), `if (sent.error === "invalid" && !isSelection && fields.ref) return post(undefined);`) {
		t.Error("a voice note or unsent line loses itself when its plain reply leaves the log mid-recording")
	}
	if !strings.Contains(functionBody(t, shell, "function giveBack("), "if (recording?.part === part && !recording.isOpening) parkedReplies.set(recording, ref);") ||
		!strings.Contains(rec, "const parked = parkedReplies.get(handle);") ||
		strings.Index(rec, "spendSelection(part);") > strings.Index(rec, "const parked = parkedReplies.get(handle);") {
		t.Error("giveBack restores a reply during a recording instead of parking it until the recording ends")
	}
}

// A new command bar starts without the error the part's last send came back
// with, and a sent photo's blob URL is freed once its line leaves the tab's log.
func TestTheShellLetsGoOfWhatItHasTold(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function openCommand("), "if (isPartEmpty(part)) failures.delete(part);") ||
		!strings.Contains(functionBody(t, shell, "function openCommand("), `showChatError("");`) {
		t.Error("a new command bar shows the part's old error or fails to clear #chat-error")
	}
	if !strings.Contains(functionBody(t, shell, "function openCommand("), "if (problem && failure) failures.set(part, failure);") {
		t.Error("a command bar that didn't open loses the part's unseen error")
	}
	if !strings.Contains(functionBody(t, shell, "function receive("), "forgetPicture(gone.id)") ||
		!strings.Contains(functionBody(t, shell, "function forgetPicture("), "URL.revokeObjectURL(url);") {
		t.Error("sent photos' blob URLs stay for the tab's life")
	}
	if strings.Contains(shell, "without re-fetching /state") {
		t.Error("a comment still says a reconnect skips /state")
	}
}

// A picture stored while the tab's stream was down reaches its row: the replay
// brings no media event, so catchUp takes has_media and media_mime from /state
// for the lines it already holds, both ways.
func TestCatchUpRefreshesHeldPictures(t *testing.T) {
	body := functionBody(t, readPage(t, "board.js"), "function catchUp(")
	for _, want := range []string{
		`if (line.op === "edit" || line.op === "reaction") continue;`,
		"held.has_media = Boolean(line.has_media);",
		"if (line.media_mime) held.media_mime = line.media_mime;\n      else delete held.media_mime;",
		`if (isGainedInThread && controls.chat.dataset.mode === "thread") settleSheet();`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("catchUp lacks %q", want)
		}
	}
}

// The shell passes on an attribute name from the page only in an attribute's
// shape (C3 alone decides which names count), so a page can't make its own
// selections too long to send.
func TestASelectionsAttributeNamesAreShortAndShaped(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(shell, "const ATTRIBUTE_NAME = /^[a-z][a-z0-9-]{0,31}$/;") ||
		!strings.Contains(functionBody(t, shell, "function readHits("), `if (typeof v !== "string" || !ATTRIBUTE_NAME.test(k)) continue;`) {
		t.Error("the shell passes on attribute names of any shape and length")
	}
}

// A selection's part counts only if the stored page's markup has it, never the
// board-level chat: C3 addresses parts in the stored page (an approve swaps a
// part's markup there), so a part the page's script drew can't hold the
// owner's command; such a command is the whole page's.
func TestASelectionsPartIsOneTheStoredPageHas(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function readHits("), "pageParts.has(answer.part) && answer.part !== GENERAL ? answer.part : PAGE;") {
		t.Error("a selection's part needn't be one the stored page has")
	}
	titles := functionBody(t, shell, "function readTitles(")
	if !strings.Contains(titles, "pageParts.clear();") || !strings.Contains(titles, `const address = part.getAttribute("data-c3-part");`) {
		t.Error("the stored page's parts aren't read with its titles")
	}
	// Only an address C3 takes: a selection in a part C3 would refuse goes to the whole page instead of being refused.
	if !strings.Contains(titles, "if (PART.test(address)) pageParts.add(address);") {
		t.Error("a stored part whose address C3 refuses makes every selection in it refused")
	}
}

// A chat that opens on unread replies marks where they begin and opens there:
// the mark is taken once, when the chat opens, and drawn above that reply.
func TestAChatOpensAtItsFirstUnreadReply(t *testing.T) {
	shell := readPage(t, "board.js")
	if !strings.Contains(functionBody(t, shell, "function openChat("), "unreadFrom: isNew ? firstUnread(part) : chat.unreadFrom") ||
		!strings.Contains(functionBody(t, shell, "function threadRows("), `entry.id === chat.unreadFrom ? [element("li", "unread-line", "Unread")`) ||
		!strings.Contains(functionBody(t, shell, "function drawChat("), "if (unreadLine) controls.chatScroll.scrollTop = unreadLine.offsetTop - 8;") {
		t.Error("a chat with unread replies doesn't open at the first of them")
	}
}

// functionBody is a top-level shell function's source, from its declaration to
// its closing brace at the shell's indent.
func functionBody(t *testing.T, source, declaration string) string {
	t.Helper()
	start := strings.Index(source, declaration)
	if start < 0 {
		t.Fatalf("no %q", declaration)
	}
	end := strings.Index(source[start:], "\n  }\n")
	if end < 0 {
		t.Fatalf("%q has no end", declaration)
	}
	return source[start : start+end]
}

// The owner's long lines (a comment, a caption, a voice note's transcript, a
// line on its way) fold as the web chat folds a voice note's transcript: at its
// lengths and with its button. The agent's answers and the page's own lines
// stay whole, as in the web chat.
func TestTheOwnersLongLinesFoldAsInTheWebChat(t *testing.T) {
	shell, webChat := readPage(t, "board.js"), readPage(t, "web.js")
	threshold := regexp.MustCompile(`const TRANSCRIPT_FOLD_THRESHOLD = (\d+);`).FindStringSubmatch(webChat)
	line := regexp.MustCompile(`const TRANSCRIPT_FOLD_LINE_CHARS = (\d+);`).FindStringSubmatch(webChat)
	if threshold == nil || line == nil || !strings.Contains(shell, "const FOLD = { thresholdChars: "+threshold[1]+", lineChars: "+line[1]+" };") {
		t.Error("the board folds at other lengths than the web chat")
	}
	fold := functionBody(t, shell, "function foldedBody(")
	if !strings.Contains(webChat, "toggle.textContent = '✂ ⋯ ✂';") || !strings.Contains(fold, `element("button", "fold", "✂ ⋯ ✂")`) {
		t.Error("the board's fold button reads differently from the web chat's")
	}
	if !strings.Contains(fold, "show(unfolded.has(id));") || !strings.Contains(fold, "if (isOpening && id) unfolded.add(id);") {
		t.Error("an unfolded line folds again on the next redraw")
	}
	if !strings.Contains(fold, "toggle.ariaControlsElements = [middle];") ||
		!strings.Contains(fold, `toggle.ariaLabel = isOpen ? "Fold the message" : "Show the whole message";`) {
		t.Error("the fold button doesn't say what it does or which text it shows")
	}
	rows := functionBody(t, shell, "function rowOf(")
	if !strings.Contains(functionBody(t, shell, "function voiceRow("), `status === "heard" ? foldedBody(text, entry.id)`) ||
		!strings.Contains(rows, `return element("li", "msg mine", foldedBody(entry.text, entry.id), meta(entry));`) ||
		!strings.Contains(rows, "fileLabel(entry), entry.text && foldedBody(entry.text, entry.id)") ||
		!strings.Contains(functionBody(t, shell, "function threadRows("), "pending.text && foldedBody(pending.text, pending.id ?? pending.key)") ||
		!strings.Contains(functionBody(t, shell, "function bigRow("), "big.text && foldedBody(big.text, big.key)") {
		t.Error("an owner's voice transcript, comment, caption or line on its way is not folded")
	}
	if !strings.Contains(functionBody(t, shell, "async function deliver("), "if (unfolded.delete(key) && value?.id) unfolded.add(value.id);") {
		t.Error("a line unfolded while it sends folds again once it has its id")
	}
	if strings.Count(shell, "foldedBody(") != 6 || strings.Contains(functionBody(t, shell, "function replyRow("), "foldedBody") {
		t.Error("something other than the owner's own lines folds")
	}
}

// The tray of files waiting to be sent keeps its full height: it scrolls
// sideways, so as a flex item of the sheet it could otherwise shrink to
// nothing when the thread fills the sheet, and its previews showed cut off
// under the composer. Only on a very short screen does it give way, so the
// composer and Send stay on screen.
func TestTheFileTrayIsNeverSqueezedUnderTheComposer(t *testing.T) {
	html := readPage(t, "board.html")
	if !regexp.MustCompile(`\n#chat-tray \{ flex: none; [^}]*overflow-x: auto;`).MatchString(html) {
		t.Error("the sheet can squeeze the file tray under the composer")
	}
	if !strings.Contains(html, "\n@media (max-height: 320px) { #chat-tray { flex: 0 1 auto; } }\n") {
		t.Error("on a very short screen the file tray pushes Send off the screen")
	}
}

func TestPostActAndCloseHandleProxyRedirectsWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	shell := readPage(t, "board.js")
	postActSrc := functionBody(t, shell, "async function postAct(") + "\n  }\n"
	closeStart := strings.Index(shell, `controls.close.addEventListener("click", async () => {`)
	if closeStart < 0 {
		t.Fatal("missing controls.close click handler")
	}
	closeEnd := strings.Index(shell[closeStart:], "\n  });\n")
	if closeEnd < 0 {
		t.Fatal("unterminated controls.close click handler")
	}
	closeSrc := shell[closeStart : closeStart+closeEnd+len("\n  });\n")]

	script := `
const base = "/board/plan";
const RETRIES = 0;
const RULES = { 401: "unauthorized", 403: "forbidden" };
const sleep = async () => {};
let ids = 0;
const randomID = () => "cid-" + (++ids);
let cameBack = 0;
const comeBack = () => { cameBack++; };
let fetchImpl;
globalThis.fetch = (url, init) => fetchImpl(url, init);

` + postActSrc + `

let closeHandler;
const controls = {
  close: { addEventListener(_ev, fn) { closeHandler = fn; } },
  panel: { hidePopover() {} },
};
globalThis.confirm = () => true;
let recording = null, isClosing = false, state = { closed: false };
const sending = new Set();
let closedReceived = 0, lastNotice = "";
const receive = (_kind, next) => { if (next.closed) closedReceived++; };
const notify = (msg) => { lastNotice = msg; };
const drawVoice = () => {};

` + closeSrc + `

(async () => {
  const out = {};

  // 1. 302 -> 200 SSO HTML redirect on postAct
  let actInit;
  fetchImpl = async (_url, init) => {
    actInit = init;
    if (init.redirect === "manual") return { ok: false, status: 0, type: "opaqueredirect" };
    return { ok: true, status: 200, redirected: true, type: "basic", json: () => Promise.reject(new SyntaxError("Unexpected token <")) };
  };
  try {
    out.redirectAct = await postAct({ op: "comment", part: "1", text: "hi" });
  } catch (e) {
    out.redirectActThrew = String(e);
  }
  out.actRedirectMode = actInit?.redirect ?? null;

  // 2. 200 OK non-JSON HTML (no redirect) on postAct
  fetchImpl = async () => ({ ok: true, status: 200, redirected: false, type: "basic", json: () => Promise.reject(new SyntaxError("Unexpected token <")) });
  try {
    out.htmlAct = await postAct({ op: "comment", part: "1", text: "hi" });
  } catch (e) {
    out.htmlActThrew = String(e);
  }

  // 3. 200 OK JSON without valid id on postAct
  fetchImpl = async () => ({ ok: true, status: 200, redirected: false, type: "basic", json: () => Promise.resolve({}) });
  out.missingIdAct = await postAct({ op: "comment", part: "1", text: "hi" });
  out.cameBackBeforeValid = cameBack;

  // 4. Valid 202 { id: 7 }
  fetchImpl = async () => ({ ok: true, status: 202, type: "basic", json: () => Promise.resolve({ id: 7 }) });
  out.validAct = await postAct({ op: "comment", part: "1", text: "hi" });
  out.cameBackAfterValid = cameBack;

  // 4b. A 202 whose body is cut off is asked for once more, with the same client_id.
  const sent = [];
  const cut = () => Promise.reject(new SyntaxError("Unexpected end of JSON input"));
  fetchImpl = async (_url, init) => { sent.push(init.body); return { ok: true, status: 202, type: "basic", json: () => (sent.length === 1 ? cut() : Promise.resolve({ id: 8 })) }; };
  out.cutAct = await postAct({ op: "comment", part: "1", text: "hi" });
  out.cutSent = sent.length;
  out.cutSameBody = sent[0] === sent[1];
  sent.length = 0;
  fetchImpl = async (_url, init) => { sent.push(init.body); return { ok: true, status: 202, type: "basic", json: cut }; };
  out.alwaysCutAct = await postAct({ op: "comment", part: "1", text: "hi" });
  out.alwaysCutSent = sent.length;

  // 5. 302 -> 200 SSO redirect on controls.close
  let closeInit;
  fetchImpl = async (_url, init) => {
    closeInit = init;
    if (init.redirect === "manual") return { ok: false, status: 0, type: "opaqueredirect" };
    return { ok: true, status: 200, redirected: true, type: "basic" };
  };
  await closeHandler();
  out.closeRedirectMode = closeInit?.redirect ?? null;
  out.closedOnRedirect = closedReceived;
  out.noticeOnRedirect = lastNotice;

  // 6. 200 HTML (no redirect) on controls.close must not close
  fetchImpl = async () => ({ ok: true, status: 200, type: "basic" });
  await closeHandler();
  out.closedOn200 = closedReceived;

  // 7. 204 No Content on controls.close succeeds
  fetchImpl = async () => ({ ok: true, status: 204, type: "basic" });
  await closeHandler();
  out.closedOn204 = closedReceived;

  process.stdout.write(JSON.stringify(out));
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
	if got["redirectActThrew"] != nil || got["actRedirectMode"] != "manual" {
		t.Fatalf("postAct redirect handling failed: %v", got)
	}
	if m, _ := got["redirectAct"].(map[string]any); m["error"] != "unauthorized" {
		t.Fatalf("postAct opaqueredirect = %v, want {error: unauthorized}", got["redirectAct"])
	}
	if got["htmlActThrew"] != nil {
		t.Fatalf("postAct threw on 200 HTML: %v", got["htmlActThrew"])
	}
	if m, _ := got["htmlAct"].(map[string]any); m["error"] != "unavailable" {
		t.Fatalf("postAct 200 HTML = %v, want {error: unavailable}", got["htmlAct"])
	}
	if m, _ := got["missingIdAct"].(map[string]any); m["error"] != "unavailable" || got["cameBackBeforeValid"] != float64(0) {
		t.Fatalf("postAct missing id = %v cameBack=%v", got["missingIdAct"], got["cameBackBeforeValid"])
	}
	if v, _ := got["validAct"].(map[string]any); v == nil || v["value"] == nil || got["cameBackAfterValid"] != float64(1) {
		t.Fatalf("postAct valid = %v cameBack=%v", got["validAct"], got["cameBackAfterValid"])
	}
	if fmt.Sprint(got["cutAct"]) != "map[value:map[id:8]]" || got["cutSent"] != float64(2) || got["cutSameBody"] != true {
		t.Fatalf("postAct after a cut answer = %v in %v posts (same body %v), want id 8 in 2", got["cutAct"], got["cutSent"], got["cutSameBody"])
	}
	if fmt.Sprint(got["alwaysCutAct"]) != "map[error:unavailable]" || got["alwaysCutSent"] != float64(2) {
		t.Fatalf("postAct with every answer cut = %v in %v posts, want unavailable in 2", got["alwaysCutAct"], got["alwaysCutSent"])
	}
	if got["closeRedirectMode"] != "manual" || got["closedOnRedirect"] != float64(0) || got["closedOn200"] != float64(0) || got["closedOn204"] != float64(1) {
		t.Fatalf("controls.close handling failed: %v", got)
	}
}

// runVoiceTabs runs script against the shell's own voice-note functions, in tabs
// (makeTab) that share one IndexedDB and one set of locks, and returns the JSON
// it writes.
func runVoiceTabs(t *testing.T, cases string) map[string]any {
	t.Helper()
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	shell := readPage(t, "board.js")
	dbStart := strings.Index(shell, "  function openVoiceDB()")
	dbEnd := strings.Index(shell, "  /** A new element with its classes")
	upStart := strings.Index(shell, "  async function upload(")
	upEnd := strings.Index(shell, "  /** Saves a kept voice note's audio file")
	if dbStart < 0 || dbEnd < 0 || upStart < 0 || upEnd < 0 {
		t.Fatal("could not locate voice DB or upload functions in board.js")
	}
	voiceSrc := shell[dbStart:dbEnd] + "\n" + shell[upStart:upEnd] + "\n" + functionBody(t, shell, "function discardVoice(") + "\n  }\n"

	script := `
// Shared IndexedDB + Web Locks across two simulated tabs on the same board.
const sharedDB = new Map();
const heldLocks = new Set();
const sharedLocks = {
  async request(name, optsOrCb, maybeCb) {
    const opts = typeof optsOrCb === "function" ? {} : (optsOrCb || {});
    const cb = typeof optsOrCb === "function" ? optsOrCb : maybeCb;
    if (opts.ifAvailable && heldLocks.has(name)) return cb(null);
    while (heldLocks.has(name)) await new Promise((r) => setTimeout(r, 5));
    heldLocks.add(name);
    try { return await cb({ name }); } finally { heldLocks.delete(name); }
  },
};
const makeReq = (fn) => {
  const listeners = new Map();
  const req = {
    result: undefined, error: null,
    addEventListener(ev, cb) { listeners.set(ev, [...(listeners.get(ev) || []), cb]); },
  };
  queueMicrotask(() => {
    try {
      req.result = fn();
      for (const cb of listeners.get("success") || []) cb();
    } catch (e) {
      req.error = e;
      for (const cb of listeners.get("error") || []) cb();
    }
  });
  return req;
};
const sharedIndexedDB = {
  open() {
    const db = {
      objectStoreNames: { contains: () => true },
      createObjectStore() {},
      addEventListener() {},
      close() {},
      transaction() {
        const listeners = new Map();
        const tx = {
          error: null,
          addEventListener(ev, cb) { listeners.set(ev, [...(listeners.get(ev) || []), cb]); },
          objectStore() {
            return {
              put(rec) { sharedDB.set(rec.key, rec); queueMicrotask(() => (listeners.get("complete") || []).forEach((cb) => cb())); },
              delete(key) { sharedDB.delete(key); queueMicrotask(() => (listeners.get("complete") || []).forEach((cb) => cb())); },
              get(key) { return makeReq(() => sharedDB.get(key)); },
              getAll() { return makeReq(() => [...sharedDB.values()]); },
            };
          },
        };
        return tx;
      },
    };
    return makeReq(() => db);
  },
};

function makeTab(postVoiceImpl, locks = sharedLocks) {
  const window = { indexedDB: sharedIndexedDB };
  const navigator = { locks };
  const name = "plan";
  const GENERAL = "general";
  const VOICE_DB = { name: "c3-board-voice", version: 1, store: "voices" };
  let voiceDBQueue = Promise.resolve();
  let durableVoiceWrites = 0;
  let voicesRestored = false;
  let voiceKeys = 0;
  let idSeq = 0;
  const uploads = new Map();
  const state = { closed: false };
  const notices = [];
  const failures = new Map();
  const refusalsTold = new WeakSet();
  const chat = null;
  const randomID = () => "cid-" + (++idSeq);
  const voiceMimeType = (t) => t || "audio/webm";
  const effectiveVoicePart = (v) => v.part || GENERAL;
  const voiceHeaders = ({ part, ref }) => ({ "X-Board-Part": part, ...(ref && { "X-Reply-To": String(ref) }) });
  const liveReplyRef = (_sel, ref) => ref;
  const resolveSelectionRef = async (_sel, ref) => ({ ref });
  const notSentCard = () => null;
  const isPartEmpty = () => true;
  const failureOf = () => "";
  const showChatError = () => {};
  const noteCommand = () => {};
  const endFailure = () => {};
  const drawUnsent = () => {};
  const drawChat = () => {};
  const notify = (msg) => notices.push(msg);
  const sleep = () => new Promise((resolve) => { setTimeout(resolve, 5); });
  const beforeClosing = (p) => p;
  const sendUnsent = (part, kind) => postVoiceImpl(part, kind);
  const tellVoice = (v) => { uploads.set(v.key, { ...v, durable: Boolean(v.durable || uploads.get(v.key)?.durable) }); };
  const postVoice = (...args) => postVoiceImpl(...args);

` + voiceSrc + `

  return { upload, resendVoice, restoreStoredVoices, uploads, notices, state, discardVoice };
}

const recorded = () => ({ part: "1", wasPagePart: true, blob: new Blob(["audio"], { type: "audio/webm" }), mimeType: "audio/webm" });
const unsent = (key, blob = new Blob(["audio2"], { type: "audio/webm" })) => ({ key, board: "plan", part: "1", clientId: "old-cid", blob,
  mimeType: "audio/webm", status: "not_sent", error: "offline", at: new Date().toISOString() });
` + cases
	output, err := exec.Command(nodePath, "-e", script).CombinedOutput()
	if err != nil {
		t.Fatalf("node: %v\n%s", err, output)
	}
	var got map[string]any
	if err := json.Unmarshal(output, &got); err != nil {
		t.Fatalf("decode %s: %v", output, err)
	}
	return got
}

func TestBoardVoiceRestoreSkipsLiveTabUploadsWithNode(t *testing.T) {
	got := runVoiceTabs(t, `
(async () => {
  // Scenario 1: Tab 1 is mid-upload while Tab 2 opens and calls restoreStoredVoices().
  let resolveTab1Post;
  let tab1Started;
  const tab1InFlight = new Promise((r) => { tab1Started = r; });
  const tab1 = makeTab(() => { tab1Started(); return new Promise((r) => { resolveTab1Post = r; }); });

  let tab2Posts = 0;
  const tab2 = makeTab(async () => { tab2Posts++; return { id: 99 }; });

  const uploadPromise = tab1.upload(recorded());
  await tab1InFlight;

  await tab2.restoreStoredVoices();
  const tab2RestoredDuringLiveUpload = tab2.uploads.size;
  const idbStatusDuringLiveUpload = [...sharedDB.values()][0]?.status ?? null;

  resolveTab1Post({ id: 42 });
  await uploadPromise;

  // Scenario 2: Both tabs restored a crashed record; Tab 1 resends and succeeds, then Tab 2 taps Resend.
  sharedDB.clear();
  const crashedKey = "voice-crashed-1";
  sharedDB.set(crashedKey, unsent(crashedKey));
  let tabAposts = 0, tabBposts = 0;
  const tabA = makeTab(async () => { tabAposts++; return { id: 50 }; });
  const tabB = makeTab(async () => { tabBposts++; return { id: 51 }; });
  await tabA.restoreStoredVoices();
  await tabB.restoreStoredVoices();
  const resA = await tabA.resendVoice(crashedKey);
  const resB = await tabB.resendVoice(crashedKey);

  process.stdout.write(JSON.stringify({
    tab2RestoredDuringLiveUpload,
    idbStatusDuringLiveUpload,
    tab2Notices: tab2.notices.length,
    idbRemainingAfterTab1: sharedDB.size,
    resA, resB, tabAposts, tabBposts,
  }));
})();
`)
	if got["tab2RestoredDuringLiveUpload"] != float64(0) || got["idbStatusDuringLiveUpload"] != "sending" || got["tab2Notices"] != float64(0) {
		t.Fatalf("Tab 2 clobbered Tab 1's live upload: %v", got)
	}
	if got["resA"] != true || got["resB"] != false || got["tabAposts"] != float64(1) || got["tabBposts"] != float64(0) {
		t.Fatalf("Tab 2 resent already-delivered voice note: %v", got)
	}
}

// Resend finds no saved copy when another tab sent the note, but also when the
// browser dropped it; then the tab holds the only audio left.
func TestBoardVoiceResendKeepsTheOnlyCopyWithNode(t *testing.T) {
	got := runVoiceTabs(t, `
(async () => {
  const out = {};
  for (const [name, spoil] of [["missing", () => sharedDB.clear()], ["unreadable", () => sharedDB.set("v", unsent("v", new Blob([])))]]) {
    sharedDB.clear();
    sharedDB.set("v", unsent("v"));
    const posted = [];
    const tab = makeTab(async (_headers, body, _onAttempt, clientId) => { posted.push([clientId, body.size]); return { id: 7 }; });
    await tab.restoreStoredVoices();
    spoil();
    tab.notices.length = 0;
    const taps = [];
    for (let tap = 0; tap < 2 && !posted.length; tap++) {
      await tab.resendVoice("v");
      const voice = tab.uploads.get("v");
      taps.push([posted.length, voice?.status, voice?.durable, tab.notices.length]);
    }
    out[name] = JSON.stringify({ taps, posted });
  }
  process.stdout.write(JSON.stringify(out));
})();
`)
	want := map[string]string{
		"missing":    `{"taps":[[0,"not_sent",false,1],[1,"sent",true,1]],"posted":[["old-cid",6]]}`,
		"unreadable": `{"taps":[[1,"sent",true,0]],"posted":[["old-cid",6]]}`,
	}
	for name, taps := range want {
		if got[name] != taps {
			t.Errorf("%s copy: %v, want %s", name, got[name], taps)
		}
	}
}

// A tab that waits for another's note must not queue for its lock: the phone may put it to sleep there. And a part that
// another tab sent is no refused one when it is discarded here.
func TestBoardVoiceOfAnotherTabWithNode(t *testing.T) {
	got := runVoiceTabs(t, `
(async () => {
  let queued = 0;
  const locks = { request(name, options, work) { if (typeof options === "function" || !options.ifAvailable) queued++; return sharedLocks.request(name, options, work); } };
  sharedDB.set("v", { key: "v", board: "plan", part: "1", blob: new Blob(["x"]), status: "sending" });
  heldLocks.add("c3-board-voice:plan:v");
  const tab = makeTab(async () => ({ id: 1 }), locks);
  await tab.restoreStoredVoices();
  await new Promise((r) => setTimeout(r, 50));
  const out = { queued, hidden: tab.uploads.size };
  heldLocks.clear();
  await new Promise((r) => setTimeout(r, 50));
  out.shown = tab.uploads.size;

  for (const segment of [2, 3]) {
    const posted = [];
    const other = makeTab(async (headers) => { posted.push(headers); return { id: 1 }; });
    other.state.log = [{ op: "voice", recording: "r", segment: 1 }, { op: "voice", recording: "r", segment: 2 }];
    other.uploads.set("p", { key: "p", part: "1", status: "not_sent", segment, recordingId: "r" });
    other.discardVoice("p");
    await new Promise((r) => setTimeout(r, 20));
    out["told" + segment] = posted.length;
  }
  process.stdout.write(JSON.stringify(out));
})();
`)
	for name, value := range map[string]any{"queued": 0.0, "hidden": 0.0, "shown": 1.0, "told2": 0.0, "told3": 1.0} {
		if got[name] != value {
			t.Errorf("%s: %v, want %v", name, got[name], value)
		}
	}
}

func TestBoardVoiceLocksNeverHideOrHoldANoteWithNode(t *testing.T) {
	got := runVoiceTabs(t, `
(async () => {
  const out = {};

  // The browser has locks and refuses every request: the note goes out all the same, once.
  let posts = 0;
  const denied = makeTab(async () => { posts++; return { id: 1 }; }, { request: () => Promise.reject(new Error("denied")) });
  out.deniedSent = await denied.upload(recorded()).catch(String);
  out.deniedPosts = posts;

  // Tab 1 is sending while tab 2 opens, then tab 1 is closed: the note shows up in tab 2.
  sharedDB.clear();
  let started;
  const isSending = new Promise((r) => { started = r; });
  const tab1 = makeTab(() => { started(); return new Promise(() => {}); });
  tab1.upload(recorded());
  await isSending;
  const tab2 = makeTab(async () => ({ id: 2 }));
  await tab2.restoreStoredVoices();
  out.shownWhileSending = tab2.uploads.size;
  heldLocks.clear();
  await new Promise((r) => setTimeout(r, 50));
  out.shownAfterClose = [...tab2.uploads.values()].map((voice) => voice.status + " " + voice.error).join();
  out.noticesAfterClose = tab2.notices.length;

  // Resend while another tab holds the note says so.
  const [key] = tab2.uploads.keys();
  heldLocks.add("c3-board-voice:plan:" + key);
  tab2.notices.length = 0;
  out.heldSent = await tab2.resendVoice(key);
  out.heldStatus = tab2.uploads.get(key).status;
  out.heldNotice = tab2.notices.join();
  process.stdout.write(JSON.stringify(out));
})();
`)
	want := map[string]any{
		"deniedSent": true, "deniedPosts": 1.0,
		"shownWhileSending": 0.0, "shownAfterClose": "not_sent interrupted", "noticesAfterClose": 1.0,
		"heldSent": false, "heldStatus": "not_sent", "heldNotice": "Another tab is sending this voice note.",
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("%s = %v, want %v", name, got[name], value)
		}
	}
}

// Both upload and resendVoice share deliverVoice: retry once without a stale
// plain reply ref (with a fresh client_id), never drop a selection ref, and
// delete the stored recording only once the server confirms delivery with an id.
func TestBoardVoiceDeliverRetryAndStorageWithNode(t *testing.T) {
	got := runVoiceTabs(t, `
(async () => {
  const out = {};

  // 1. upload: plain reply ref returns invalid -> retries once without X-Reply-To and with a fresh client_id; deletes from storage only on confirm.
  sharedDB.clear();
  const upCalls = [];
  const tab1 = makeTab(async (headers, _body, _onAttempt, clientId) => {
    upCalls.push({ ref: headers["X-Reply-To"] || null, clientId, inDB: sharedDB.size });
    if (headers["X-Reply-To"]) return { error: "invalid", status: 400 };
    return { id: 11 };
  });
  out.upOk = await tab1.upload({ ...recorded(), ref: 77 });
  out.upCalls = upCalls.length;
  out.upRefs = upCalls.map((c) => c.ref).join(",");
  out.upRotatedId = upCalls[0].clientId !== upCalls[1].clientId;
  out.upKeptDuringPosts = upCalls.every((c) => c.inDB === 1);
  out.upDeletedAfterConfirm = sharedDB.size === 0;
  out.upNotifiedDrop = tab1.notices.some((n) => n.includes("without its reply"));

  // 2. upload: failure keeps recording in storage (never deleted without server id).
  sharedDB.clear();
  const tab2 = makeTab(async () => ({ error: "offline", status: 0 }));
  out.failOk = await tab2.upload(recorded());
  out.failStored = sharedDB.size === 1 && [...sharedDB.values()][0].status === "not_sent" && [...sharedDB.values()][0].blob.size > 0;

  // 3. resendVoice: plain reply ref returns invalid -> retries once without X-Reply-To and with a fresh client_id; deletes only on confirm.
  sharedDB.clear();
  const rsKey = "voice-rs-1";
  sharedDB.set(rsKey, { ...unsent(rsKey), ref: 88, isSelection: false });
  const rsCalls = [];
  const tab3 = makeTab(async (headers, _body, _onAttempt, clientId) => {
    rsCalls.push({ ref: headers["X-Reply-To"] || null, clientId, inDB: sharedDB.size });
    if (headers["X-Reply-To"]) return { error: "invalid", status: 400 };
    return { id: 22 };
  });
  await tab3.restoreStoredVoices();
  out.rsOk = await tab3.resendVoice(rsKey);
  out.rsCalls = rsCalls.length;
  out.rsRefs = rsCalls.map((c) => c.ref).join(",");
  out.rsRotatedId = rsCalls[0].clientId !== rsCalls[1].clientId;
  out.rsKeptDuringPosts = rsCalls.every((c) => c.inDB === 1);
  out.rsDeletedAfterConfirm = sharedDB.size === 0;

  // 4. resendVoice: selection ref is never dropped on invalid; recording stays in storage.
  sharedDB.clear();
  const selKey = "voice-sel-1";
  sharedDB.set(selKey, { ...unsent(selKey), ref: 99, isSelection: true });
  let selCalls = 0;
  const tab4 = makeTab(async () => { selCalls++; return { error: "invalid", status: 400 }; });
  await tab4.restoreStoredVoices();
  out.selOk = await tab4.resendVoice(selKey);
  out.selCalls = selCalls;
  out.selStored = sharedDB.size === 1 && [...sharedDB.values()][0].status === "not_sent";

  process.stdout.write(JSON.stringify(out));
})();
`)
	want := map[string]any{
		"upOk": true, "upCalls": 2.0, "upRefs": "77,", "upRotatedId": true,
		"upKeptDuringPosts": true, "upDeletedAfterConfirm": true, "upNotifiedDrop": true,
		"failOk": false, "failStored": true,
		"rsOk": true, "rsCalls": 2.0, "rsRefs": "88,", "rsRotatedId": true,
		"rsKeptDuringPosts": true, "rsDeletedAfterConfirm": true,
		"selOk": false, "selCalls": 1.0, "selStored": true,
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("%s = %v, want %v", name, got[name], value)
		}
	}
}

func TestSayBigRetriesWithoutStaleReplyRefWithNode(t *testing.T) {
	nodePath, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node is not on PATH")
	}
	shell := readPage(t, "board.js")
	noteBigSrc := functionBody(t, shell, "function noteBig(") + "\n  }\n"
	sayBigSrc := functionBody(t, shell, "async function sayBig(") + "\n  }\n"

	script := `
const base = "/board/plan";
let idSeq = 0;
const randomID = () => "fresh-" + (++idSeq);
const logById = new Map();
const bigFiles = new Map();
const notices = [];
const notify = (msg) => notices.push(msg);
const noteCommand = () => {};
const comeBack = () => {};
const drawChat = () => {};
const bigWaits = () => {};

class Refusal extends Error { constructor(code) { super(code); this.code = code; } }

let askImpl;
const noted = [];
const states = [];
const uploader = {
  note(key, val) { noted.push({ key, val: val ? JSON.parse(JSON.stringify(val)) : null }); },
  setState(big, state, reason) { states.push({ key: big.key, state, reason }); },
  async persist(work) { return await work(0); },
  async ask(...args) { return await askImpl(...args); },
};

` + noteBigSrc + "\n" + sayBigSrc + `

(async () => {
  // Case 1: plain reply aged out of 500-entry log -> strip X-Reply-To, rotate X-Client-Id, update note, retry once.
  const calls1 = [];
  askImpl = async (_method, _url, _body, _failures, headers) => {
    calls1.push({ ...headers });
    if (headers["X-Reply-To"]) throw new Refusal("invalid");
    return { id: 550 };
  };
  const big1 = {
    key: "k1", id: "up-1", part: "1", wasPagePart: true, path: "clip.mp4", size: 25e6, text: "", ref: 42, isSelection: false,
    act: { "X-Client-Id": "orig-1", "X-Board-Part": "1", "X-File-Name": "clip.mp4", "Content-Type": "video/mp4", "X-Reply-To": "42" },
    end() {},
  };
  await sayBig(big1);

  // Case 2: pencil selection -> must NOT strip X-Reply-To or retry.
  const calls2 = [];
  askImpl = async (_method, _url, _body, _failures, headers) => {
    calls2.push({ ...headers });
    throw new Refusal("invalid");
  };
  const big2 = {
    key: "k2", id: "up-2", part: "1", wasPagePart: true, path: "clip2.mp4", size: 25e6, text: "", ref: 77, isSelection: true,
    act: { "X-Client-Id": "orig-2", "X-Board-Part": "1", "X-File-Name": "clip2.mp4", "Content-Type": "video/mp4", "X-Reply-To": "77" },
    end() {},
  };
  await sayBig(big2);

  process.stdout.write(JSON.stringify({
    calls1, calls2, big1MessageID: big1.messageID ?? null, noted, states, notices,
  }));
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
	calls1, _ := got["calls1"].([]any)
	calls2, _ := got["calls2"].([]any)
	if len(calls1) != 2 || got["big1MessageID"] != float64(550) {
		t.Fatalf("plain stale X-Reply-To did not retry without ref: %v", got)
	}
	second := calls1[1].(map[string]any)
	if _, hasReply := second["X-Reply-To"]; hasReply || second["X-Client-Id"] == "orig-1" {
		t.Fatalf("retry kept stale reply or client id: %v", second)
	}
	if len(calls2) != 1 {
		t.Fatalf("selection big file retried without its selection: %v", calls2)
	}
}
