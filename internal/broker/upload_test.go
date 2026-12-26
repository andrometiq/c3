package broker

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	webchannel "github.com/Andrometiq/c3/internal/channel/web"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/mappings"
)

var uploadTopic = MakeRouteKey("telegram", -100, ptrI64Val(281))

// uploadBroker is a broker with a fake Telegram, state in fresh directories, and
// the operator allowed.
func uploadBroker(t *testing.T, listen string) (*Broker, *fakeChannel) {
	t.Helper()
	mf := mfWithTelegram()
	telegram := mf.Channels["telegram"]
	telegram.MasterUserID = 42
	mf.Channels["telegram"] = telegram
	mf.Channels["web"] = mappings.ChannelConfig{Listen: listen}
	mf.Allowlist = &mappings.Allowlist{Users: []int64{42}, Groups: []int64{-100}}
	fake := &fakeChannel{replyReturnID: 900}
	return brokerWithChannel(t, mf, fake), fake
}

// isolateUploadState gives a test its own directories, which a second broker in
// it finds again.
func isolateUploadState(t *testing.T) {
	t.Helper()
	for _, key := range []string{"XDG_STATE_HOME", "XDG_CACHE_HOME", "C3_QUEUE_DIR"} {
		t.Setenv(key, t.TempDir())
	}
}

func waitUntil(t *testing.T, what string, isTrue func() bool) {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); !isTrue(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

func queuedRows(t *testing.T, b *Broker, key RouteKey) []c3types.Inbound {
	t.Helper()
	rows, err := b.Queue.Peek(queueRouteKey(key), -1)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// The whole way: the tool's link, the owner's browser, a file over what a
// Telegram bot can fetch, a broker restart in the middle, and the session's
// download of the same bytes.
func TestUploadFromLinkToDownloadAttachment(t *testing.T) {
	isolateUploadState(t)
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := probe.Addr().String()
	_ = probe.Close()
	b, telegram := uploadBroker(t, address)
	web := webchannel.New()
	if err := b.RegisterChannel(web); err != nil {
		t.Fatal(err)
	}
	stub := b.Stubs.Register("claude", os.Getpid(), "/proj", nil)
	stub.SetStableSessionID("session-1")
	claimConfirmed(t, b, stub, uploadTopic)
	stub.SetOutputRoute(uploadTopic)
	answer := toolCallForTest(t, b, stub, "1", "upload_link", nil)
	if answer.Error != nil {
		t.Fatal(answer.Error.Message)
	}
	text := resultText(t, answer)
	link := regexp.MustCompile(`http://\S+/upload/[0-9a-f]{32}`).FindString(text)
	if link == "" || !strings.Contains(text, "Open in browser") || !strings.Contains(text, "WARNING: this link opens only on the computer") {
		t.Fatalf("the tool said %q", text)
	}

	jar, _ := cookiejar.New(nil)
	client := &http.Client{Jar: jar}
	send := func(method, url string, body []byte, offset int) (*http.Response, string) {
		t.Helper()
		request, _ := http.NewRequest(method, url, bytes.NewReader(body))
		request.Header.Set("Origin", "http://"+address)
		request.Header.Set("Upload-Offset", strconv.Itoa(offset))
		response, err := client.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		data, _ := io.ReadAll(response.Body)
		if response.StatusCode >= 400 {
			t.Fatalf("%s %s: %d %s", method, url, response.StatusCode, data)
		}
		return response, string(data)
	}
	signIn, err := web.MintLoginLink(42)
	if err != nil {
		t.Fatal(err)
	}
	_, token, _ := strings.Cut(signIn, "#")
	send("POST", "http://"+address+"/auth", []byte(fmt.Sprintf(`{"token":%q}`, token)), 0)

	content := make([]byte, 21<<20+12345)
	random := rand.NewChaCha8([32]byte{1})
	_, _ = random.Read(content)
	sum := sha256.Sum256(content)
	selection := strings.Repeat("a", 32)
	_, registered := send("POST", link+"/files", []byte(fmt.Sprintf(`{"selection":%q,"files":[{"path":"Recording.m4a","size":%d,"fingerprint":%q}]}`,
		selection, len(content), hex.EncodeToString(sum[:]))), 0)
	fileID := regexp.MustCompile(`up-[0-9a-f]{32}`).FindString(registered)
	const piece = 4 << 20
	for offset := 0; offset < len(content); offset += piece {
		if offset == 3*piece { // the broker restarts in the middle
			b.Shutdown()
			b, telegram = uploadBroker(t, address)
			web = webchannel.New()
			if err := b.RegisterChannel(web); err != nil {
				t.Fatal(err)
			}
			if response, _ := send("HEAD", link+"/files/"+fileID, nil, 0); response.Header.Get("Upload-Offset") != strconv.Itoa(offset) {
				t.Fatalf("after the restart C3 has %s", response.Header.Get("Upload-Offset"))
			}
		}
		send("PATCH", link+"/files/"+fileID, content[offset:min(offset+piece, len(content))], offset)
	}
	defer func() { b.Shutdown() }()
	for range 2 {
		send("POST", link+"/done", []byte(fmt.Sprintf(`{"selection":%q,"files":[%q]}`, selection, fileID)), 0)
	}

	// Nobody holds the route after the restart: the message waits in its queue.
	waitUntil(t, "the queued message", func() bool { return len(queuedRows(t, b, uploadTopic)) > 0 })
	rows := queuedRows(t, b, uploadTopic)
	want := "Uploaded: 1 file. Fetch with download_attachment:\n- Recording.m4a (21.0 MB): " + fileID
	if len(rows) != 1 || rows[0].Text != want || rows[0].MessageID != 900 || rows[0].Sender.UserID != 42 || time.Since(rows[0].Timestamp) > time.Minute || rows[0].ConvKind != c3types.ConvKindGroup ||
		len(rows[0].Attachments) != 1 || rows[0].Attachments[0].Kind != "document" || rows[0].Attachments[0].FileID != fileID {
		t.Fatalf("queued %+v", rows)
	}
	replies := telegram.sendRepliesSnapshot()
	if len(replies) == 0 || replies[0].Text != "📎 Received 1 file (21.0 MB)." || replies[0].ChatID != -100 || *replies[0].TopicID != 281 {
		t.Fatalf("announced %+v", replies)
	}

	stub = b.Stubs.Register("claude", os.Getpid(), "/proj", nil)
	stub.SetStableSessionID("session-2")
	claimConfirmed(t, b, stub, uploadTopic)
	stub.SetOutputRoute(uploadTopic)
	var path string
	for range 2 {
		fetched := toolCallForTest(t, b, stub, "2", "download_attachment", map[string]any{"file_id": fileID})
		if fetched.Error != nil {
			t.Fatal(fetched.Error.Message)
		}
		if again := resultText(t, fetched); path != "" && again != path {
			t.Fatalf("fetched to %s, then to %s", path, again)
		}
		path = resultText(t, fetched)
	}
	got, err := os.ReadFile(path)
	if err != nil || sha256.Sum256(got) != sum || !strings.HasSuffix(path, ".m4a") {
		t.Fatalf("%s: %v, %d bytes, same content %t", path, err, len(got), sha256.Sum256(got) == sum)
	}
	// Read of that path needs no prompt, for this session only.
	cache, _ := channel.AttachmentCacheDir(channel.UploadCacheName)
	resolved, isInCache := channel.ResolveAttachment(cache, path)
	stub.stubMu.Lock()
	recorded := stub.attachments[stubAttachment{sessionID: "session-2", path: resolved}]
	stub.stubMu.Unlock()
	if !isInCache || recorded != channel.UploadCacheName {
		t.Fatalf("the download was recorded as %q (in the upload cache: %t)", recorded, isInCache)
	}

	agent, brokerSide := newConnPair(t)
	raw, _ := json.Marshal(ipc.RetranscribeReq{Op: ipc.OpRetranscribe, ID: "3", FileID: fileID})
	go b.handleRetranscribe(brokerSide, stub, raw)
	frame, err := agent.ReadFrame()
	if err != nil || !strings.Contains(string(frame), "only voice notes are transcribed") {
		t.Fatalf("retranscribe: %s/%v", frame, err)
	}
	if rows := queuedRows(t, b, uploadTopic); len(rows) != 1 {
		t.Fatalf("%d messages for one selection", len(rows))
	}
}

func resultText(t *testing.T, answer ipc.ToolResultMsg) string {
	t.Helper()
	data, _ := json.Marshal(answer.Result)
	var result struct{ Content []struct{ Text string } }
	if err := json.Unmarshal(data, &result); err != nil || len(result.Content) != 1 {
		t.Fatalf("result %s", data)
	}
	return result.Content[0].Text
}

// fakeUploads is an upload keeper whose stored state outlives a broker.
type fakeUploads struct {
	*routeCaptureChannel
	delivery    channel.UploadDelivery
	stage       string // "", announced, delivered, dropped
	announced   string
	isUnfetched bool
	finishErr   error
}

func newFakeUploads(route channel.UploadRoute) *fakeUploads {
	id := "up-" + strings.Repeat("b", 32)
	return &fakeUploads{routeCaptureChannel: &routeCaptureChannel{fakeChannel: &fakeChannel{}, name: "web"}, delivery: channel.UploadDelivery{
		ID: "s1", Route: route, Sender: c3types.Sender{UserID: 42, Username: "operator"}, Received: 30, Missing: 2,
		Files: []channel.UploadedFile{{ID: id, Name: "Site photos.zip", Size: 3 << 30}},
	}}
}

func (f *fakeUploads) CreateUploadLink(channel.UploadRoute) (channel.UploadLink, error) {
	return channel.UploadLink{URL: "https://device.example.test/upload/x", Expires: time.Now()}, nil
}
func (f *fakeUploads) SweepUploads() (deliveries, unfetched []channel.UploadDelivery) {
	if f.isUnfetched {
		return nil, []channel.UploadDelivery{f.delivery}
	}
	if f.stage == "" || f.stage == "announced" {
		return []channel.UploadDelivery{f.delivery}, nil
	}
	return nil, nil
}
func (f *fakeUploads) AnnounceUpload(_ string, sentID int64, text string) (int64, error) {
	if sentID == 0 {
		sentID = 7 // the web chat's own
	}
	f.stage, f.delivery.MessageID, f.announced = "announced", sentID, text
	return sentID, nil
}
func (f *fakeUploads) FinishUpload(string) error {
	if f.finishErr == nil {
		f.stage = "delivered"
	}
	return f.finishErr
}
func (f *fakeUploads) DropUpload(string) error {
	f.stage, f.isUnfetched = "dropped", false
	return nil
}
func (f *fakeUploads) FetchUpload(string) (string, error) { return "", errors.New("gone") }

func uploadTopicRoute() channel.UploadRoute {
	return channel.UploadRoute{Channel: "telegram", ChatID: -100, TopicID: ptrI64Val(281)}
}

func TestUploadDeliverySurvivesEveryInterruption(t *testing.T) {
	isolateUploadState(t)
	keeper := newFakeUploads(uploadTopicRoute())
	b, telegram := uploadBroker(t, "")

	// Telegram can't be reached: nothing is stored, and it is tried again.
	telegram.sendReplyErr = errors.New("no network")
	b.sweepUploads(keeper)
	if keeper.stage != "" || len(queuedRows(t, b, uploadTopic)) != 0 {
		t.Fatalf("stage %q before anything was announced", keeper.stage)
	}
	telegram.sendReplyErr = nil
	sent := len(telegram.sendRepliesSnapshot())

	// The queue has it but the keeper didn't hear so, twice: once in this broker,
	// once after a restart.
	keeper.finishErr = errors.New("disk")
	b.sweepUploads(keeper)
	b.sweepUploads(keeper)
	b.Shutdown()
	b, telegram2 := uploadBroker(t, "")
	b.sweepUploads(keeper)
	keeper.finishErr = nil
	b.sweepUploads(keeper)
	b.sweepUploads(keeper)
	defer b.Shutdown()
	rows := queuedRows(t, b, uploadTopic)
	if keeper.stage != "delivered" || len(rows) != 1 {
		t.Fatalf("stage %q, %d messages, want one", keeper.stage, len(rows))
	}
	for _, line := range []string{"30 files in one zip", "Site photos.zip (3.0 GB): up-", "2 files of the selection did not arrive"} {
		if !strings.Contains(rows[0].Text, line) {
			t.Errorf("the session's text lacks %q: %s", line, rows[0].Text)
		}
	}
	announced := 0
	for _, reply := range append(telegram.sendRepliesSnapshot()[sent:], telegram2.sendRepliesSnapshot()...) {
		if strings.HasPrefix(reply.Text, "📎 Received 30 files (3.0 GB). 2 files didn't arrive") {
			announced++
		}
	}
	if announced != 1 {
		t.Fatalf("announced %d times", announced)
	}
}

// On the web chat a reply would show as the agent's and be read aloud: the text
// goes to the channel, as the owner's own message.
func TestUploadOnTheWebChatIsNoReply(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	for n, test := range []struct {
		delivery channel.UploadDelivery
		text     string
	}{
		{channel.UploadDelivery{Received: 1, Files: []channel.UploadedFile{{Name: "Meeting.m4a", Size: 24 << 20}}}, "📎 Meeting.m4a (24.0 MB)"},
		{channel.UploadDelivery{Received: 2, Files: []channel.UploadedFile{{Name: "a.jpg", Size: 1 << 30}, {Name: "b.jpg", Size: 200 << 20}}}, "📎 2 files (1.2 GB): a.jpg, b.jpg"},
		{channel.UploadDelivery{Received: 30, Missing: 2, Files: []channel.UploadedFile{{Name: "Site photos.zip", Size: 3 << 30}}},
			"📎 30 files (3.0 GB): Site photos.zip. 2 files didn't arrive; choose the same again on the upload page and it carries on."},
	} {
		keeper := newFakeUploads(channel.UploadRoute{Channel: "web", ChatID: 42})
		test.delivery.ID, test.delivery.Route, test.delivery.Sender = "s1", keeper.delivery.Route, keeper.delivery.Sender
		keeper.delivery = test.delivery
		for i := range keeper.delivery.Files {
			keeper.delivery.Files[i].ID = fmt.Sprintf("up-%032x", 16*n+i)
		}
		registerTestChannel(b, keeper)
		b.sweepUploads(keeper)
		replies := 0 // of the upload: with no session on the route, the notice that its message is held is one too
		for _, reply := range append(keeper.sendRepliesSnapshot(), telegram.sendRepliesSnapshot()...) {
			if strings.HasPrefix(reply.Text, "📎") {
				replies++
			}
		}
		if keeper.stage != "delivered" || replies != 0 || keeper.announced != test.text {
			t.Errorf("stage %q, %d replies, announced %q, want %q", keeper.stage, replies, keeper.announced, test.text)
		}
	}
	if rows := queuedRows(t, b, MakeRouteKey("web", 42, nil)); len(rows) == 0 || rows[0].MessageID != 7 || !strings.HasPrefix(rows[0].Text, "Uploaded: 1 file. Fetch with download_attachment:") {
		t.Fatalf("queued %+v", rows)
	}
}

// Read by the session and still not marked: the same broker doesn't deliver it again.
func TestUploadConsumedBeforeItWasMarkedIsNotDeliveredTwice(t *testing.T) {
	isolateUploadState(t)
	b, _ := uploadBroker(t, "")
	defer b.Shutdown()
	keeper := newFakeUploads(uploadTopicRoute())
	keeper.finishErr = errors.New("disk")
	b.sweepUploads(keeper)
	rows, err := b.Queue.PeekTracked(queueRouteKey(uploadTopic), -1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%d rows/%v", len(rows), err)
	}
	if _, err := b.Queue.RemoveRecordIDs(queueRouteKey(uploadTopic), []string{rows[0].RecordID}); err != nil {
		t.Fatal(err)
	}
	keeper.finishErr = nil
	b.sweepUploads(keeper)
	if rows := queuedRows(t, b, uploadTopic); len(rows) != 0 || keeper.stage != "delivered" {
		t.Fatalf("%d rows, stage %q", len(rows), keeper.stage)
	}
}

// Everything fetched, then a restart before that was noted.
func TestUploadWithNothingLeftToFetchSaysNothing(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	keeper := newFakeUploads(uploadTopicRoute())
	keeper.stage, keeper.delivery.MessageID, keeper.delivery.Files = "announced", 900, nil
	b.sweepUploads(keeper)
	if rows := queuedRows(t, b, uploadTopic); len(rows) != 0 || keeper.stage != "delivered" || len(telegram.sendRepliesSnapshot()) != 0 {
		t.Fatalf("%d rows, stage %q", len(rows), keeper.stage)
	}
}

func TestUploadWithoutADurableQueueWaits(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	b.Queue = nil
	keeper := newFakeUploads(uploadTopicRoute())
	b.sweepUploads(keeper)
	b.sweepUploads(keeper)
	if keeper.stage != "announced" || len(telegram.sendRepliesSnapshot()) != 1 {
		t.Fatalf("stage %q after %d messages", keeper.stage, len(telegram.sendRepliesSnapshot()))
	}
}

func TestUploadRefusedByTheGateIsFinalAndTheOwnerHearsOfIt(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	keeper := newFakeUploads(channel.UploadRoute{Channel: "telegram", ChatID: -555})
	b.sweepUploads(keeper)
	replies := telegram.sendRepliesSnapshot()
	if keeper.stage != "dropped" || len(replies) != 1 || replies[0].ChatID != 42 || replies[0].TopicID != nil || !strings.Contains(replies[0].Text, "Site photos.zip") {
		t.Fatalf("stage %q after %+v", keeper.stage, replies)
	}
}

// deadTopicChannel is a Telegram whose topic was deleted; the owner's own chat works.
type deadTopicChannel struct{ *fakeChannel }

func (c deadTopicChannel) SendReply(args c3types.ReplyArgs) (int64, error) {
	if args.TopicID != nil {
		return 0, errors.New("message thread not found")
	}
	return c.fakeChannel.SendReply(args)
}

func TestUploadForADeletedTopicIsToldInTheOwnersChatAndQueued(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	registerTestChannel(b, deadTopicChannel{telegram})
	keeper := newFakeUploads(uploadTopicRoute())
	queue := b.Queue
	b.Queue = nil // the session's message fails at first: the owner isn't told a second time
	b.sweepUploads(keeper)
	b.sweepUploads(keeper)
	b.Queue = queue
	b.sweepUploads(keeper)
	replies := telegram.sendRepliesSnapshot()
	if len(replies) != 1 || replies[0].ChatID != 42 || !strings.Contains(replies[0].Text, "Received 30 files") ||
		!strings.Contains(replies[0].Text, "Site photos.zip") || !strings.Contains(replies[0].Text, "message thread not found") {
		t.Fatalf("the owner's chat got %+v", replies)
	}
	// Its message id is of another chat, so the session's message has none.
	if rows := queuedRows(t, b, uploadTopic); keeper.stage != "delivered" || len(rows) != 1 || rows[0].MessageID != 0 {
		t.Fatalf("stage %q, queued %+v", keeper.stage, rows)
	}
	keeper.isUnfetched = true
	b.sweepUploads(keeper)
	replies = telegram.sendRepliesSnapshot()
	if keeper.stage != "dropped" || len(replies) != 2 || !strings.Contains(replies[1].Text, "removed after two weeks: Site photos.zip") {
		t.Fatalf("stage %q after %+v", keeper.stage, replies)
	}
}

func TestUploadForAGuestChatIsToldInTheOwnersChatAndQueued(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	keeper := newFakeUploads(uploadTopicRoute())
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(uploadTopicRoute().ChatID) })
	b.sweepUploads(keeper)
	settleNotice(t, b, uploadTopic)
	if replies := telegram.sendRepliesSnapshot(); len(replies) != 1 || replies[0].ChatID != 42 || !strings.Contains(replies[0].Text, "Site photos.zip") {
		t.Fatalf("replies = %+v, want one to the owner", replies)
	}
	if rows := queuedRows(t, b, uploadTopic); keeper.stage != "delivered" || len(rows) != 1 {
		t.Fatalf("stage %q, queued %+v", keeper.stage, rows)
	}
}

func TestUploadNobodyCanBeToldOfStaysAndIsTriedLessAndLess(t *testing.T) {
	for name, prepare := range map[string]func(*fakeUploads){
		"received":  func(*fakeUploads) {},
		"unfetched": func(keeper *fakeUploads) { keeper.isUnfetched = true },
		"refused": func(keeper *fakeUploads) {
			keeper.delivery.Route = channel.UploadRoute{Channel: "telegram", ChatID: -555}
		},
	} {
		t.Run(name, func(t *testing.T) {
			isolateUploadState(t)
			b, _ := uploadBroker(t, "")
			defer b.Shutdown()
			telegram := b.Mappings().Channels["telegram"]
			telegram.DMChatID = 0
			b.Mappings().Channels["telegram"] = telegram
			topic := &countingDeadChannel{fakeChannel: &fakeChannel{}}
			registerTestChannel(b, topic)
			keeper := newFakeUploads(uploadTopicRoute())
			prepare(keeper)
			var logged protoLogBuf
			previous := log.Writer()
			log.SetOutput(&logged)
			defer log.SetOutput(previous)
			for range 60 {
				b.sweepUploads(keeper)
			}
			if keeper.stage != "" {
				t.Fatalf("stage %q without a word to anyone", keeper.stage)
			}
			if lines := strings.Count(logged.String(), "no direct chat with the owner"); lines == 0 || lines > 2 || topic.tries > 2 {
				t.Fatalf("60 sweeps at once: %d lines, %d tries\n%s", lines, topic.tries, logged.String())
			}

			// It goes on being tried, at most an hour apart, until somebody hears of it.
			isTriedAfterItsWait := func() {
				t.Helper()
				retry, tries := b.uploadRetries[keeper.delivery.ID], strings.Count(logged.String(), "no direct chat with the owner")
				if wait := time.Until(retry.at); wait <= 0 || wait > time.Hour {
					t.Fatalf("after %d tries the next is in %s", tries, wait)
				}
				retry.at = time.Now()
				b.uploadRetries[keeper.delivery.ID] = retry
				b.sweepUploads(keeper)
				if now := strings.Count(logged.String(), "no direct chat with the owner"); now != tries+1 && keeper.stage == "" {
					t.Fatalf("not tried once its wait was over: %d lines, then %d", tries, now)
				}
			}
			for range 8 {
				isTriedAfterItsWait()
			}
			telegram.DMChatID = 42
			b.Mappings().Channels["telegram"] = telegram
			registerTestChannel(b, deadTopicChannel{topic.fakeChannel})
			isTriedAfterItsWait()
			if keeper.stage == "" || len(b.uploadRetries) != 0 {
				t.Fatalf("stage %q once the owner could be told, still waiting: %v", keeper.stage, b.uploadRetries)
			}
		})
	}
}

type countingDeadChannel struct {
	*fakeChannel
	tries int
}

func (c *countingDeadChannel) SendReply(c3types.ReplyArgs) (int64, error) {
	c.tries++
	return 0, errors.New("message thread not found")
}

func TestUploadUnfetchedFilesGoOnlyOnceThatWasSaid(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	keeper := newFakeUploads(uploadTopicRoute())
	keeper.isUnfetched = true
	telegram.sendReplyErr = errors.New("no network")
	b.sweepUploads(keeper)
	if keeper.stage == "dropped" {
		t.Fatal("removed without a word")
	}
	telegram.sendReplyErr = nil
	b.sweepUploads(keeper)
	replies := telegram.sendRepliesSnapshot()
	if keeper.stage != "dropped" || !strings.Contains(replies[len(replies)-1].Text, "Site photos.zip") {
		t.Fatalf("stage %q after %+v", keeper.stage, replies)
	}
}

// On a board a line that answers none shows in no thread, so nobody would read it.
func TestUploadUnfetchedFileOfABoardIsToldWhereItWasSent(t *testing.T) {
	isolateUploadState(t)
	b, telegram := uploadBroker(t, "")
	defer b.Shutdown()
	board := &fakeChannel{}
	registerTestChannel(b, &routeCaptureChannel{fakeChannel: board, name: channel.BoardChannelName})
	keeper := newFakeUploads(channel.UploadRoute{Channel: channel.BoardChannelName, ChatID: 3})
	keeper.delivery.MessageID, keeper.isUnfetched = 433, true
	b.sweepUploads(keeper)
	replies := board.sendRepliesSnapshot()
	if keeper.stage != "dropped" || len(replies) != 1 || replies[0].ReplyTo == nil || *replies[0].ReplyTo != 433 || len(telegram.sendRepliesSnapshot()) != 0 {
		t.Fatalf("stage %q after %+v", keeper.stage, replies)
	}

	keeper.stage, keeper.isUnfetched = "", true
	board.sendReplyErr = errors.New("this board is read-only")
	b.sweepUploads(keeper)
	replies = telegram.sendRepliesSnapshot()
	if keeper.stage != "dropped" || len(replies) != 1 || replies[0].ChatID != 42 || replies[0].ReplyTo != nil || !strings.Contains(replies[0].Text, "Site photos.zip") {
		t.Fatalf("a read-only board: stage %q, the owner's chat got %+v", keeper.stage, replies)
	}
}

// The row is written, but the store reports an error: the upload is done, so the session must hear of it.
func TestUploadWhoseStoreFailsAfterTheRowIsDelivered(t *testing.T) {
	isolateUploadState(t)
	b, _ := uploadBroker(t, "")
	defer b.Shutdown()
	_, frames := negotiatedHolder(t, b, uploadTopic, 1)
	b.Queue.SyncDirTestHook = func() error {
		b.Queue.SyncDirTestHook = nil
		return os.ErrPermission
	}
	answer := make(chan error, 1)
	inbound := uploadInbound(newFakeUploads(uploadTopicRoute()).delivery)
	b.Workers.Submit(uploadTopic, Job{Kind: JobUpload, Upload: &UploadJob{Inbound: inbound, ResultCh: answer}})
	if err := <-answer; err != nil {
		t.Fatal(err)
	}
	if f := nextDeliver(t, frames); f.Inbound.Text != inbound.Text {
		t.Fatalf("delivered %q", f.Inbound.Text)
	}
}

func TestUploadStoppedWorkerAnswers(t *testing.T) {
	b, _ := uploadBroker(t, "")
	defer b.Shutdown()
	worker := newRouteWorker(t.Context(), uploadTopic, time.Minute, b)
	worker.Stop()
	<-worker.Done()
	answer := make(chan error, 1)
	worker.queue <- Job{Kind: JobUpload, Upload: &UploadJob{Inbound: uploadInbound(newFakeUploads(uploadTopicRoute()).delivery), ResultCh: answer}}
	worker.drainOnShutdown()
	select {
	case err := <-answer:
		if !errors.Is(err, errWorkerStopped) {
			t.Fatalf("answered %v", err)
		}
	default:
		t.Fatal("the sweeper would wait for ever")
	}
}

func TestUploadLinkRoutes(t *testing.T) {
	isolateUploadState(t)
	b, _ := uploadBroker(t, "")
	defer b.Shutdown()
	stub := b.Stubs.Register("claude", os.Getpid(), "/proj", nil)
	board := MakeRouteKey(channel.BoardChannelName, 3, nil)
	for _, key := range []RouteKey{board, uploadTopic} {
		claimConfirmed(t, b, stub, key)
	}
	stub.SetOutputRoute(uploadTopic)
	if answer := toolCallForTest(t, b, stub, "1", "upload_link", nil); answer.Error == nil || !strings.Contains(answer.Error.Message, "need C3's web channel") {
		t.Fatalf("without the web channel: %+v", answer)
	}
	registerTestChannel(b, newFakeUploads(uploadTopicRoute()))
	if text := resultText(t, toolCallForTest(t, b, stub, "1", "upload_link", map[string]any{"channel": "telegram"})); strings.Contains(text, "WARNING") {
		t.Fatalf("a link a phone can open: %q", text)
	}
	if answer := toolCallForTest(t, b, stub, "1", "upload_link", map[string]any{"chat_id": 5}); answer.Error == nil {
		t.Fatal("a raw destination was accepted")
	}
	notForGuests := map[string]any{"not_for_guests": true}
	if answer := toolCallForTest(t, b, stub, "1", "upload_link", notForGuests); answer.Error != nil {
		t.Fatalf("without guests: %+v", answer.Error)
	}
	b.mutateMappings(func(mf *mappings.MappingsFile) { mf.AddGuestGroup(uploadTopic.ChatID) })
	if answer := toolCallForTest(t, b, stub, "1", "upload_link", notForGuests); answer.Error == nil || answer.Error.Message != errNotForGuests.Error() {
		t.Fatalf("with guests: %+v", answer)
	}
	stub.SetOutputRoute(board)
	if answer := toolCallForTest(t, b, stub, "1", "upload_link", nil); answer.Error == nil || !strings.Contains(answer.Error.Message, "a board has no upload link") {
		t.Fatalf("on a board: %+v", answer)
	}
}

type tooLargeChannel struct{ *fakeChannel }

func (tooLargeChannel) DownloadAttachment(string) (string, error) {
	return "", fmt.Errorf("telegram: file is too big: %w", channel.ErrAttachmentTooLarge)
}

func TestTooLargeAnswersOfferAnUploadLink(t *testing.T) {
	_, err := dispatchTool(tooLargeChannel{&fakeChannel{}}, uploadTopic, "download_attachment", map[string]any{"file_id": "F"})
	if err == nil || !strings.Contains(err.Error(), "call upload_link") || !errors.Is(err, channel.ErrAttachmentTooLarge) {
		t.Fatalf("a document over the limit: %v", err)
	}
	voice := voiceTooBigAgentText(err, 0)
	if !strings.Contains(voice, "call upload_link") {
		t.Fatalf("a voice note over the limit: %s", voice)
	}
	for _, text := range []string{err.Error(), voice} { // an adapter from before the tool has no upload_link
		if !strings.Contains(text, "restart this session") {
			t.Errorf("a session without the tool is left with nothing to do: %s", text)
		}
	}
}
