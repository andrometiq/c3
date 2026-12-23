// Package web provides C3's private, browser-based text channel.
package web

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
	"github.com/Andrometiq/c3/internal/mappings"
)

const (
	Name                  = "web"
	defaultListen         = "127.0.0.1:8371"
	maxMessageRunes       = 16000
	postBodyLimit         = 64 << 10
	loginTokenTTL         = 10 * time.Minute
	sessionIdleTTL        = 24 * time.Hour
	clientMessageTTL      = 10 * time.Minute
	loginLinkDebounce     = 60 * time.Second
	loginLinkHourlyLimit  = 5
	replayLimit           = 200
	maxFailedAuthDelay    = 5 * time.Second
	defaultVoiceRetention = 200
	defaultPruneInterval  = 30 * time.Second
	defaultStopTimeout    = 5 * time.Second
	filesDirectoryName    = "files"
	filesRetention        = 200
	maxDocumentBytes      = 5 << 20
	bindRetryFirst        = time.Second
	bindRetryMax          = 30 * time.Second
)

var errUnsupported = errors.New("web: operation unsupported")

//go:generate ffmpeg -hide_banner -loglevel error -y -f lavfi -i anullsrc=r=24000:cl=mono -t 0.3 -codec:a libmp3lame -b:a 24k -write_xing 0 -id3v2_version 0 unlock.mp3
//go:generate go run ./internal/genicon
//go:embed *.html *.js *.png *.svg *.webmanifest unlock.mp3
var pages embed.FS

// Config is the channels.web stanza.
type Config struct {
	Enabled   *bool              `json:"enabled,omitempty"`
	Listen    string             `json:"listen,omitempty"`
	PublicURL string             `json:"public_url,omitempty"`
	TLS       bool               `json:"tls,omitempty"`
	Front     mappings.WebFront  `json:"front,omitzero"`
	Upload    mappings.WebUpload `json:"upload,omitzero"`
}

type telegramConfig struct {
	MasterUserID int64 `json:"master_user_id"`
	DMChatID     int64 `json:"dm_chat_id"`
}

type registrationHost interface {
	ChannelRegistered(name string) bool
}

type allowlistHost interface {
	UserAllowed(userID int64) bool
}

type queuedIDHost interface {
	MaxQueuedMessageID(channelName string, chatID int64, topicID *int64) (int64, error)
}

type loginDeliveryHost interface {
	SendWebLoginLink(requestedBy string) (sent bool, err error)
}

// Channel implements channel.Channel and the optional browser, local-audio,
// readback, and certificate capabilities used by the broker.
type Channel struct {
	host       channel.Host
	cfg        Config
	operatorID int64

	lifecycleMu   sync.Mutex
	server        *http.Server
	listeners     []net.Listener
	cancel        context.CancelFunc
	listen        string
	baseURL       string
	allowedOrigin map[string]bool

	idMu             sync.Mutex
	nextReplyID      int64
	nextInboundFloor int64

	authMu            sync.Mutex
	tokens            map[string]loginToken
	sessions          map[string]*session
	failedAuth        map[string]time.Time
	loginLinkTimes    []time.Time
	loginLinkInFlight bool
	touchSaveInFlight bool
	frontVoice        bool // the front viewer's spoken-replies preference, never persisted

	clientMu            sync.Mutex
	clientMessages      map[clientMessageKey]*clientMessage
	boardClientMessages map[clientMessageKey]*clientMessage // never persisted
	voiceRetention      int

	streamMu   sync.Mutex
	streams    map[string]map[*streamClient]struct{}
	presenceMu sync.RWMutex
	holder     *channel.RouteHolder

	replayMu    sync.Mutex
	replay      []streamEvent
	nextEventID int64

	persistMu       sync.Mutex
	stateDirectory  string
	stateReady      bool
	replayLineCount int

	now                func() time.Time
	sleep              func(time.Duration)
	failedAttemptDelay time.Duration
	heartbeatInterval  time.Duration
	listenFunc         func(network, address string) (net.Listener, error)
	interfaceAddresses func() ([]net.Addr, error)

	speechMu      sync.Mutex
	speechActive  int
	speechQueue   []speechJob
	speechContext context.Context
	speechCancel  context.CancelFunc

	audioMu    sync.Mutex
	audioCache map[string]cachedAudio
	audioBytes int64

	speechErrorMu   sync.Mutex
	lastSpeechError time.Time

	tlsMu       sync.RWMutex
	tlsMaterial certificateMaterial

	pruneMu       sync.Mutex
	pruneRunning  map[string]bool
	pruneLastAt   map[string]time.Time
	pruneAgain    map[string]bool        // asked while one ran: runs once more after it
	pruneTimers   map[string]*time.Timer // a prune asked for within the window, due when it ends
	pruneInterval time.Duration

	// bgWg counts background work (a debounced prune, a session save) that
	// Stop waits for. Once Stop has begun (bgStopping, under bgMu) none
	// starts, so no Add can race Stop's Wait.
	bgMu        sync.Mutex
	bgStopping  bool
	bgWg        sync.WaitGroup
	stopTimeout time.Duration // Stop's whole budget: the server's shutdown, then the background work

	board   *boardChannel
	uploads *uploadStore // nil when its state could not be read
}

var _ channel.Channel = (*Channel)(nil)
var _ channel.LoginLinker = (*Channel)(nil)
var _ channel.PresenceNotifier = (*Channel)(nil)
var _ channel.LocalAudioProvider = (*Channel)(nil)
var _ channel.AttachmentOwner = (*Channel)(nil)
var _ channel.ReadbackSender = (*Channel)(nil)
var _ channel.CertificateProvider = (*Channel)(nil)
var _ channel.ChatFrontProvider = (*Channel)(nil)
var _ channel.UploadKeeper = (*Channel)(nil)

// New returns an unstarted channel.
func New() *Channel {
	speechContext, speechCancel := context.WithCancel(context.Background())
	c := &Channel{
		tokens:              make(map[string]loginToken),
		sessions:            make(map[string]*session),
		failedAuth:          make(map[string]time.Time),
		clientMessages:      make(map[clientMessageKey]*clientMessage),
		boardClientMessages: make(map[clientMessageKey]*clientMessage),
		streams:             make(map[string]map[*streamClient]struct{}),
		now:                 time.Now,
		sleep:               time.Sleep,
		failedAttemptDelay:  500 * time.Millisecond,
		heartbeatInterval:   20 * time.Second,
		allowedOrigin:       make(map[string]bool),
		listenFunc:          net.Listen,
		voiceRetention:      defaultVoiceRetention,
		pruneInterval:       defaultPruneInterval,
		stopTimeout:         defaultStopTimeout,
		speechContext:       speechContext,
		speechCancel:        speechCancel,
		audioCache:          make(map[string]cachedAudio),
	}
	c.board = newBoardChannel(c)
	return c
}

func (c *Channel) Name() string { return Name }

// textFormats is the web chat's format sheet for agents: what page.html's
// renderText shows. TestRenderTextWithNode fails for an entry it can't prove.
var textFormats = []string{
	"**bold**", "_italic_", "~~strike~~", "||spoiler||", "`code`", "```lang⏎code⏎```", "[text](url)", "## heading",
	"- list", "1. list", "| a | b |⏎|---|---|⏎| 1 | 2 |", "> quote", "---",
}

func (c *Channel) Capabilities() c3types.Capabilities {
	return c3types.Capabilities{
		Channel: Name, RichText: true, Formats: textFormats, SpokenReplies: true, RichTables: true, MaxMessageRunes: maxMessageRunes,
		EditMessages: true, Typing: true, MediaKinds: []c3types.MediaKind{c3types.MediaFile},
		OriginalFile: true, MaxSendBytes: maxDocumentBytes,
	}
}

// Start validates the private listener and operator identity before accepting
// any browser traffic. When this host doesn't have the listen address yet (a
// tailnet address comes up after boot), Start succeeds and the bind is retried
// until it works: sessions hold web and board routes meanwhile. Any other bind
// failure is refused.
func (c *Channel) Start(ctx context.Context, host channel.Host) error {
	if host == nil {
		return errors.New("web: nil host")
	}
	c.ensureState()
	c.bgMu.Lock()
	c.bgStopping = false
	c.bgMu.Unlock()
	registered, ok := host.(registrationHost)
	if !ok || !registered.ChannelRegistered("telegram") {
		return c.refuse(host, "telegram must be registered before web")
	}
	if err := host.Config(Name, &c.cfg); err != nil {
		return c.refuse(host, "read config: %v", err)
	}
	if err := validateConfig(c.cfg); err != nil {
		return c.refuse(host, "%v", err)
	}
	if err := c.loadState(host); err != nil {
		return c.refuse(host, "load state: %v", err)
	}
	var telegram telegramConfig
	if err := host.Config("telegram", &telegram); err != nil {
		return c.refuse(host, "read telegram operator config: %v", err)
	}
	if telegram.MasterUserID == 0 {
		return c.refuse(host, "channels.telegram.master_user_id is required")
	}
	allowed, ok := host.(allowlistHost)
	if !ok || !allowed.UserAllowed(telegram.MasterUserID) {
		return c.refuse(host, "channels.telegram.master_user_id is not allowlisted")
	}
	if telegram.DMChatID == 0 {
		host.Logf("web: WARNING channels.telegram.dm_chat_id is 0; login links cannot be delivered")
	}

	listen := c.cfg.Listen
	if listen == "" {
		listen = defaultListen
	}
	hostName, _, _ := net.SplitHostPort(listen)
	if !isLoopbackHost(hostName) {
		host.Logf("web: WARNING listen=%s is non-loopback; the web session can drive an agent on this machine", listen)
	}
	if !mappings.WebPublicURLIsPrivate(c.cfg.PublicURL) {
		host.Logf("web: WARNING public_url host is neither loopback nor *.ts.net; keep the agent-driving surface private")
	}

	if seed, ok := host.(queuedIDHost); ok {
		maxID, err := seed.MaxQueuedMessageID(Name, telegram.MasterUserID, nil)
		if err != nil {
			return c.refuse(host, "read held queue for message-id seed: %v", err)
		}
		c.idMu.Lock()
		seedRaisedFloor := maxID > c.nextInboundFloor
		if seedRaisedFloor {
			c.nextInboundFloor = maxID
		}
		c.idMu.Unlock()
		if seedRaisedFloor {
			if err := c.saveSessions(); err != nil {
				return c.refuse(host, "persist held queue message-id seed: %v", err)
			}
		}
	}
	configuredHost, configuredPort, _ := net.SplitHostPort(listen)
	if c.cfg.TLS {
		if c.cfg.PublicURL == "" {
			return c.refuse(host, "tls requires public_url")
		}
		if !mappings.WebTLSListenHostAllowed(configuredHost) {
			return c.refuse(host, "tls listen host must be loopback, localhost, or a Tailscale address; all-interfaces binds are refused")
		}
		publicURL, _ := url.Parse(c.cfg.PublicURL)
		if isLoopbackHost(configuredHost) && !isLoopbackHost(publicURL.Hostname()) {
			return c.refuse(host, "phone cannot reach a loopback-only listener")
		}
	}
	listeners, bindErr := c.bind(listen)
	if bindErr != nil && !isAddressMissing(bindErr) {
		return c.refuse(host, "%v", bindErr)
	}
	actualListen := listen
	if bindErr == nil {
		actualListen = listeners[0].Addr().String()
	}
	_, actualPort, _ := net.SplitHostPort(actualListen)
	if configuredHost == "" {
		configuredHost = "127.0.0.1"
	}
	caGenerated := false
	if c.cfg.TLS {
		var err error
		caGenerated, err = c.prepareTLS(net.JoinHostPort(configuredHost, configuredPort))
		if err != nil {
			closeListeners(listeners)
			return c.refuse(host, "tls: %v", err)
		}
	}
	baseURL := c.cfg.PublicURL
	if baseURL == "" {
		baseURL = "http://" + net.JoinHostPort(configuredHost, actualPort)
	}
	scheme := "http"
	if c.cfg.TLS {
		scheme = "https"
	}
	allowedOrigins := map[string]bool{
		normalizeOrigin(scheme + "://" + net.JoinHostPort("127.0.0.1", actualPort)): true,
		normalizeOrigin(scheme + "://" + net.JoinHostPort("localhost", actualPort)): true,
		normalizeOrigin(scheme + "://" + net.JoinHostPort("::1", actualPort)):       true,
		normalizeOrigin(baseURL): true,
	}
	if c.hasFront() {
		allowedOrigins[normalizeOrigin(c.cfg.Front.Origin)] = true
		if !c.isChatOnFront() {
			host.Logf("web: front.from %s is local (loopback, this host's own address, or interfaces unreadable); the front serves boards only, not the web chat, while it stays local", c.cfg.Front.From)
		}
	}

	c.uploads = c.openUploads(host)
	childContext, cancel := context.WithCancel(ctx)
	server := &http.Server{
		Handler:           c.routes(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	if c.cfg.TLS {
		server.TLSConfig = c.tlsConfig()
	}
	c.lifecycleMu.Lock()
	c.host = host
	c.operatorID = telegram.MasterUserID
	c.listeners = listeners
	c.server = server
	c.cancel = cancel
	c.listen = actualListen
	c.baseURL = strings.TrimSuffix(baseURL, "/")
	c.allowedOrigin = allowedOrigins
	c.lifecycleMu.Unlock()

	serve := func(listener net.Listener) {
		var err error
		if c.cfg.TLS {
			err = server.ServeTLS(listener, "", "")
		} else {
			err = server.Serve(listener)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			host.Logf("web: listener stopped: %v", err)
		}
	}
	serveAll := func(listeners []net.Listener) {
		for _, current := range listeners {
			go serve(current)
		}
		if c.cfg.TLS {
			host.Logf("web: listening https://%s (tls: private CA sha256 %s)", actualListen, c.caFingerprint())
		} else {
			host.Logf("web: listening on %s", actualListen)
		}
	}
	go func() {
		<-childContext.Done()
		shutdownContext, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if c.uploads != nil {
			c.uploads.stop()
		}
		_ = server.Shutdown(shutdownContext)
		c.closeAllStreams()
	}()
	if bindErr == nil {
		serveAll(listeners)
	} else {
		host.Logf("web: %v; this host doesn't have that address yet, retrying until it does", bindErr)
		c.goBackground(func() {
			bound := c.bindWhenAddressComes(childContext, host, listen, bindErr)
			c.lifecycleMu.Lock()
			isCurrent := c.server == server // false once Stop has begun
			if isCurrent {
				c.listeners = bound
			}
			c.lifecycleMu.Unlock()
			if !isCurrent {
				closeListeners(bound)
			} else if bound != nil {
				serveAll(bound)
			}
		})
	}
	if caGenerated {
		host.Logf("web: new CA generated — run 'c3-broker web ca' to send it to the operator")
	}
	return nil
}

// bind opens the listener and, for TLS on a non-loopback address, its loopback
// twin on the same port: both or neither.
func (c *Channel) bind(listen string) ([]net.Listener, error) {
	listener, err := c.listenFunc("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", listen, err)
	}
	listeners := []net.Listener{listener}
	hostName, _, _ := net.SplitHostPort(listen)
	if c.cfg.TLS && hostName != "" && !isLoopbackHost(hostName) {
		_, port, _ := net.SplitHostPort(listener.Addr().String())
		loopbackListen := net.JoinHostPort("127.0.0.1", port)
		loopbackListener, err := c.listenFunc("tcp", loopbackListen)
		if err != nil {
			_ = listener.Close()
			return nil, fmt.Errorf("listen %s: %w", loopbackListen, err)
		}
		listeners = append(listeners, loopbackListener)
	}
	return listeners, nil
}

// bindWhenAddressComes retries bind with a growing wait, logging an error only
// when it changes, and returns nil once ctx is done.
func (c *Channel) bindWhenAddressComes(ctx context.Context, host channel.Host, listen string, lastErr error) []net.Listener {
	for wait := bindRetryFirst; ; wait = min(2*wait, bindRetryMax) {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
		listeners, err := c.bind(listen)
		if err == nil {
			return listeners
		}
		if err.Error() != lastErr.Error() {
			host.Logf("web: %v; still retrying", err)
			lastErr = err
		}
	}
}

// isAddressMissing: the bind failed because no interface of this host has the
// address. 10049 is Windows' WSAEADDRNOTAVAIL, which syscall doesn't name.
func isAddressMissing(err error) bool {
	return errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.Errno(10049))
}

// MissingAddress is the configured address while C3 waits for this host to have
// it, else "".
func (c *Channel) MissingAddress() string {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.server == nil || len(c.listeners) > 0 {
		return ""
	}
	return c.listen
}

func closeListeners(listeners []net.Listener) {
	for _, listener := range listeners {
		_ = listener.Close()
	}
}

func (c *Channel) refuse(host channel.Host, format string, args ...any) error {
	err := fmt.Errorf("web: "+format, args...)
	host.Logf("%v", err)
	return err
}

func (c *Channel) Stop() error {
	c.bgMu.Lock()
	c.bgStopping = true // no background work starts from here on
	c.bgMu.Unlock()
	c.pruneMu.Lock()
	for name, timer := range c.pruneTimers {
		timer.Stop()
		delete(c.pruneTimers, name)
	}
	c.pruneMu.Unlock()
	if c.uploads != nil {
		c.uploads.stop() // here too, so that no sweep of the broker's writes after Stop
	}
	timeout := c.stopTimeout
	if timeout <= 0 {
		timeout = defaultStopTimeout
	}
	ctx, cancelShutdown := context.WithTimeout(context.Background(), timeout)
	defer cancelShutdown()
	c.lifecycleMu.Lock()
	server, cancel := c.server, c.cancel
	listeners := append([]net.Listener(nil), c.listeners...)
	c.server = nil
	c.listeners = nil
	c.cancel = nil
	c.lifecycleMu.Unlock()
	if c.speechCancel != nil {
		c.speechCancel()
	}
	if cancel != nil {
		cancel()
	}
	if server == nil {
		closeListeners(listeners)
		return c.waitBackgroundUntil(ctx)
	}
	err := server.Shutdown(ctx)
	closeListeners(listeners)
	c.closeAllStreams()
	if waited := c.waitBackgroundUntil(ctx); err == nil {
		err = waited
	}
	return err
}

// isStopping: Stop has begun.
func (c *Channel) isStopping() bool {
	c.bgMu.Lock()
	defer c.bgMu.Unlock()
	return c.bgStopping
}

// goBackground runs work on a goroutine Stop waits for, unless Stop has
// begun: then it starts nothing and reports false.
func (c *Channel) goBackground(work func()) bool {
	c.bgMu.Lock()
	defer c.bgMu.Unlock()
	if c.bgStopping {
		return false
	}
	c.bgWg.Add(1)
	go func() {
		defer c.bgWg.Done()
		work()
	}()
	return true
}

// waitBackgroundUntil waits for background work, no longer than ctx allows: a
// stuck disk write doesn't hold shutdown.
func (c *Channel) waitBackgroundUntil(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		c.bgWg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("web: background work still running at shutdown: %w", ctx.Err())
	}
}

func (c *Channel) waitBackground() {
	c.bgWg.Wait()
}

func (c *Channel) ensureState() {
	if c.now == nil {
		c.now = time.Now
	}
	if c.sleep == nil {
		c.sleep = time.Sleep
	}
	if c.failedAttemptDelay == 0 {
		c.failedAttemptDelay = 500 * time.Millisecond
	}
	if c.heartbeatInterval == 0 {
		c.heartbeatInterval = 20 * time.Second
	}
	if c.tokens == nil {
		c.tokens = make(map[string]loginToken)
	}
	if c.sessions == nil {
		c.sessions = make(map[string]*session)
	}
	if c.failedAuth == nil {
		c.failedAuth = make(map[string]time.Time)
	}
	if c.clientMessages == nil {
		c.clientMessages = make(map[clientMessageKey]*clientMessage)
	}
	if c.boardClientMessages == nil {
		c.boardClientMessages = make(map[clientMessageKey]*clientMessage)
	}
	if c.board == nil {
		c.board = newBoardChannel(c)
	}
	if c.streams == nil {
		c.streams = make(map[string]map[*streamClient]struct{})
	}
	if c.allowedOrigin == nil {
		c.allowedOrigin = make(map[string]bool)
	}
	if c.listenFunc == nil {
		c.listenFunc = net.Listen
	}
	if c.voiceRetention == 0 {
		c.voiceRetention = defaultVoiceRetention
	}
	if c.audioCache == nil {
		c.audioCache = make(map[string]cachedAudio)
	}
	if c.speechContext == nil {
		c.speechContext, c.speechCancel = context.WithCancel(context.Background())
	}
}

func validateConfig(cfg Config) error {
	listen := cfg.Listen
	if listen == "" {
		listen = defaultListen
	}
	_, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("listen must be host:port: %w", err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("listen has invalid port %q", port)
	}
	if cfg.PublicURL != "" && !mappings.IsHTTPSOrigin(cfg.PublicURL) {
		return errors.New("public_url must be https://host[:port] with no path, query, fragment, userinfo, or invalid port")
	}
	if err := mappings.ValidateWebFront(cfg.Front); err != nil {
		return err
	}
	return mappings.ValidateWebUpload(cfg.Upload)
}

func isLoopbackHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
