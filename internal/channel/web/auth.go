package web

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const sessionCookieName = "c3_web_session"

var errInvalidLogin = errors.New("link invalid or expired — request a fresh one")

type loginToken struct {
	userID   int64
	username string
	expires  time.Time
}

type session struct {
	userID        int64
	username      string
	created       time.Time
	lastSeen      time.Time
	savedLastSeen time.Time
	voice         bool
}

func randomID() (string, error) {
	buffer := make([]byte, 32)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buffer), nil
}

// MintLoginLink creates a single-use token for the configured operator. The
// token is carried only in the URL fragment.
func (c *Channel) MintLoginLink(userID int64) (string, error) {
	c.ensureState()
	if userID == 0 || userID != c.operatorID {
		return "", errors.New("web: login links are available only for the configured operator")
	}
	if address := c.MissingAddress(); address != "" {
		return "", fmt.Errorf("web: %s isn't an address of this computer yet (is its network or VPN up?); C3 opens the web chat as soon as it is", address)
	}
	token, err := randomID()
	if err != nil {
		return "", err
	}
	c.authMu.Lock()
	for existing, current := range c.tokens {
		if !c.now().Before(current.expires) {
			delete(c.tokens, existing)
		}
	}
	c.tokens[token] = loginToken{userID: userID, username: "operator", expires: c.now().Add(loginTokenTTL)}
	c.authMu.Unlock()
	return c.baseURL + "/auth#" + token, nil
}

func (c *Channel) HasLiveSession(userID int64) bool {
	c.endIdleSessions()
	c.authMu.Lock()
	defer c.authMu.Unlock()
	for _, current := range c.sessions {
		if current.userID == userID {
			return true
		}
	}
	return false
}

// endIdleSessions signs out every session idle for sessionIdleTTL and closes
// its streams. Each open stream calls it on its heartbeat: a page left open makes
// no request that would find its own sign-in too old.
func (c *Channel) endIdleSessions() {
	c.ensureState()
	now := c.now()
	var expired []string
	c.authMu.Lock()
	for key, current := range c.sessions {
		if now.Sub(current.lastSeen) >= sessionIdleTTL {
			delete(c.sessions, key)
			expired = append(expired, key)
		}
	}
	c.authMu.Unlock()
	if len(expired) == 0 {
		return
	}
	c.deleteClientMessagesForSessions(expired)
	for _, key := range expired {
		c.closeViewerStreams(key)
	}
	c.persistSessions("idle session eviction")
}

func (c *Channel) consumeToken(token string) (loginToken, bool) {
	now := c.now()
	c.authMu.Lock()
	defer c.authMu.Unlock()
	current, ok := c.tokens[token]
	if !ok {
		return loginToken{}, false
	}
	delete(c.tokens, token)
	if !now.Before(current.expires) {
		return loginToken{}, false
	}
	return current, true
}

func (c *Channel) createSession(token loginToken) (string, error) {
	cookieValue, err := randomID()
	if err != nil {
		return "", err
	}
	key := sessionKey(cookieValue)
	now := c.now()
	c.authMu.Lock()
	c.sessions[key] = &session{
		userID: token.userID, username: token.username,
		created: now, lastSeen: now, savedLastSeen: now,
	}
	c.authMu.Unlock()
	if err := c.saveSessions(); err != nil {
		c.authMu.Lock()
		delete(c.sessions, key)
		c.authMu.Unlock()
		return "", err
	}
	return cookieValue, nil
}

func (c *Channel) authenticate(r *http.Request, touch bool) (string, session, bool) {
	cookie, err := r.Cookie(sessionCookieName)
	if err != nil || cookie.Value == "" {
		return "", session{}, false
	}
	key := sessionKey(cookie.Value)
	now := c.now()
	persistTouch := false
	c.authMu.Lock()
	current, ok := c.sessions[key]
	if !ok {
		c.authMu.Unlock()
		return "", session{}, false
	}
	if now.Sub(current.lastSeen) >= sessionIdleTTL || c.operatorID != 0 && current.userID != c.operatorID {
		delete(c.sessions, key)
		c.authMu.Unlock()
		c.deleteClientMessagesForSessions([]string{key})
		c.closeViewerStreams(key)
		c.persistSessions("idle session eviction")
		return "", session{}, false
	}
	if touch {
		current.lastSeen = now
		if now.Sub(current.savedLastSeen) >= sessionTouchWriteInterval && !c.touchSaveInFlight {
			c.touchSaveInFlight = true
			persistTouch = true
		}
	}
	copy := *current
	c.authMu.Unlock()
	if persistTouch {
		save := func() {
			defer func() {
				c.authMu.Lock()
				c.touchSaveInFlight = false
				c.authMu.Unlock()
			}()
			c.persistSessions("session last_seen")
		}
		if !c.goBackground(save) {
			save() // shutting down: saved in the request, as before the background save
		}
	}
	return key, copy, true
}

func (c *Channel) destroySession(key string) {
	c.authMu.Lock()
	delete(c.sessions, key)
	c.authMu.Unlock()
	c.deleteClientMessagesForSessions([]string{key})
	c.closeViewerStreams(key)
	c.persistSessions("session logout")
}

// isStillSignedIn is what a stream asks once it is registered: a sign-out
// since its request was admitted found no stream to close.
func (c *Channel) isStillSignedIn(viewer boardViewer) bool {
	if viewer.isFront {
		return true // the front signs its viewer in and out
	}
	c.authMu.Lock()
	defer c.authMu.Unlock()
	return c.sessions[viewer.id] != nil
}

// closeViewerStreams ends a signed-out session's web and board streams.
func (c *Channel) closeViewerStreams(key string) {
	c.closeSessionStreams(key)
	c.board.closeViewerStreams(key)
}

func (c *Channel) deleteClientMessagesForSessions(sessionKeys []string) {
	deleted := make(map[string]bool, len(sessionKeys))
	for _, key := range sessionKeys {
		deleted[key] = true
	}
	c.clientMu.Lock()
	for key := range c.clientMessages {
		if deleted[key.sessionID] {
			delete(c.clientMessages, key)
		}
	}
	c.clientMu.Unlock()
}

func (c *Channel) setSessionCookie(w http.ResponseWriter, r *http.Request, id string) {
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookieName, Value: id, Path: "/", HttpOnly: true,
		SameSite: http.SameSiteLaxMode, Secure: r.TLS != nil || strings.HasPrefix(c.cfg.PublicURL, "https://"),
		MaxAge: int(sessionIdleTTL / time.Second), Expires: c.now().Add(sessionIdleTTL),
	})
}

func clearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name: sessionCookieName, Value: "", Path: "/", HttpOnly: true,
		SameSite: http.SameSiteLaxMode, MaxAge: -1,
	})
}

func (c *Channel) sameOrigin(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin != "" {
		return c.originAllowed(r, origin)
	}
	return r.Header.Get("Sec-Fetch-Site") == "same-origin"
}

func (c *Channel) eventsOriginAllowed(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	return origin == "" || c.originAllowed(r, origin)
}

// originAllowed: through the front only the front's own origin counts. The
// listener's address, or a loopback one, can be another machine's on the
// network the owner's browser is on.
func (c *Channel) originAllowed(r *http.Request, origin string) bool {
	if c.isFrontRequest(r) {
		return normalizeOrigin(origin) == normalizeOrigin(c.cfg.Front.Origin)
	}
	return c.allowedOrigin[normalizeOrigin(origin)]
}

func normalizeOrigin(origin string) string {
	parsed, err := url.Parse(origin)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return origin
	}
	parsed.Scheme = strings.ToLower(parsed.Scheme)
	parsed.Host = strings.ToLower(parsed.Host)
	if (parsed.Scheme == "http" && parsed.Port() == "80") || (parsed.Scheme == "https" && parsed.Port() == "443") {
		host := parsed.Hostname()
		if strings.Contains(host, ":") {
			parsed.Host = "[" + host + "]"
		} else {
			parsed.Host = host
		}
	}
	return parsed.String()
}

func (c *Channel) delayFailedAuth(remoteAddress string) {
	host, _, err := net.SplitHostPort(remoteAddress)
	if err != nil {
		host = remoteAddress
	}
	now := c.now()
	c.authMu.Lock()
	for remote, current := range c.failedAuth {
		if !current.After(now) {
			delete(c.failedAuth, remote)
		}
	}
	deadline := now.Add(c.failedAttemptDelay)
	if prior := c.failedAuth[host]; prior.After(now) {
		deadline = prior.Add(c.failedAttemptDelay)
	}
	ceiling := now.Add(maxFailedAuthDelay)
	if deadline.After(ceiling) {
		deadline = ceiling
	}
	c.failedAuth[host] = deadline
	c.authMu.Unlock()
	if wait := deadline.Sub(now); wait > 0 {
		c.sleep(wait)
	}
}

func (c *Channel) reserveLoginLink() bool {
	now := c.now()
	c.authMu.Lock()
	defer c.authMu.Unlock()
	cutoff := now.Add(-time.Hour)
	kept := c.loginLinkTimes[:0]
	for _, mintTime := range c.loginLinkTimes {
		if mintTime.After(cutoff) {
			kept = append(kept, mintTime)
		}
	}
	c.loginLinkTimes = kept
	if c.loginLinkInFlight || len(kept) >= loginLinkHourlyLimit || len(kept) > 0 && now.Sub(kept[len(kept)-1]) < loginLinkDebounce {
		return false
	}
	c.loginLinkInFlight = true
	return true
}

func (c *Channel) finishLoginLink(success bool) {
	c.authMu.Lock()
	defer c.authMu.Unlock()
	c.loginLinkInFlight = false
	if success {
		c.loginLinkTimes = append(c.loginLinkTimes, c.now())
	}
}
