package web

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/channel"
)

func (c *Channel) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /", c.handleIndex)
	mux.HandleFunc("GET /login", c.handleLogin)
	mux.HandleFunc("POST /login/link", c.handleLoginLink)
	mux.HandleFunc("GET /auth", c.handleAuthPage)
	mux.HandleFunc("POST /auth", c.handleAuth)
	mux.HandleFunc("POST /logout", c.handleLogout)
	mux.HandleFunc("GET /events", c.handleEvents)
	mux.HandleFunc("POST /send", c.handleSend)
	mux.HandleFunc("POST /voice-note", c.handleVoiceNote)
	mux.HandleFunc("POST /voice", c.handleVoicePreference)
	mux.HandleFunc("POST /speak", c.handleSpeak)
	mux.HandleFunc("GET /audio/unlock", c.handleAudioUnlock)
	mux.HandleFunc("GET /audio/{token}", c.handleAudio)
	mux.HandleFunc("GET /files/{token}", c.handleFile)
	mux.HandleFunc("GET /manifest.webmanifest", handleWebManifest)
	mux.HandleFunc("GET /icon.svg", handleWebIcon)
	mux.HandleFunc("GET /apple-touch-icon.png", handleAppleTouchIcon)
	mux.HandleFunc("GET /icon-192.png", handleIcon192)
	mux.HandleFunc("GET /icon-512.png", handleIcon512)
	mux.HandleFunc("GET /sw.js", handleServiceWorker)
	mux.HandleFunc("GET /healthz", c.handleHealth)
	mux.HandleFunc("GET /ca.crt", c.handleCACertificate)
	mux.HandleFunc("GET /board", c.handleBoardList)
	mux.HandleFunc("GET /board/{name}", c.handleBoardShell)
	mux.HandleFunc("GET /board/{name}/state", c.handleBoardState)
	mux.HandleFunc("GET /board/{name}/page", c.handleBoardPage)
	mux.HandleFunc("GET /board/{name}/history", c.handleBoardHistory)
	mux.HandleFunc("POST /board/{name}/restore", c.handleBoardRestore)
	mux.HandleFunc("GET /board/{name}/events", c.handleBoardEvents)
	mux.HandleFunc("POST /board/{name}/act", c.handleBoardAct)
	mux.HandleFunc("POST /board/{name}/file", c.handleBoardFile)
	mux.HandleFunc("POST /board/{name}/pencil/{id}/crop", c.handleBoardPencilCrop)
	mux.HandleFunc("GET /board/{name}/media/{id}", c.handleBoardMedia)
	mux.HandleFunc("POST /upload", c.handleUploadOpen)
	mux.HandleFunc("GET /upload/{link}", c.handleUploadPage)
	mux.HandleFunc("POST /upload/{link}/files", c.handleUploadRegister)
	mux.HandleFunc("HEAD /upload/{link}/files/{id}", c.handleUploadOffset)
	mux.HandleFunc("PATCH /upload/{link}/files/{id}", c.handleUploadPiece)
	mux.HandleFunc("DELETE /upload/{link}/files/{id}", c.handleUploadRemove)
	mux.HandleFunc("POST /upload/{link}/done", c.handleUploadDone)
	mux.HandleFunc("POST /board/{name}/upload", c.handleBoardUploadOpen)
	mux.HandleFunc("POST /board/{name}/upload/{link}/files", c.handleUploadRegister)
	mux.HandleFunc("HEAD /board/{name}/upload/{link}/files/{id}", c.handleUploadOffset)
	mux.HandleFunc("PATCH /board/{name}/upload/{link}/files/{id}", c.handleUploadPiece)
	mux.HandleFunc("DELETE /board/{name}/upload/{link}/files/{id}", c.handleUploadRemove)
	mux.HandleFunc("POST /board/{name}/close", c.handleBoardClose)
	mux.HandleFunc("POST /board/{name}/speak", c.handleBoardSpeak)
	mux.HandleFunc("GET /board/{name}/audio/unlock", c.handleAudioUnlock)
	mux.HandleFunc("GET /board/{name}/audio/{token}", c.handleBoardAudio)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if c.isOffFrontAlias(r) || c.isFrontRequest(r) && !c.isFrontRoute(r) {
			c.logBoardRouteRefusal(r, http.StatusNotFound, "not_found", "front_route")
			http.NotFound(w, r)
			return
		}
		// A boards-only front (local from) keeps its rules from before D044:
		// each board handler refuses anyone but the front's operator.
		if c.isFrontRequest(r) && c.isChatOnFront() && !c.admitFrontRequest(w, r) {
			c.logBoardRouteRefusal(r, http.StatusForbidden, "forbidden", "front_operator")
			return
		}
		isRead := r.Method == http.MethodGet || r.Method == http.MethodHead
		if isRead && strings.HasPrefix(r.URL.Path, channel.BoardAssetPathPrefix) {
			c.handleBoardAsset(w, r)
			return
		}
		if isRead && strings.HasPrefix(r.URL.Path, "/files/") {
			r.SetPathValue("token", strings.TrimPrefix(r.URL.Path, "/files/"))
			c.handleFile(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

const documentContentSecurityPolicy = "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; font-src data:; media-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'self'; sandbox allow-scripts"

func (c *Channel) handleFile(w http.ResponseWriter, r *http.Request) {
	if _, status := c.boardViewer(r, false); status != 0 {
		http.Error(w, "authentication required", status)
		return
	}
	path, err := c.localFilePath(r.PathValue("token"))
	if err != nil {
		http.NotFound(w, r)
		return
	}
	file, err := os.OpenFile(path, os.O_RDONLY|openNoFollow, 0)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}
	name := c.documentResponseName(r.PathValue("token"), filepath.Base(path))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Disposition", fmt.Sprintf("inline; filename=%q", name))
	w.Header().Set("Content-Security-Policy", documentContentSecurityPolicy)
	w.Header().Set("Connection-Allowlist", "()") // as for a board's page
	w.Header().Set("Referrer-Policy", "no-referrer")
	http.ServeContent(w, r, name, info.ModTime(), file)
}

func (c *Channel) documentResponseName(token, fallback string) string {
	url := "/files/" + token
	name := ""
	c.replayMu.Lock()
	for index := len(c.replay) - 1; index >= 0; index-- {
		attachment := c.replay[index].payload.Attachment
		if attachment != nil && attachment.URL == url {
			name = attachment.Name
			break
		}
	}
	c.replayMu.Unlock()
	name = filepath.Base(strings.ReplaceAll(name, `\`, "/"))
	name = strings.Map(func(character rune) rune {
		if character < 0x20 || character == 0x7f || character == '"' || character == '\\' {
			return '_'
		}
		return character
	}, name)
	if name == "" || name == "." {
		return fallback
	}
	return name
}

func (c *Channel) handleCACertificate(w http.ResponseWriter, r *http.Request) {
	if !c.cfg.TLS {
		http.NotFound(w, r)
		return
	}
	certificate := c.caCertificatePEM()
	if len(certificate) == 0 {
		http.NotFound(w, r)
		return
	}
	setPageHeaders(w)
	w.Header().Set("Content-Type", "application/x-x509-ca-cert")
	w.Header().Set("Content-Disposition", `attachment; filename="c3-web-ca.crt"`)
	_, _ = w.Write(certificate)
}

func (c *Channel) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	if _, status := c.boardViewer(r, false); status != 0 {
		refuseBoardPage(w, r, status)
		return
	}
	c.servePage(w, "page.html")
}

func (c *Channel) handleLogin(w http.ResponseWriter, _ *http.Request) {
	c.servePage(w, "login.html")
}

func (c *Channel) handleAuthPage(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Referrer-Policy", "no-referrer")
	c.servePage(w, "auth.html")
}

func (c *Channel) servePage(w http.ResponseWriter, name string) {
	page, err := pages.ReadFile(name)
	if err != nil {
		http.Error(w, "page unavailable", http.StatusInternalServerError)
		return
	}
	setPageHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(page)
}

func setPageHeaders(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self'; media-src 'self'; worker-src 'self'; manifest-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
	w.Header().Set("Permissions-Policy", "microphone=(self), camera=()")
}

func handleWebManifest(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "manifest.webmanifest", "application/manifest+json")
}

func handleWebIcon(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "icon.svg", "image/svg+xml")
}

func handleAppleTouchIcon(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "apple-touch-icon.png", "image/png")
}

func handleIcon192(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "icon-192.png", "image/png")
}

func handleIcon512(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "icon-512.png", "image/png")
}

func handleServiceWorker(w http.ResponseWriter, _ *http.Request) {
	serveEmbeddedAsset(w, "sw.js", "text/javascript")
}

func serveEmbeddedAsset(w http.ResponseWriter, name, contentType string) {
	asset, err := pages.ReadFile(name)
	if err != nil {
		http.Error(w, "asset unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Type", contentType)
	_, _ = w.Write(asset)
}

func (c *Channel) handleAuth(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	var body struct {
		Token string `json:"token"`
	}
	if err := decodeJSON(w, r, &body); err != nil || body.Token == "" {
		c.denyAuth(w, r)
		return
	}
	token, ok := c.consumeToken(body.Token)
	if !ok {
		c.denyAuth(w, r)
		return
	}
	sessionID, err := c.createSession(token)
	if err != nil {
		http.Error(w, "authentication unavailable", http.StatusInternalServerError)
		return
	}
	c.setSessionCookie(w, r, sessionID)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (c *Channel) denyAuth(w http.ResponseWriter, r *http.Request) {
	c.delayFailedAuth(r.RemoteAddr)
	setPageHeaders(w)
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = io.WriteString(w, errInvalidLogin.Error()+"\n")
}

func (c *Channel) handleLogout(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, postBodyLimit)
	if body, err := io.ReadAll(r.Body); err != nil || len(strings.TrimSpace(string(body))) != 0 {
		http.Error(w, "request body must be empty", http.StatusBadRequest)
		return
	}
	sessionID, _, ok := c.authenticate(r, false)
	if !ok {
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	c.destroySession(sessionID)
	clearSessionCookie(w)
	w.WriteHeader(http.StatusNoContent)
}

func (c *Channel) handleSend(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		writeSendError(w, http.StatusForbidden, "not allowed")
		return
	}
	viewer, status := c.boardViewer(r, true)
	if status != 0 {
		writeSendError(w, status, "sign in again")
		return
	}
	var body struct {
		Text     string `json:"text"`
		ClientID string `json:"client_id"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeSendError(w, http.StatusRequestEntityTooLarge, "message too long")
		} else {
			writeSendError(w, http.StatusBadRequest, "invalid request")
		}
		return
	}
	if !validSendText(body.Text) || body.ClientID == "" {
		writeSendError(w, http.StatusBadRequest, "invalid request")
		return
	}
	if utf8.RuneCountInString(body.Text) > maxMessageRunes {
		writeSendError(w, http.StatusRequestEntityTooLarge, "message too long")
		return
	}
	key := clientMessageKey{sessionID: viewer.id, clientID: body.ClientID}
	messageID, status, err := c.acceptInbound(c.webChatInbound(), key, viewer.sender, body.Text)
	if errors.Is(err, errClientIDConflict) {
		writeSendError(w, status, err.Error())
		return
	}
	if status == http.StatusForbidden {
		writeSendError(w, status, "not allowed")
		return
	}
	if status == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "2")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		MessageID int64 `json:"message_id"`
	}{MessageID: messageID})
}

func writeSendError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Error string `json:"error"`
	}{Error: message})
}

func (c *Channel) handleLoginLink(w http.ResponseWriter, r *http.Request) {
	c.postDeadline(w, r)
	if !c.sameOrigin(r) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	limited := http.MaxBytesReader(w, r.Body, postBodyLimit)
	body, err := io.ReadAll(limited)
	if err != nil || strings.TrimSpace(string(body)) != "" {
		http.Error(w, "request body must be empty", http.StatusBadRequest)
		return
	}
	if !c.reserveLoginLink() {
		w.Header().Set("Retry-After", "60")
		http.Error(w, "a login link was requested recently", http.StatusTooManyRequests)
		return
	}
	delivery, ok := c.host.(loginDeliveryHost)
	if !ok {
		c.finishLoginLink(false)
		http.Error(w, "login-link delivery unavailable", http.StatusServiceUnavailable)
		return
	}
	sent, err := delivery.SendWebLoginLink("requested from the web login page")
	c.finishLoginLink(err == nil && sent)
	if err != nil {
		http.Error(w, "login-link delivery unavailable", http.StatusServiceUnavailable)
		return
	}
	if !sent {
		w.Header().Set("Retry-After", "60")
		http.Error(w, "a login link was requested recently", http.StatusTooManyRequests)
		return
	}
	w.WriteHeader(http.StatusAccepted)
}

func (c *Channel) handleEvents(w http.ResponseWriter, r *http.Request) {
	if !c.eventsOriginAllowed(r) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	viewer, status := c.boardViewer(r, true)
	if status != 0 {
		http.Error(w, "authentication required", status)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	client, replay, incomplete := c.connectStream(viewer.id, r.Header.Get("Last-Event-ID"))
	defer c.removeStream(viewer.id, client)
	if !c.isStillSignedIn(viewer) {
		return
	}
	c.authMu.Lock()
	voiceFlag := c.voiceFlagLocked(viewer)
	voice := voiceFlag != nil && *voiceFlag
	c.authMu.Unlock()
	if err := writeSSE(w, prefsEvent(viewer, voice)); err != nil {
		return
	}
	if err := writeSSE(w, c.presenceEvent(true)); err != nil {
		return
	}
	if incomplete {
		_ = writeSSE(w, streamEvent{kind: "status", payload: streamPayload{Text: "history may be incomplete", Timestamp: streamTimestamp(c.now())}})
	}
	for _, event := range replay {
		event.payload.Replay = true
		if err := writeSSE(w, event); err != nil {
			return
		}
	}
	flusher.Flush()

	heartbeat := time.NewTicker(c.heartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case event := <-client.events:
			if err := writeSSE(w, event); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			c.endIdleSessions()
			if _, err := io.WriteString(w, ":hb\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-client.done:
			return
		case <-r.Context().Done():
			return
		}
	}
}

func writeSSE(w io.Writer, event streamEvent) error {
	data, err := marshalStreamEvent(event)
	if err != nil {
		return err
	}
	if event.sequence > 0 {
		if _, err := fmt.Fprintf(w, "id: %d\n", event.sequence); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.kind, data)
	return err
}

func (c *Channel) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "ok\n")
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	return decodeJSONLimit(w, r, target, postBodyLimit)
}

func decodeJSONLimit(w http.ResponseWriter, r *http.Request, target any, limit int64) error {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("request must contain one JSON value")
	}
	return nil
}

func (c *Channel) postDeadline(w http.ResponseWriter, r *http.Request) {
	deadline := time.Now().Add(15 * time.Second)
	controller := http.NewResponseController(w)
	_ = controller.SetReadDeadline(deadline)
	_ = controller.SetWriteDeadline(deadline)
}
