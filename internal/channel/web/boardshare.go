package web

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/channel"
)

const (
	shareViewerPrefix    = "share:"
	boardShareCookieName = "c3_board_share"
	boardShareHeaderName = "X-Board-Share"
	boardShareIDPrefix   = "sh_"
)

var (
	errPublicShareDisabled = errors.New("channels.web.public_share is not configured")
	errNoBoardShare        = errors.New("board: no such share")
)

type publicShareContextKey struct{}

func withPublicShareContext(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), publicShareContextKey{}, true))
}

func isPublicShareRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	v, _ := r.Context().Value(publicShareContextKey{}).(bool)
	return v
}

func shareViewerID(shareID string) string {
	return shareViewerPrefix + shareID
}

func sha256Hex(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func randomShareID() (string, error) {
	var buf [6]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return boardShareIDPrefix + hex.EncodeToString(buf[:]), nil
}

func normalizeShareLabel(raw string) string {
	label := trimRunes(oneLine(strings.TrimSpace(raw)), channel.BoardShareLabelRunes)
	if label == "" {
		return "Guest"
	}
	return label
}

func normalizeShareSenderID(raw string) string {
	return trimRunes(oneLine(strings.TrimSpace(raw)), channel.BoardShareSenderRunes)
}

func normalizeShareRole(raw string) (string, error) {
	role := strings.ToLower(strings.TrimSpace(raw))
	switch role {
	case "", channel.BoardShareRoleEditor:
		return channel.BoardShareRoleEditor, nil
	case channel.BoardShareRoleViewer:
		return channel.BoardShareRoleViewer, nil
	default:
		return "", fmt.Errorf("board: invalid share role %q (want %q or %q)", raw, channel.BoardShareRoleEditor, channel.BoardShareRoleViewer)
	}
}

func (s *boardShare) isActiveAt(now time.Time) bool {
	if s == nil || s.Revoked {
		return false
	}
	if s.ExpiresAt != nil && !now.Before(*s.ExpiresAt) {
		return false
	}
	return true
}

func (c *Channel) publicShareOrigin() string {
	c.lifecycleMu.Lock()
	ps := c.cfg.PublicShare
	c.lifecycleMu.Unlock()
	if ps == nil || ps.PublicURL == "" {
		return ""
	}
	return strings.TrimSuffix(normalizeOrigin(ps.PublicURL), "/")
}

// publicShareHandler serves ONLY board share routes on the isolated public_share
// plain-HTTP listener: GET /board/assets/board.js and per-board shell/API routes.
// Operator login, web chat, board listing, /files, /healthz, and /close are
// never reachable here.
func (c *Channel) publicShareHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /board/{name}", c.handleBoardShell)
	mux.HandleFunc("GET /board/{name}/state", c.handleBoardState)
	mux.HandleFunc("GET /board/{name}/page", c.handleBoardPage)
	mux.HandleFunc("GET /board/{name}/events", c.handleBoardEvents)
	mux.HandleFunc("POST /board/{name}/act", c.handleBoardAct)
	mux.HandleFunc("POST /board/{name}/file", c.handleBoardFile)
	mux.HandleFunc("POST /board/{name}/pencil/{id}/crop", c.handleBoardPencilCrop)
	mux.HandleFunc("GET /board/{name}/media/{id}", c.handleBoardMedia)
	mux.HandleFunc("POST /board/{name}/speak", c.handleBoardSpeak)
	mux.HandleFunc("GET /board/{name}/audio/unlock", c.handleAudioUnlock)
	mux.HandleFunc("GET /board/{name}/audio/{token}", c.handleBoardAudio)
	mux.HandleFunc("POST /board/{name}/close", func(w http.ResponseWriter, _ *http.Request) {
		writeBoardError(w, http.StatusForbidden, "forbidden")
	})

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = withPublicShareContext(r)
		isRead := r.Method == http.MethodGet || r.Method == http.MethodHead
		if isRead && r.URL.Path == channel.BoardAssetPathPrefix+"board.js" {
			c.handleBoardAsset(w, r)
			return
		}
		if strings.HasPrefix(r.URL.Path, channel.BoardAssetPathPrefix) {
			http.NotFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// extractBoardShareToken reads a guest share token in strict precedence order:
// X-Board-Share header, ?k= query parameter, then c3_board_share cookie.
// When an explicit header or query token is present, we never fall back to a
// stale cookie.
func extractBoardShareToken(r *http.Request) string {
	if header := strings.TrimSpace(r.Header.Get(boardShareHeaderName)); header != "" {
		return header
	}
	if query := strings.TrimSpace(r.URL.Query().Get("k")); query != "" {
		return query
	}
	if cookie, err := r.Cookie(boardShareCookieName); err == nil {
		return strings.TrimSpace(cookie.Value)
	}
	return ""
}

func (c *Channel) setBoardShareCookie(w http.ResponseWriter, name, token string) {
	if token == "" {
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     boardShareCookieName,
		Value:    token,
		Path:     "/board/" + name,
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   strings.HasPrefix(c.publicShareOrigin(), "https://"),
	})
}

func (c *Channel) shareBoardViewer(r *http.Request) (boardViewer, int) {
	name := r.PathValue("name")
	if !channel.IsValidBoardName(name) {
		return boardViewer{}, http.StatusNotFound
	}
	token := extractBoardShareToken(r)
	if token == "" {
		return boardViewer{}, http.StatusUnauthorized
	}
	share, ok := c.board.lookupBoardShare(name, token)
	if !ok {
		return boardViewer{}, http.StatusForbidden
	}
	username := share.Label
	if share.SenderID != "" {
		username = share.SenderID
	}
	return boardViewer{
		id:          shareViewerID(share.ID),
		sender:      c3types.Sender{UserID: 0, Username: username},
		isShare:     true,
		shareID:     share.ID,
		shareRole:   share.Role,
		shareLabel:  share.Label,
		shareSender: share.SenderID,
	}, 0
}

// CreateBoardShare mints a new public share token for board name.
func (c *Channel) CreateBoardShare(name, label, role, senderID string, ttl time.Duration) (channel.BoardShareCreated, error) {
	return c.board.CreateBoardShare(name, label, role, senderID, ttl)
}

// ListBoardShares returns safe metadata for all shares on board name.
func (c *Channel) ListBoardShares(name string) ([]channel.BoardShareSummary, error) {
	return c.board.ListBoardShares(name)
}

// RevokeBoardShare revokes shareID on board name and closes active guest SSE streams.
func (c *Channel) RevokeBoardShare(name, shareID string) error {
	return c.board.RevokeBoardShare(name, shareID)
}

var _ channel.BoardSharer = (*boardChannel)(nil)

func (b *boardChannel) CreateBoardShare(name, label, role, senderID string, ttl time.Duration) (channel.BoardShareCreated, error) {
	origin := b.web.publicShareOrigin()
	if origin == "" {
		return channel.BoardShareCreated{}, errPublicShareDisabled
	}
	if !channel.IsValidBoardName(name) {
		return channel.BoardShareCreated{}, fmt.Errorf("board: %q is not a valid board name", name)
	}
	normalizedRole, err := normalizeShareRole(role)
	if err != nil {
		return channel.BoardShareCreated{}, err
	}
	if ttl < 0 {
		return channel.BoardShareCreated{}, errors.New("board: share ttl must not be negative")
	}
	normalizedLabel := normalizeShareLabel(label)
	normalizedSender := normalizeShareSenderID(senderID)

	rawToken, err := randomID()
	if err != nil {
		return channel.BoardShareCreated{}, err
	}
	tokenHash := sha256Hex(rawToken)

	var created channel.BoardShareCreated
	err = b.withBoardNamed(name, func(board *boardState) error {
		if board.record.Closed {
			return errBoardClosed
		}
		var shareID string
		for attempts := 0; attempts < 8; attempts++ {
			candidate, idErr := randomShareID()
			if idErr != nil {
				return idErr
			}
			if _, exists := board.record.Shares[candidate]; !exists {
				shareID = candidate
				break
			}
		}
		if shareID == "" {
			return errors.New("board: failed to allocate unique share id")
		}
		now := b.web.now().UTC()
		var expiresAt *time.Time
		if ttl > 0 {
			exp := now.Add(ttl)
			expiresAt = &exp
		}
		share := &boardShare{
			ID:        shareID,
			TokenHash: tokenHash,
			Label:     normalizedLabel,
			Role:      normalizedRole,
			SenderID:  normalizedSender,
			CreatedAt: now,
			ExpiresAt: expiresAt,
		}
		nextShares := cloneBoardShares(board.record.Shares)
		nextShares[shareID] = share
		record := board.record
		record.Shares = nextShares
		if err := saveBoardRecord(filepath.Join(b.directory, board.name), record); err != nil {
			return err
		}
		board.record = record
		created = channel.BoardShareCreated{
			ShareID:   shareID,
			Token:     rawToken,
			URL:       origin + "/board/" + board.name + "?k=" + rawToken,
			Label:     normalizedLabel,
			Role:      normalizedRole,
			SenderID:  normalizedSender,
			ExpiresAt: cloneTimePtr(expiresAt),
		}
		return nil
	})
	return created, err
}

func (b *boardChannel) ListBoardShares(name string) ([]channel.BoardShareSummary, error) {
	if !channel.IsValidBoardName(name) {
		return nil, fmt.Errorf("board: %q is not a valid board name", name)
	}
	var summaries []channel.BoardShareSummary
	err := b.withBoardNamed(name, func(board *boardState) error {
		summaries = make([]channel.BoardShareSummary, 0, len(board.record.Shares))
		for _, share := range board.record.Shares {
			if share == nil {
				continue
			}
			summaries = append(summaries, channel.BoardShareSummary{
				ShareID:   share.ID,
				Label:     share.Label,
				Role:      share.Role,
				SenderID:  share.SenderID,
				CreatedAt: share.CreatedAt,
				ExpiresAt: cloneTimePtr(share.ExpiresAt),
				Revoked:   share.Revoked,
			})
		}
		sort.Slice(summaries, func(i, j int) bool {
			if summaries[i].CreatedAt.Equal(summaries[j].CreatedAt) {
				return summaries[i].ShareID < summaries[j].ShareID
			}
			return summaries[i].CreatedAt.Before(summaries[j].CreatedAt)
		})
		return nil
	})
	return summaries, err
}

func (b *boardChannel) RevokeBoardShare(name, shareID string) error {
	if !channel.IsValidBoardName(name) {
		return fmt.Errorf("board: %q is not a valid board name", name)
	}
	if strings.TrimSpace(shareID) == "" {
		return errors.New("board: share_id is required")
	}
	return b.withBoardNamed(name, func(board *boardState) error {
		existing, ok := board.record.Shares[shareID]
		if !ok || existing == nil {
			return fmt.Errorf("%w: %q on board %q", errNoBoardShare, shareID, name)
		}
		if !existing.Revoked {
			nextShares := cloneBoardShares(board.record.Shares)
			updated := *existing
			updated.Revoked = true
			nextShares[shareID] = &updated
			record := board.record
			record.Shares = nextShares
			if err := saveBoardRecord(filepath.Join(b.directory, board.name), record); err != nil {
				return err
			}
			board.record = record
		}
		viewerID := shareViewerID(shareID)
		board.closeStreams(func(stream *boardStream) bool { return stream.viewer == viewerID })
		return nil
	})
}

func (b *boardChannel) HasActiveBoardShare(number int64, shareID string) bool {
	if shareID == "" {
		return false
	}
	active := false
	_ = b.withBoard(number, func(board *boardState) error {
		if board.record.Closed {
			return nil
		}
		share := board.record.Shares[shareID]
		if share != nil && share.Role == channel.BoardShareRoleEditor && share.isActiveAt(b.web.now()) {
			active = true
		}
		return nil
	})
	return active
}

// lookupBoardShare performs a constant-time hash comparison scoped strictly to
// board name. It scans every share on that board to avoid early-exit timing leaks.
func (b *boardChannel) lookupBoardShare(name, rawToken string) (*boardShare, bool) {
	if rawToken == "" || !channel.IsValidBoardName(name) {
		return nil, false
	}
	wantHash := []byte(sha256Hex(rawToken))
	var matched *boardShare
	err := b.withBoardNamed(name, func(board *boardState) error {
		now := b.web.now()
		for _, share := range board.record.Shares {
			if share == nil {
				continue
			}
			if subtle.ConstantTimeCompare([]byte(share.TokenHash), wantHash) == 1 {
				if share.isActiveAt(now) {
					cp := *share
					cp.ExpiresAt = cloneTimePtr(share.ExpiresAt)
					matched = &cp
				}
			}
		}
		return nil
	})
	if err != nil || matched == nil {
		return nil, false
	}
	return matched, true
}

func (b *boardChannel) activeShareViewerIDs(name string) []string {
	if !channel.IsValidBoardName(name) {
		return nil
	}
	var viewers []string
	_ = b.withBoardNamed(name, func(board *boardState) error {
		now := b.web.now()
		for _, share := range board.record.Shares {
			if share.isActiveAt(now) {
				viewers = append(viewers, shareViewerID(share.ID))
			}
		}
		return nil
	})
	return viewers
}

func cloneBoardShares(in map[string]*boardShare) map[string]*boardShare {
	out := make(map[string]*boardShare, len(in)+1)
	for k, v := range in {
		if v == nil {
			continue
		}
		cp := *v
		cp.ExpiresAt = cloneTimePtr(v.ExpiresAt)
		out[k] = &cp
	}
	return out
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}
