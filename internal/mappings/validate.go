package mappings

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/Andrometiq/c3/internal/channel"
)

// Validate returns nil if the MappingsFile is internally consistent, or a
// concrete error describing the first inconsistency found.
//
// Checks:
//   - schema_version is recognized.
//   - For each channel: default_group, if set, exists in groups.
//   - For each topic: its group, if set, exists in groups.
//   - For each mapping: its channel exists.
//   - For each guest: ValidateGuest, and no Telegram account twice.
//   - For each trusted chat: an id, and only once.
//
// This does NOT validate against Telegram (e.g. that chat_ids are real groups
// the bot has access to). Network validation lives in the channel module.
func (mf *MappingsFile) Validate() error {
	if mf == nil {
		return fmt.Errorf("mappings: nil file")
	}
	if mf.SchemaVersion != 1 {
		return fmt.Errorf("mappings: unsupported schema_version %d (want 1)", mf.SchemaVersion)
	}
	for chanName, cc := range mf.Channels {
		if chanName == channel.BoardChannelName {
			return fmt.Errorf("mappings: channel %q takes no stanza: boards run on the web channel's listener and login", chanName)
		}
		if chanName == "web" {
			if err := validateWebChannelConfig(cc); err != nil {
				return err
			}
		} else if cc.Front != (WebFront{}) {
			return fmt.Errorf("mappings: channel %q does not support front", chanName)
		} else if cc.Upload != (WebUpload{}) {
			return fmt.Errorf("mappings: channel %q does not support upload", chanName)
		}
		if cc.DefaultGroup != "" {
			if _, ok := cc.Groups[cc.DefaultGroup]; !ok {
				return fmt.Errorf("mappings: channel %q default_group %q not in groups", chanName, cc.DefaultGroup)
			}
		}
		for _, tp := range cc.Topics {
			if tp.Group == "" {
				continue
			}
			if _, ok := cc.Groups[tp.Group]; !ok {
				return fmt.Errorf("mappings: channel %q topic %q references unknown group %q", chanName, tp.Name, tp.Group)
			}
		}
	}
	for cwd, m := range mf.Mappings {
		if _, ok := mf.Channels[m.Channel]; !ok {
			return fmt.Errorf("mappings: cwd %q maps to unknown channel %q", cwd, m.Channel)
		}
	}
	if err := mf.validateGuests(); err != nil {
		return err
	}
	for i, chatID := range mf.T3.TrustedChats {
		if chatID == 0 || slices.Contains(mf.T3.TrustedChats[:i], chatID) {
			return fmt.Errorf("mappings: t3.trusted_chats has %d twice, or a 0", chatID)
		}
	}
	if mf.AutoModeApproval != nil {
		if err := validateAutoModeApproval(mf.AutoModeApproval); err != nil {
			return err
		}
	}
	return nil
}

// SplitSimpleShellCommand tokenizes a single shell command without pipes,
// chaining, redirections, command/variable expansion, comments, or newlines.
// Any shell metacharacter or unclosed quote fails closed (ok=false).
func SplitSimpleShellCommand(cmd string) ([]string, bool) {
	if strings.TrimSpace(cmd) == "" {
		return nil, false
	}
	var tokens []string
	var cur strings.Builder
	inToken := false
	const (
		quoteNone   = 0
		quoteSingle = 1
		quoteDouble = 2
	)
	quote := quoteNone

	for i := 0; i < len(cmd); i++ {
		c := cmd[i]
		if c == 0 || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			return nil, false
		}
		switch quote {
		case quoteSingle:
			if c == '\'' {
				quote = quoteNone
			} else {
				cur.WriteByte(c)
			}
		case quoteDouble:
			switch c {
			case '"':
				quote = quoteNone
			case '$', '`', '\\', '!':
				return nil, false
			default:
				cur.WriteByte(c)
			}
		default:
			switch c {
			case ' ', '\t':
				if inToken {
					tokens = append(tokens, cur.String())
					cur.Reset()
					inToken = false
				}
			case '\'':
				quote = quoteSingle
				inToken = true
			case '"':
				quote = quoteDouble
				inToken = true
			case ';', '|', '&', '<', '>', '(', ')', '`', '$', '\\', '{', '}', '#', '!':
				return nil, false
			default:
				cur.WriteByte(c)
				inToken = true
			}
		}
	}
	if quote != quoteNone {
		return nil, false
	}
	if inToken {
		tokens = append(tokens, cur.String())
	}
	if len(tokens) == 0 {
		return nil, false
	}
	return tokens, true
}

func validateAutoModeApproval(cfg *AutoModeApprovalConfig) error {
	switch cfg.OnTimeout {
	case "", "deny", "ask":
	default:
		return fmt.Errorf("mappings: auto_mode_approval.on_timeout %q must be \"deny\" or \"ask\"", cfg.OnTimeout)
	}
	for i, raw := range cfg.AgyAllowCommands {
		if strings.TrimSpace(raw) == "" {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_commands[%d] must not be empty", i)
		}
		tokens, ok := SplitSimpleShellCommand(raw)
		if !ok || len(tokens) == 0 || tokens[0] == "" {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_commands[%d] %q is not a simple shell command prefix", i, raw)
		}
		if strings.ContainsRune(tokens[0], '=') {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_commands[%d] %q must not begin with an environment assignment", i, raw)
		}
	}
	for i, raw := range cfg.AgyAllowReadRoots {
		if strings.ContainsFunc(raw, unicode.IsControl) {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_read_roots[%d] must not contain control characters", i)
		}
		root := strings.TrimSpace(raw)
		if root == "" {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_read_roots[%d] must not be empty", i)
		}
		if hasDotDotPathSegment(root) {
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_read_roots[%d] %q must not contain \"..\" segments", i, raw)
		}
		switch {
		case root == "~" || strings.HasPrefix(root, "~/"):
		case filepath.IsAbs(root):
			clean := filepath.Clean(root)
			if filepath.Dir(clean) == clean {
				return fmt.Errorf("mappings: auto_mode_approval.agy_allow_read_roots[%d] %q must not be a filesystem root", i, raw)
			}
		default:
			return fmt.Errorf("mappings: auto_mode_approval.agy_allow_read_roots[%d] %q must be an absolute path or start with \"~/\"", i, raw)
		}
	}
	return nil
}

func hasDotDotPathSegment(p string) bool {
	for _, part := range strings.FieldsFunc(p, func(r rune) bool {
		return r == filepath.Separator || r == '/'
	}) {
		if part == ".." {
			return true
		}
	}
	return false
}

func validateWebChannelConfig(cc ChannelConfig) error {
	if cc.BotToken != "" {
		return fmt.Errorf("mappings: channel %q does not support bot_token", "web")
	}
	if cc.DMChatID != 0 {
		return fmt.Errorf("mappings: channel %q does not support dm_chat_id", "web")
	}
	if cc.MasterUserID != 0 {
		return fmt.Errorf("mappings: channel %q must use channels.telegram.master_user_id", "web")
	}
	if cc.DefaultGroup != "" {
		return fmt.Errorf("mappings: channel %q does not support default_group", "web")
	}
	if len(cc.Groups) != 0 {
		return fmt.Errorf("mappings: channel %q does not support groups", "web")
	}
	if len(cc.Topics) != 0 {
		return fmt.Errorf("mappings: channel %q does not support topics", "web")
	}
	if cc.DebounceMS != 0 || cc.DebounceMaxMessages != 0 || cc.FallbackCooldownS != 0 || cc.STTPrefix != "" || cc.APIBaseURL != "" || len(cc.APIBaseURLs) != 0 || cc.RichInbound != nil {
		return fmt.Errorf("mappings: channel %q permits only enabled, listen, public_url, tls, front, and upload", "web")
	}
	if err := ValidateWebFront(cc.Front); err != nil {
		return fmt.Errorf("mappings: channel %q %w", "web", err)
	}
	if err := ValidateWebUpload(cc.Upload); err != nil {
		return fmt.Errorf("mappings: channel %q %w", "web", err)
	}
	listen := cc.Listen
	if listen == "" {
		listen = "127.0.0.1:8371"
	}
	listenHost, port, err := net.SplitHostPort(listen)
	if err != nil {
		return fmt.Errorf("mappings: channel %q listen must be host:port: %w", "web", err)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("mappings: channel %q listen has invalid port %q", "web", port)
	}
	if cc.TLS && !WebTLSListenHostAllowed(listenHost) {
		return fmt.Errorf("mappings: channel %q tls listen host must be loopback, localhost, or a Tailscale address; all-interfaces binds are refused", "web")
	}
	if cc.TLS && cc.PublicURL == "" {
		return fmt.Errorf("mappings: channel %q tls requires public_url", "web")
	}
	if cc.PublicURL != "" && !IsHTTPSOrigin(cc.PublicURL) {
		return fmt.Errorf("mappings: channel %q public_url must be https://host[:port] with no path, query, fragment, userinfo, or invalid port", "web")
	}
	return nil
}

// IsHTTPSOrigin reports whether raw is exactly https://host[:port].
func IsHTTPSOrigin(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || strings.ContainsAny(raw, "?#") {
		return false
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		return err == nil && n >= 1 && n <= 65535
	}
	return true
}

var headerNameRule = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// ValidateWebFront checks channels.web.front; the zero value means no front.
func ValidateWebFront(front WebFront) error {
	if front == (WebFront{}) {
		return nil
	}
	if !IsHTTPSOrigin(front.Origin) {
		return errors.New("front.origin must be https://host[:port] with no path, query, fragment, or userinfo")
	}
	if net.ParseIP(front.From) == nil {
		return errors.New("front.from must be the front's IP address")
	}
	if !headerNameRule.MatchString(front.IdentityHeader) {
		return errors.New("front.identity_header must be an HTTP header name")
	}
	if strings.TrimSpace(front.Operator) == "" || strings.ContainsFunc(front.Operator, unicode.IsControl) {
		return errors.New("front.operator must be the owner's identity as the front names it")
	}
	return nil
}

// ValidateWebUpload checks channels.web.upload.
func ValidateWebUpload(upload WebUpload) error {
	const mostMB = 1 << 20 // 1 TiB, far from overflowing a byte count
	maxFile, maxTotal := upload.LimitsMB()
	if maxFile < 1 || maxTotal > mostMB || maxFile > maxTotal {
		return errors.New("upload needs 1 <= max_file_mb <= max_total_mb <= 1048576 (defaults 1024 and 5120)")
	}
	return nil
}

// WebTLSListenHostAllowed reports whether host is safe for the private-CA web listener.
func WebTLSListenHostAllowed(host string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || tailscaleIP(ip))
}

func tailscaleIP(ip net.IP) bool {
	tailscaleIPv4 := &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}
	tailscaleIPv6 := &net.IPNet{IP: net.ParseIP("fd7a:115c:a1e0::"), Mask: net.CIDRMask(48, 128)}
	return tailscaleIPv4.Contains(ip) || tailscaleIPv6.Contains(ip)
}

// WebPublicURLIsPrivate reports whether a validated web public URL names a
// loopback host, Tailscale IP address, or Tailscale HTTPS name. Empty means no
// public URL.
func WebPublicURLIsPrivate(raw string) bool {
	if raw == "" {
		return true
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := strings.ToLower(strings.TrimSuffix(u.Hostname(), "."))
	if host == "localhost" || strings.HasSuffix(host, ".ts.net") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || tailscaleIP(ip))
}
