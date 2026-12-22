package mappings

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Andrometiq/c3/internal/channel"
)

func TestValidate_Ok(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 1
	if err := mf.Validate(); err != nil {
		t.Errorf("Validate failed on valid file: %v", err)
	}
}

func TestValidate_BadSchemaVersion(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 99
	err := mf.Validate()
	if err == nil || !strings.Contains(err.Error(), "schema_version") {
		t.Errorf("expected schema_version error, got %v", err)
	}
}

func TestValidate_DefaultGroupNotInGroups(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 1
	cc := mf.Channels["telegram"]
	cc.DefaultGroup = "ghost"
	mf.Channels["telegram"] = cc

	err := mf.Validate()
	if err == nil || !strings.Contains(err.Error(), "default_group") {
		t.Errorf("expected default_group error, got %v", err)
	}
}

func TestValidate_TopicGroupNotInGroups(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 1
	cc := mf.Channels["telegram"]
	cc.Topics = append(cc.Topics, Topic{ChatID: -300, TopicID: 5, Name: "x", Group: "phantom"})
	mf.Channels["telegram"] = cc

	err := mf.Validate()
	if err == nil || !strings.Contains(err.Error(), "phantom") {
		t.Errorf("expected phantom-group error, got %v", err)
	}
}

func TestValidate_MappingChannelMissing(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 1
	mf.Mappings["/home/u/orphan"] = Mapping{
		Channel: "ghost-channel", ChatID: -100, TopicID: 1,
	}
	err := mf.Validate()
	if err == nil || !strings.Contains(err.Error(), "ghost-channel") {
		t.Errorf("expected unknown-channel error, got %v", err)
	}
}

func TestValidate_WebConfig(t *testing.T) {
	valid := []ChannelConfig{
		{},
		{Listen: "127.0.0.1:8371"},
		{Listen: "[::1]:8371", PublicURL: "https://device.example"},
		{PublicURL: "https://device.example:8443"},
		{Listen: "100.100.10.20:8371", PublicURL: "https://100.100.10.20:8371", TLS: true},
		{Listen: "[fd7a:115c:a1e0::20]:8371", PublicURL: "https://[fd7a:115c:a1e0::20]:8371", TLS: true},
	}
	for _, config := range valid {
		mf := newTestFile()
		mf.SchemaVersion = 1
		mf.Channels["web"] = config
		if err := mf.Validate(); err != nil {
			t.Errorf("valid web config %+v: %v", config, err)
		}
	}

	invalid := []struct {
		name   string
		config ChannelConfig
	}{
		{"listen missing port", ChannelConfig{Listen: "127.0.0.1"}},
		{"listen bad port", ChannelConfig{Listen: "127.0.0.1:70000"}},
		{"public http", ChannelConfig{PublicURL: "http://device.example"}},
		{"public path", ChannelConfig{PublicURL: "https://device.example/auth"}},
		{"public slash path", ChannelConfig{PublicURL: "https://device.example/"}},
		{"public query", ChannelConfig{PublicURL: "https://device.example?q=1"}},
		{"public empty query", ChannelConfig{PublicURL: "https://device.example?"}},
		{"public fragment", ChannelConfig{PublicURL: "https://device.example#x"}},
		{"public empty fragment", ChannelConfig{PublicURL: "https://device.example#"}},
		{"public bad port", ChannelConfig{PublicURL: "https://device.example:70000"}},
		{"web master id", ChannelConfig{MasterUserID: 42}},
		{"web bot token", ChannelConfig{BotToken: "secret"}},
		{"web dm chat", ChannelConfig{DMChatID: 42}},
		{"web default group", ChannelConfig{DefaultGroup: "main"}},
		{"web groups", ChannelConfig{Groups: map[string]GroupConfig{"main": {ChatID: -1}}}},
		{"web topics", ChannelConfig{Topics: []Topic{{ChatID: -1, TopicID: 2, Name: "x"}}}},
		{"tls without public url", ChannelConfig{Listen: "127.0.0.1:8371", TLS: true}},
		{"tls all ipv4 interfaces", ChannelConfig{Listen: "0.0.0.0:8371", PublicURL: "https://100.100.10.20:8371", TLS: true}},
		{"tls all ipv6 interfaces", ChannelConfig{Listen: "[::]:8371", PublicURL: "https://[fd7a:115c:a1e0::20]:8371", TLS: true}},
		{"tls empty listen host", ChannelConfig{Listen: ":8371", PublicURL: "https://100.100.10.20:8371", TLS: true}},
		{"tls ordinary lan", ChannelConfig{Listen: "192.168.1.20:8371", PublicURL: "https://192.168.1.20:8371", TLS: true}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			mf := newTestFile()
			mf.SchemaVersion = 1
			mf.Channels["web"] = tc.config
			if err := mf.Validate(); err == nil {
				t.Fatalf("invalid web config accepted: %+v", tc.config)
			}
		})
	}
}

func TestWebPublicURLIsPrivate(t *testing.T) {
	for _, raw := range []string{
		"",
		"https://127.0.0.1",
		"https://[::1]:8443",
		"https://device.ts.net",
		"https://100.64.0.1:8371",
		"https://100.127.255.254:8371",
		"https://[fd7a:115c:a1e0::20]:8371",
	} {
		if !WebPublicURLIsPrivate(raw) {
			t.Errorf("WebPublicURLIsPrivate(%q)=false, want true", raw)
		}
	}
	for _, raw := range []string{
		"https://chat.example.com",
		"https://100.63.255.255:8371",
		"https://100.128.0.1:8371",
		"https://[fd7a:115c:a1df:ffff::1]:8371",
	} {
		if WebPublicURLIsPrivate(raw) {
			t.Errorf("WebPublicURLIsPrivate(%q)=true, want false", raw)
		}
	}
}

func TestWebTLSListenHostAllowed(t *testing.T) {
	for _, host := range []string{"localhost", "LOCALHOST.", "127.0.0.1", "::1", "100.64.0.1", "100.127.255.254", "fd7a:115c:a1e0::20"} {
		if !WebTLSListenHostAllowed(host) {
			t.Errorf("WebTLSListenHostAllowed(%q)=false, want true", host)
		}
	}
	for _, host := range []string{"", "0.0.0.0", "::", "device.example", "192.168.1.20", "100.63.255.255", "100.128.0.1", "fd7a:115c:a1df:ffff::1"} {
		if WebTLSListenHostAllowed(host) {
			t.Errorf("WebTLSListenHostAllowed(%q)=true, want false", host)
		}
	}
}

func TestBoardChannelTakesNoStanza(t *testing.T) {
	mf := newTestFile()
	mf.SchemaVersion = 1
	if err := mf.Validate(); err != nil {
		t.Fatalf("file without a board stanza refused: %v", err)
	}
	for _, stanza := range []ChannelConfig{{}, {DMChatID: 1}} {
		mf.Channels[channel.BoardChannelName] = stanza
		if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "takes no stanza") {
			t.Fatalf("channels.board %+v: %v, want it refused", stanza, err)
		}
	}
}

func TestWebFrontNeedsAllFourKeysAndOnlyOnWeb(t *testing.T) {
	front := WebFront{Origin: "https://boards.example.test", From: "192.0.2.10", IdentityHeader: "X-Front-Identity", Operator: "owner@example.test"}
	mf := newTestFile()
	mf.SchemaVersion = 1
	mf.Channels["web"] = ChannelConfig{Front: front}
	if err := mf.Validate(); err != nil {
		t.Fatalf("valid front refused: %v", err)
	}
	for name, broken := range map[string]func(*WebFront){
		"origin path":         func(f *WebFront) { f.Origin += "/board" },
		"origin http":         func(f *WebFront) { f.Origin = "http://boards.example.test" },
		"from a name":         func(f *WebFront) { f.From = "front.example.test" },
		"from with port":      func(f *WebFront) { f.From = "192.0.2.10:443" },
		"header with a colon": func(f *WebFront) { f.IdentityHeader = "X-Front: identity" },
		"no header":           func(f *WebFront) { f.IdentityHeader = "" },
		"blank operator":      func(f *WebFront) { f.Operator = " " },
		"operator newline":    func(f *WebFront) { f.Operator = "owner\n@example.test" },
	} {
		t.Run(name, func(t *testing.T) {
			config := front
			broken(&config)
			mf.Channels["web"] = ChannelConfig{Front: config}
			if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "front.") {
				t.Fatalf("broken front %+v: %v", config, err)
			}
		})
	}
	mf.Channels["web"] = ChannelConfig{}
	telegram := mf.Channels["telegram"]
	telegram.Front = front
	mf.Channels["telegram"] = telegram
	if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "does not support front") {
		t.Fatalf("front on telegram: %v", err)
	}
	if data, err := json.Marshal(ChannelConfig{}); err != nil || string(data) != "{}" {
		t.Fatalf("a stanza without a front marshals as %s/%v, want {}", data, err)
	}
}

func TestWebUploadLimits(t *testing.T) {
	for _, test := range []struct {
		upload WebUpload
		isOK   bool
	}{
		{WebUpload{}, true}, {WebUpload{MaxFileMB: 5120}, true}, {WebUpload{MaxFileMB: 10, MaxTotalMB: 10}, true},
		{WebUpload{MaxFileMB: 5121}, false}, {WebUpload{MaxTotalMB: 1000}, false}, {WebUpload{MaxFileMB: -1}, false},
		{WebUpload{MaxTotalMB: 1<<20 + 1}, false},
	} {
		mf := newTestFile()
		mf.SchemaVersion = 1
		mf.Channels["web"] = ChannelConfig{Upload: test.upload}
		if err := mf.Validate(); (err == nil) != test.isOK {
			t.Errorf("%+v: %v", test.upload, err)
		}
	}
	mf := newTestFile()
	mf.SchemaVersion = 1
	telegram := mf.Channels["telegram"]
	telegram.Upload = WebUpload{MaxFileMB: 1}
	mf.Channels["telegram"] = telegram
	if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "does not support upload") {
		t.Fatalf("upload on telegram: %v", err)
	}
	// What SaveMappings writes, and what the web channel is handed.
	data, err := json.Marshal(ChannelConfig{Upload: WebUpload{MaxFileMB: 2048}})
	if err != nil || string(data) != `{"upload":{"max_file_mb":2048}}` {
		t.Fatalf("marshals as %s/%v", data, err)
	}
}

func TestValidate_AutoModeApproval(t *testing.T) {
	nonexistentAbs := filepath.Join(t.TempDir(), "does-not-exist", "allowed")
	validConfigs := []struct {
		name string
		cfg  AutoModeApprovalConfig
	}{
		{name: "empty defaults", cfg: AutoModeApprovalConfig{}},
		{name: "deny with allowlists", cfg: AutoModeApprovalConfig{
			Enabled:           true,
			AgyRelay:          true,
			OnTimeout:         "deny",
			AgyAllowCommands:  []string{"c3-broker", "git status", `echo "hello world"`, `grep 'literal $VAR'`},
			AgyAllowReadRoots: []string{"~", "~/projects", "~/docs/", nonexistentAbs},
		}},
		{name: "ask on timeout", cfg: AutoModeApprovalConfig{
			Enabled:   true,
			OnTimeout: "ask",
		}},
		{name: "out-of-range numeric fields still allowed for settings clamping", cfg: AutoModeApprovalConfig{
			Enabled:         true,
			WaitSeconds:     999,
			GrantTTLSeconds: 5,
			MaxPending:      -1,
		}},
	}
	for _, tc := range validConfigs {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			mf := newTestFile()
			mf.SchemaVersion = 1
			cfg := tc.cfg
			mf.AutoModeApproval = &cfg
			if err := mf.Validate(); err != nil {
				t.Fatalf("valid auto_mode_approval rejected: %v", err)
			}
		})
	}

	invalidConfigs := []struct {
		name    string
		cfg     AutoModeApprovalConfig
		wantSub string
	}{
		{"bad on_timeout", AutoModeApprovalConfig{OnTimeout: "allow"}, "on_timeout"},
		{"uppercase on_timeout", AutoModeApprovalConfig{OnTimeout: "DENY"}, "on_timeout"},
		{"empty command", AutoModeApprovalConfig{AgyAllowCommands: []string{""}}, "agy_allow_commands[0]"},
		{"whitespace command", AutoModeApprovalConfig{AgyAllowCommands: []string{"   "}}, "agy_allow_commands[0]"},
		{"quoted empty command", AutoModeApprovalConfig{AgyAllowCommands: []string{`""`}}, "agy_allow_commands[0]"},
		{"chained command", AutoModeApprovalConfig{AgyAllowCommands: []string{"git status && id"}}, "agy_allow_commands[0]"},
		{"piped command", AutoModeApprovalConfig{AgyAllowCommands: []string{"c3-broker | cat"}}, "agy_allow_commands[0]"},
		{"unclosed quote", AutoModeApprovalConfig{AgyAllowCommands: []string{`git "status`}}, "agy_allow_commands[0]"},
		{"command substitution", AutoModeApprovalConfig{AgyAllowCommands: []string{"echo $(id)"}}, "agy_allow_commands[0]"},
		{"newline in command", AutoModeApprovalConfig{AgyAllowCommands: []string{"git status\nid"}}, "agy_allow_commands[0]"},
		{"env assignment prefix", AutoModeApprovalConfig{AgyAllowCommands: []string{"PATH=/tmp c3-broker"}}, "agy_allow_commands[0]"},
		{"bare env assignment", AutoModeApprovalConfig{AgyAllowCommands: []string{"FOO=bar"}}, "agy_allow_commands[0]"},
		{"empty read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{""}}, "agy_allow_read_roots[0]"},
		{"whitespace read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"   "}}, "agy_allow_read_roots[0]"},
		{"relative read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"relative/dir"}}, "agy_allow_read_roots[0]"},
		{"dot relative read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"./dir"}}, "agy_allow_read_roots[0]"},
		{"tilde other user", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"~other/dir"}}, "agy_allow_read_roots[0]"},
		{"dotdot in abs root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/tmp/foo/../bar"}}, "agy_allow_read_roots[0]"},
		{"dotdot in tilde root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"~/../etc"}}, "agy_allow_read_roots[0]"},
		{"nul byte in read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/tmp/a\x00b"}}, "agy_allow_read_roots[0]"},
		{"newline in read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/tmp/a\nb"}}, "agy_allow_read_roots[0]"},
		{"tab in read root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/tmp/a\tb"}}, "agy_allow_read_roots[0]"},
		{"slash filesystem root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/"}}, "agy_allow_read_roots[0]"},
		{"multi-slash filesystem root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"///"}}, "agy_allow_read_roots[0]"},
		{"slash-dot filesystem root", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"/."}}, "agy_allow_read_roots[0]"},
		{"second entry invalid", AutoModeApprovalConfig{AgyAllowReadRoots: []string{"~/ok", "/"}}, "agy_allow_read_roots[1]"},
	}
	for _, tc := range invalidConfigs {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			mf := newTestFile()
			mf.SchemaVersion = 1
			cfg := tc.cfg
			mf.AutoModeApproval = &cfg
			err := mf.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("expected error containing %q, got %v", tc.wantSub, err)
			}
		})
	}
}
