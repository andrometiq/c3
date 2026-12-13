package mappings

import (
	"encoding/json"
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

func TestWebPublicShareValidation(t *testing.T) {
	valid := []*WebPublicShareConfig{
		nil,
		{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test"},
		{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test:8443"},
		{Listen: "[::1]:18805", PublicURL: "http://127.0.0.1:18805"},
	}
	for _, ps := range valid {
		mf := newTestFile()
		mf.SchemaVersion = 1
		mf.Channels["web"] = ChannelConfig{Listen: "127.0.0.1:8371", PublicShare: ps}
		if err := mf.Validate(); err != nil {
			t.Fatalf("valid public_share %+v refused: %v", ps, err)
		}
	}

	invalid := []struct {
		name      string
		webListen string
		ps        *WebPublicShareConfig
	}{
		{"empty listen", "127.0.0.1:8371", &WebPublicShareConfig{PublicURL: "https://share.example.test"}},
		{"empty public_url", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805"}},
		{"listen missing port", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1", PublicURL: "https://share.example.test"}},
		{"listen port zero", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:0", PublicURL: "https://share.example.test"}},
		{"listen port too high", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:70000", PublicURL: "https://share.example.test"}},
		{"public_url ftp", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "ftp://share.example.test"}},
		{"public_url path", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test/board"}},
		{"public_url slash", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test/"}},
		{"public_url query", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test?a=1"}},
		{"public_url fragment", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test#x"}},
		{"public_url userinfo", "127.0.0.1:8371", &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://u:p@share.example.test"}},
		{"collides with explicit web listen", "127.0.0.1:9000", &WebPublicShareConfig{Listen: "127.0.0.1:9000", PublicURL: "https://share.example.test"}},
		{"collides with default web listen", "", &WebPublicShareConfig{Listen: "127.0.0.1:8371", PublicURL: "https://share.example.test"}},
		{"collides canonical ipv6", "[::1]:8371", &WebPublicShareConfig{Listen: "[0:0:0:0:0:0:0:1]:8371", PublicURL: "https://share.example.test"}},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			mf := newTestFile()
			mf.SchemaVersion = 1
			mf.Channels["web"] = ChannelConfig{Listen: tc.webListen, PublicShare: tc.ps}
			if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "public_share.") {
				t.Fatalf("invalid public_share %+v: err=%v, want public_share error", tc.ps, err)
			}
		})
	}

	mf := newTestFile()
	mf.SchemaVersion = 1
	tg := mf.Channels["telegram"]
	tg.PublicShare = &WebPublicShareConfig{Listen: "127.0.0.1:18805", PublicURL: "https://share.example.test"}
	mf.Channels["telegram"] = tg
	if err := mf.Validate(); err == nil || !strings.Contains(err.Error(), "does not support public_share") {
		t.Fatalf("public_share on telegram: %v", err)
	}
}
