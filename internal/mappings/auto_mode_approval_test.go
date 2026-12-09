package mappings

import (
	"encoding/json"
	"testing"
)

func TestAutoModeApprovalSettings(t *testing.T) {
	defaults := AutoModeApprovalConfig{WaitSeconds: 300, GrantTTLSeconds: 120, MaxPending: 5}
	var nilFile *MappingsFile
	cases := []struct {
		name string
		file *MappingsFile
		want AutoModeApprovalConfig
	}{
		{"nil file is off", nilFile, defaults},
		{"absent block is off", &MappingsFile{}, defaults},
		{"zeros mean defaults", &MappingsFile{AutoModeApproval: &AutoModeApprovalConfig{Enabled: true}},
			AutoModeApprovalConfig{Enabled: true, WaitSeconds: 300, GrantTTLSeconds: 120, MaxPending: 5}},
		{"upper clamps", &MappingsFile{AutoModeApproval: &AutoModeApprovalConfig{WaitSeconds: 900, GrantTTLSeconds: 900, MaxPending: 50}},
			AutoModeApprovalConfig{WaitSeconds: 300, GrantTTLSeconds: 120, MaxPending: 50}},
		{"lower clamps", &MappingsFile{AutoModeApproval: &AutoModeApprovalConfig{WaitSeconds: 1, GrantTTLSeconds: -5, MaxPending: -1}},
			AutoModeApprovalConfig{WaitSeconds: 30, GrantTTLSeconds: 30, MaxPending: 1}},
	}
	for _, test := range cases {
		if got := test.file.AutoModeApprovalSettings(); got != test.want {
			t.Errorf("%s: got %+v, want %+v", test.name, got, test.want)
		}
	}
}

func TestAutoModeApprovalJSONAndClone(t *testing.T) {
	var mf MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"auto_mode_approval":{"enabled":true,"wait_seconds":60}}`), &mf); err != nil {
		t.Fatal(err)
	}
	if got := mf.AutoModeApprovalSettings(); !got.Enabled || got.WaitSeconds != 60 || got.GrantTTLSeconds != 120 {
		t.Fatalf("parsed settings %+v", got)
	}
	cloned := mf.Clone()
	cloned.AutoModeApproval.Enabled = false
	if !mf.AutoModeApproval.Enabled {
		t.Fatal("Clone aliases the auto_mode_approval block")
	}
}

func TestAutoModeApprovalOnTimeout(t *testing.T) {
	if !(AutoModeApprovalConfig{}).DenyOnTimeout() {
		t.Fatal("empty on_timeout should default to deny")
	}
	if !(AutoModeApprovalConfig{OnTimeout: "deny"}).DenyOnTimeout() {
		t.Fatal(`on_timeout="deny" should deny`)
	}
	if (AutoModeApprovalConfig{OnTimeout: "ask"}).DenyOnTimeout() {
		t.Fatal(`on_timeout="ask" should not deny`)
	}
	mf := &MappingsFile{AutoModeApproval: &AutoModeApprovalConfig{Enabled: true, OnTimeout: "ask"}}
	if got := mf.AutoModeApprovalSettings(); got.OnTimeout != "ask" || got.DenyOnTimeout() {
		t.Fatalf("expected ask setting preserved, got %+v", got)
	}
	mfBogus := &MappingsFile{AutoModeApproval: &AutoModeApprovalConfig{Enabled: true, OnTimeout: "bogus"}}
	if got := mfBogus.AutoModeApprovalSettings(); got.OnTimeout != "" || !got.DenyOnTimeout() {
		t.Fatalf("expected unknown on_timeout ignored to default deny, got %+v", got)
	}
}

func TestAutoModeApprovalAgyRelay(t *testing.T) {
	var mf MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"auto_mode_approval":{"enabled":true}}`), &mf); err != nil {
		t.Fatal(err)
	}
	got := mf.AutoModeApprovalSettings()
	if got.AgyRelay {
		t.Fatal("agy_relay should default to false")
	}
	if !got.EnabledForCLI("claude") {
		t.Fatal("claude should remain enabled when enabled=true and agy_relay=false")
	}
	if got.EnabledForCLI("agy") {
		t.Fatal("agy should stay disabled when agy_relay=false")
	}

	var mfAgy MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"auto_mode_approval":{"enabled":true,"agy_relay":true}}`), &mfAgy); err != nil {
		t.Fatal(err)
	}
	gotAgy := mfAgy.AutoModeApprovalSettings()
	if !gotAgy.AgyRelay || !gotAgy.EnabledForCLI("agy") || !gotAgy.EnabledForCLI("claude") {
		t.Fatalf("expected agy_relay=true enabled for both claude and agy, got %+v", gotAgy)
	}
	if (AutoModeApprovalConfig{Enabled: false, AgyRelay: true}).EnabledForCLI("agy") {
		t.Fatal("agy_relay=true must not activate when enabled=false")
	}
	cloned := mfAgy.Clone()
	cloned.AutoModeApproval.AgyRelay = false
	if !mfAgy.AutoModeApproval.AgyRelay {
		t.Fatal("Clone aliases AgyRelay")
	}
}
