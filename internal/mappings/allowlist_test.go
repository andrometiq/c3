package mappings

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestAllowlist_MigrationFromMappingsWithoutAllowlistKey(t *testing.T) {
	// Old-shape mappings.json from a pre-allowlist broker has no
	// "allowlist" key at all. Read must succeed, and IsUserAllowed /
	// IsGroupAllowed must report false without panicking on the nil
	// Allowlist pointer.
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	contents := `{
		"schema_version": 1,
		"channels": {"telegram": {"bot_token": "x"}},
		"mappings": {}
	}`
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	mf, err := Read(path)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if mf.Allowlist != nil {
		t.Errorf("expected nil Allowlist on pre-migration file, got %+v", mf.Allowlist)
	}
	if mf.IsUserAllowed(123) {
		t.Errorf("IsUserAllowed on empty allowlist should be false")
	}
	if mf.IsGroupAllowed(-100) {
		t.Errorf("IsGroupAllowed on empty allowlist should be false")
	}
	al := mf.AllowlistOrEmpty()
	if len(al.Users) != 0 || len(al.Groups) != 0 {
		t.Errorf("AllowlistOrEmpty should return zero-value Allowlist; got %+v", al)
	}
}

func TestAllowlist_AddUserIdempotent(t *testing.T) {
	mf := &MappingsFile{}
	mf.AddAllowedUser(42)
	mf.AddAllowedUser(42) // duplicate
	mf.AddAllowedUser(99)
	if !mf.IsUserAllowed(42) {
		t.Errorf("expected 42 in allowlist")
	}
	if !mf.IsUserAllowed(99) {
		t.Errorf("expected 99 in allowlist")
	}
	if mf.IsUserAllowed(1) {
		t.Errorf("did not expect 1 in allowlist")
	}
	if got := len(mf.Allowlist.Users); got != 2 {
		t.Errorf("dedup failed: got %d users, want 2", got)
	}
}

func TestAllowlist_AddGroupIdempotent(t *testing.T) {
	mf := &MappingsFile{}
	mf.AddAllowedGroup(-100)
	mf.AddAllowedGroup(-100) // duplicate
	mf.AddAllowedGroup(-200)
	if !mf.IsGroupAllowed(-100) {
		t.Errorf("expected -100 in allowlist")
	}
	if !mf.IsGroupAllowed(-200) {
		t.Errorf("expected -200 in allowlist")
	}
	if mf.IsGroupAllowed(-300) {
		t.Errorf("did not expect -300 in allowlist")
	}
	if got := len(mf.Allowlist.Groups); got != 2 {
		t.Errorf("dedup failed: got %d groups, want 2", got)
	}
}

func TestAllowlist_PersistAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "mappings.json")
	mf := &MappingsFile{
		SchemaVersion: 1,
		Channels:      map[string]ChannelConfig{"telegram": {BotToken: "tok"}},
		Mappings:      map[string]Mapping{},
	}
	mf.AddAllowedUser(42857190)
	mf.AddAllowedGroup(-1009123456789)
	if err := Write(path, mf); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	got, err := Read(path)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if !got.IsUserAllowed(42857190) {
		t.Errorf("user not preserved after round-trip")
	}
	if !got.IsGroupAllowed(-1009123456789) {
		t.Errorf("group not preserved after round-trip")
	}
}

func TestAllowlist_EmptyOmittedFromJSON(t *testing.T) {
	// A mappings file with no allowlist key should round-trip to JSON
	// WITHOUT introducing an empty "allowlist" key — keeps the
	// disk-side schema clean for users who haven't paired yet.
	mf := &MappingsFile{
		SchemaVersion: 1,
		Channels:      map[string]ChannelConfig{"telegram": {BotToken: "x"}},
		Mappings:      map[string]Mapping{},
	}
	data, err := json.Marshal(mf)
	if err != nil {
		t.Fatal(err)
	}
	if contains(string(data), `"allowlist"`) {
		t.Errorf("allowlist key should be omitted when nil; got: %s", data)
	}
}

func TestAllowlist_CloneDeepCopies(t *testing.T) {
	mf := &MappingsFile{SchemaVersion: 1}
	mf.AddAllowedUser(1)
	mf.AddAllowedGroup(-2)

	clone := mf.Clone()
	// Mutate original; clone must not change.
	mf.AddAllowedUser(99)
	mf.AddAllowedGroup(-99)
	if clone.IsUserAllowed(99) {
		t.Errorf("clone shares Users slice with original (saw 99 propagate)")
	}
	if clone.IsGroupAllowed(-99) {
		t.Errorf("clone shares Groups slice with original (saw -99 propagate)")
	}
	if !clone.IsUserAllowed(1) {
		t.Errorf("clone lost original user 1")
	}
	if !clone.IsGroupAllowed(-2) {
		t.Errorf("clone lost original group -2")
	}
}

// A C3 from before guests knows allowlist.groups only, lets in who is on it, and drops the rest as it saves.
func TestAnOlderC3DoesNotLetAGuestGroupIn(t *testing.T) {
	mf := &MappingsFile{}
	mf.AddAllowedGroup(-1)
	mf.AddAllowedGroup(-2)
	mf.AddGuestGroup(-2) // was an ordinary one
	mf.AddGuestGroup(-3)
	if list := mf.Allowlist; !slices.Equal(list.Groups, []int64{-1}) || !mf.IsGroupAllowed(-3) || !mf.IsGuestGroup(-2) {
		t.Errorf("%+v", list)
	}
	if mf.AddAllowedGroup(-3); slices.Contains(mf.Allowlist.Groups, -3) {
		t.Error("pairing a guest group the ordinary way made it an ordinary one")
	}
	if !mf.RemoveAllowedGroup(-3) || mf.IsGroupAllowed(-3) || mf.RemoveAllowedGroup(-3) {
		t.Errorf("removed: %+v", mf.Allowlist)
	}
	if clone := mf.Clone(); !clone.IsGuestGroup(-3) || clone.IsGroupAllowed(-3) {
		t.Errorf("a copy: %+v", clone.Allowlist)
	}
	if mf.AddAllowedGroup(-3); !mf.IsGuestGroup(-3) || !mf.IsGroupAllowed(-3) || len(mf.Allowlist.RemovedGuestGroups) != 0 {
		t.Errorf("paired anew: %+v", mf.Allowlist)
	}
}

func TestTrustedChats(t *testing.T) {
	mf := &MappingsFile{SchemaVersion: 1}
	if !mf.TrustChat(-1, true) || mf.TrustChat(-1, true) || mf.TrustChat(-2, false) || mf.TrustChat(0, true) {
		t.Errorf("the list is %v", mf.T3.TrustedChats)
	}
	clone := mf.Clone()
	clone.T3.TrustedChats[0] = -9
	clone.TrustChat(-2, true)
	if !slices.Equal(mf.T3.TrustedChats, []int64{-1}) {
		t.Errorf("changing a copy changed the original: %v", mf.T3.TrustedChats)
	}
	if mf.AddGuestGroup(-1); mf.IsTrustedChat(-1) {
		t.Error("a guest group is on the list")
	}
	mf.AddAllowedGroup(-5)
	mf.TrustChat(-5, true)
	if mf.RemoveAllowedGroup(-5); mf.IsTrustedChat(-5) {
		t.Error("a removed group is still on the list")
	}
	mf.TrustChat(-6, true) // as a file has it from which somebody took the group, or the operator, by hand
	mf.TrustChat(6, true)
	mf.AddAllowedGroup(-6)
	if mf.AddAllowedUser(6); mf.IsTrustedChat(-6) || mf.IsTrustedChat(6) {
		t.Error("who is let in anew has the old trust")
	}
	mf.TrustChat(-6, true)
	mf.TrustChat(6, true)
	mf.AddAllowedGroup(-6)
	if mf.AddAllowedUser(6); !mf.IsTrustedChat(-6) || !mf.IsTrustedChat(6) {
		t.Error("pairing what is in already took the trust away")
	}
	for _, bad := range [][]int64{{0}, {-1, -2, -1}} {
		mf.T3.TrustedChats = bad
		if mf.Validate() == nil {
			t.Errorf("%v is valid", bad)
		}
	}
	if mf.T3.TrustedChats = []int64{-1, 7}; mf.Validate() != nil {
		t.Error(mf.Validate())
	}
}
