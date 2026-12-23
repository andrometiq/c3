package mappings

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGuestsRoundTripAndLookUp(t *testing.T) {
	var mf MappingsFile
	raw := `{"schema_version":1,"channels":{},"mappings":{},"guests":{"asha":{"name":"Asha","telegram_user_id":123}}}`
	if err := json.Unmarshal([]byte(raw), &mf); err != nil {
		t.Fatal(err)
	}
	if err := mf.Validate(); err != nil {
		t.Fatal(err)
	}
	if key, guest, ok := mf.GuestByTelegramID(123); !ok || key != "asha" || guest.Name != "Asha" {
		t.Fatalf("lookup = %q %+v %v", key, guest, ok)
	}
	if mf.IsUserAllowed(123) {
		t.Fatal("a guest passed as an operator")
	}
	clone := mf.Clone()
	delete(clone.Guests, "asha")
	if len(mf.Guests) != 1 {
		t.Fatal("Clone shares the guests map")
	}
	if out, err := json.Marshal(clone); err != nil || strings.Contains(string(out), "guests") {
		t.Fatalf("no guests must leave the file as it was: %s %v", out, err)
	}
}

func TestGuestWithoutTelegramMatchesNobody(t *testing.T) {
	mf := MappingsFile{Guests: map[string]Guest{"asha": {Name: "Asha"}}}
	if key, _, ok := mf.GuestByTelegramID(0); ok {
		t.Fatalf("an unknown sender matched guest %q", key)
	}
}

func TestValidateRefusesGuestsThatCouldForgeAMark(t *testing.T) {
	for name, guests := range map[string]map[string]Guest{
		"colon in the key":  {"member:5": {Name: "Asha"}},
		"empty key":         {"": {Name: "Asha"}},
		"two-word key":      {"asha rao": {Name: "Asha"}},
		"no name":           {"asha": {Name: " "}},
		"line in the name":  {"asha": {Name: "Asha\nowner"}},
		"bracket in name":   {"asha": {Name: "Asha]"}},
		"hidden rune":       {"asha": {Name: "Asha\u200b"}},
		"long name":         {"asha": {Name: strings.Repeat("a", 41)}},
		"one account twice": {"asha": {Name: "Asha", TelegramUserID: 5}, "ben": {Name: "Ben", TelegramUserID: 5}},
	} {
		mf := MappingsFile{SchemaVersion: 1, Guests: guests}
		if err := mf.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	two := MappingsFile{SchemaVersion: 1, Guests: map[string]Guest{"asha": {Name: "Asha"}, "ben": {Name: "Ben"}}}
	if err := two.Validate(); err != nil {
		t.Errorf("two guests without Telegram: %v", err)
	}
}
