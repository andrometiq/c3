package mappings

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBoardTelegramMirrorEnabled_DefaultAndValues(t *testing.T) {
	if got := (&MappingsFile{SchemaVersion: 1}).BoardTelegramMirrorEnabled(); got {
		t.Errorf("absent board block: got %v, want false", got)
	}
	if got := (&MappingsFile{SchemaVersion: 1, Board: &BoardConfig{}}).BoardTelegramMirrorEnabled(); got {
		t.Errorf("empty board block: got %v, want false", got)
	}
	if got := (&MappingsFile{SchemaVersion: 1, Board: &BoardConfig{TelegramMirror: false}}).BoardTelegramMirrorEnabled(); got {
		t.Errorf("explicit false: got %v, want false", got)
	}
	if got := (&MappingsFile{SchemaVersion: 1, Board: &BoardConfig{TelegramMirror: true}}).BoardTelegramMirrorEnabled(); !got {
		t.Errorf("explicit true: got %v, want true", got)
	}
	var nilmf *MappingsFile
	if got := nilmf.BoardTelegramMirrorEnabled(); got {
		t.Errorf("nil receiver: got %v, want false", got)
	}
}

func TestBoardTelegramMirror_JSONParseAndOmitempty(t *testing.T) {
	var absent MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"channels":{},"mappings":{}}`), &absent); err != nil {
		t.Fatal(err)
	}
	if absent.BoardTelegramMirrorEnabled() {
		t.Error("absent board field parsed: want mirror disabled")
	}

	var off MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"board":{"telegram_mirror":false}}`), &off); err != nil {
		t.Fatal(err)
	}
	if off.BoardTelegramMirrorEnabled() {
		t.Error("board.telegram_mirror=false parsed: want disabled")
	}

	var on MappingsFile
	if err := json.Unmarshal([]byte(`{"schema_version":1,"board":{"telegram_mirror":true}}`), &on); err != nil {
		t.Fatal(err)
	}
	if !on.BoardTelegramMirrorEnabled() {
		t.Error("board.telegram_mirror=true parsed: want enabled")
	}
	if err := on.Validate(); err != nil {
		t.Fatalf("Validate with board.telegram_mirror=true failed: %v", err)
	}

	rawOff, err := json.Marshal(&MappingsFile{SchemaVersion: 1})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(rawOff), `"board"`) {
		t.Errorf("unset board config must be omitted from JSON; got %s", rawOff)
	}

	rawOn, err := json.Marshal(&MappingsFile{SchemaVersion: 1, Board: &BoardConfig{TelegramMirror: true}})
	if err != nil {
		t.Fatal(err)
	}
	var back MappingsFile
	if err := json.Unmarshal(rawOn, &back); err != nil {
		t.Fatal(err)
	}
	if !back.BoardTelegramMirrorEnabled() {
		t.Error("enabled board.telegram_mirror must survive JSON round trip")
	}
}

func TestBoardConfig_CloneDeepCopy(t *testing.T) {
	orig := &MappingsFile{SchemaVersion: 1, Board: &BoardConfig{TelegramMirror: true}}
	cloned := orig.Clone()
	if !cloned.BoardTelegramMirrorEnabled() {
		t.Fatal("Clone must preserve board.telegram_mirror=true")
	}
	cloned.Board.TelegramMirror = false
	if !orig.BoardTelegramMirrorEnabled() {
		t.Fatal("mutating cloned BoardConfig leaked into original")
	}

	off := &MappingsFile{SchemaVersion: 1}
	if got := off.Clone(); got.Board != nil || got.BoardTelegramMirrorEnabled() {
		t.Fatalf("Clone of nil Board = %+v, want nil", got.Board)
	}
}
