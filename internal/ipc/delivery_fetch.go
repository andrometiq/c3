package ipc

import (
	"encoding/hex"
	"fmt"
	"strings"
)

// Members are in the same order as messages, including replacement notices.
// Revisions are opaque SHA-256 digests of the stored tracked row.
type FetchReceiptMember struct {
	RecordID string `json:"record_id"`
	Revision string `json:"revision"`
}

type FetchConfirmReq struct {
	Op         Op     `json:"op"`
	LeaseToken string `json:"lease_token"`
}

const FetchReceiptStart = "[C3_FETCH_RECEIPT_V1]"
const FetchReceiptEnd = "[/C3_FETCH_RECEIPT_V1]"

// FetchReceiptTrailer has no final newline. The adapter appends it verbatim
// after the rendered body; no prose may follow the closing delimiter.
func FetchReceiptTrailer(token string, members []FetchReceiptMember) string {
	var out strings.Builder
	fmt.Fprintf(&out, "%s\ngroup %s\n", FetchReceiptStart, token)
	for _, m := range members {
		fmt.Fprintf(&out, "member %s %s\n", m.RecordID, m.Revision)
	}
	out.WriteString(FetchReceiptEnd)
	return out.String()
}

// FetchReceiptTrailerMatches parses only a final, complete receipt trailer at
// the end of text. Body formatting and member order may vary, but duplicate,
// missing, unexpected, or malformed members — or trailing prose after
// FetchReceiptEnd — never confirm.
func FetchReceiptTrailerMatches(text, token string, expected []FetchReceiptMember) bool {
	start := strings.LastIndex(text, FetchReceiptStart+"\n")
	if start < 0 || (start > 0 && text[start-1] != '\n') || token == "" || len(expected) == 0 {
		return false
	}
	lines := strings.Split(text[start:], "\n")
	if len(lines) != len(expected)+3 || lines[1] != "group "+token || lines[len(lines)-1] != FetchReceiptEnd {
		return false
	}
	want := make(map[FetchReceiptMember]bool, len(expected))
	ids := make(map[string]bool, len(expected))
	for _, m := range expected {
		if !fetchReceiptAtom(m.RecordID) || !fetchReceiptRevision(m.Revision) || ids[m.RecordID] {
			return false
		}
		ids[m.RecordID], want[m] = true, true
	}
	for _, line := range lines[2 : len(lines)-1] {
		parts := strings.Split(line, " ")
		if len(parts) != 3 || parts[0] != "member" {
			return false
		}
		m := FetchReceiptMember{RecordID: parts[1], Revision: parts[2]}
		if !want[m] {
			return false
		}
		delete(want, m)
	}
	return len(want) == 0 && fetchReceiptAtom(token)
}

func fetchReceiptRevision(s string) bool {
	if len(s) != 64 || s != strings.ToLower(s) {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func fetchReceiptAtom(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}
