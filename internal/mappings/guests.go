package mappings

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Guest is one person let in with a guest's rights only: they can write to a
// session, never approve, answer or command it.
type Guest struct {
	Name           string `json:"name"`
	TelegramUserID int64  `json:"telegram_user_id,omitempty"`
}

// GuestByTelegramID returns the guest with that Telegram account and its key.
func (mf *MappingsFile) GuestByTelegramID(userID int64) (key string, guest Guest, ok bool) {
	if mf == nil || userID == 0 {
		return "", Guest{}, false
	}
	for key, guest := range mf.Guests {
		if guest.TelegramUserID == userID {
			return key, guest, true
		}
	}
	return "", Guest{}, false
}

const maxGuestNameRunes = 40

// ValidateGuest checks one entry of guests. The name is shown inside the mark
// on a guest's messages, so nothing in it may end that mark or its line, and a
// ':' in a key belongs to the ids C3 makes for people without an entry.
func ValidateGuest(key string, guest Guest) error {
	if key == "" || strings.ContainsFunc(key, func(r rune) bool {
		return r == ':' || unicode.IsSpace(r) || !unicode.IsPrint(r)
	}) {
		return fmt.Errorf("guest key %q must be one word without a colon", key)
	}
	if strings.TrimSpace(guest.Name) == "" || utf8.RuneCountInString(guest.Name) > maxGuestNameRunes ||
		strings.ContainsFunc(guest.Name, func(r rune) bool { return !unicode.IsPrint(r) || strings.ContainsRune("[]·@", r) }) {
		return fmt.Errorf("guest %q needs a plain name of up to %d characters, without brackets, · or @", key, maxGuestNameRunes)
	}
	return nil
}

func (mf *MappingsFile) validateGuests() error {
	accounts := map[int64]string{}
	for key, guest := range mf.Guests {
		if err := ValidateGuest(key, guest); err != nil {
			return fmt.Errorf("mappings: %w", err)
		}
		if other, isTaken := accounts[guest.TelegramUserID]; isTaken && guest.TelegramUserID != 0 {
			return fmt.Errorf("mappings: guests %q and %q have the same telegram_user_id", min(key, other), max(key, other))
		}
		accounts[guest.TelegramUserID] = key
	}
	return nil
}
