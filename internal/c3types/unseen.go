package c3types

import (
	"strings"
	"unicode"
)

// IsUnseen says whether a chat shows nothing for a character, or something that reads as another one: what an
// approval shows must be what runs. U+FFFC and U+1D159 have no look of their own, and the last three marks are those that
// Telegram takes out of every text.
func IsUnseen(r rune) bool {
	return !unicode.IsPrint(r) && r != '\n' && r != '\t' || strings.ContainsRune("\ufffc\ufffd\u2800\U0001d159\u0333\u033f\u030a", r) ||
		unicode.In(r, unicode.Other_Default_Ignorable_Code_Point, unicode.Variation_Selector)
}
