package c3types

import "regexp"

var channelTag = regexp.MustCompile(`(?i)<(\s*/?\s*channel)`)

// InBlock returns a chat message's text for the inside of a <channel> block: nothing in it can end the block early
// or open another, which would read as a message of its own.
func InBlock(text string) string { return channelTag.ReplaceAllString(text, "&lt;$1") }
