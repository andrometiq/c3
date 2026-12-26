package c3types

// Callback data prefixes owned by C3. Broker cards and channel dispatch share
// these constants so both sides agree on which taps belong to C3.
const (
	CallbackPrefixInternal = "c3:"
	CallbackPrefixPerm     = "perm:"
	CallbackPrefixAsk      = "ask:"
	CallbackPrefixAuto     = CallbackPrefixInternal + "auto:"
	CallbackPrefixGuest    = CallbackPrefixInternal + "guest:"
	CallbackPrefixT3       = CallbackPrefixInternal + "t3:"
	CallbackPrefixWatch    = CallbackPrefixInternal + "watch:"
	CallbackPrefixSleep    = CallbackPrefixInternal + "sleep:"
	CallbackPrefixMove     = CallbackPrefixInternal + "move:"
	CallbackPrefixOwnerAsk = CallbackPrefixInternal + CallbackPrefixAsk
)
