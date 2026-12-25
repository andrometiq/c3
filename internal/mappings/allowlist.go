package mappings

import "slices"

// AllowlistOrEmpty returns the current allowlist, or an empty one if unset.
// Safe to call on a nil MappingsFile (returns an empty allowlist).
//
// Migration shim: brokers built before the allowlist schema landed wrote
// mappings.json without an `allowlist` key. On first read of such a file,
// `mf.Allowlist` is nil; this helper lets callers treat that case
// identically to "allowlist present but empty" without sprinkling nil
// checks across the channel filter, the pairing state machine, etc.
func (mf *MappingsFile) AllowlistOrEmpty() Allowlist {
	if mf == nil || mf.Allowlist == nil {
		return Allowlist{}
	}
	return *mf.Allowlist
}

// IsUserAllowed reports whether userID is in the DM-cleared user set.
func (mf *MappingsFile) IsUserAllowed(userID int64) bool {
	if mf == nil || mf.Allowlist == nil {
		return false
	}
	for _, u := range mf.Allowlist.Users {
		if u == userID {
			return true
		}
	}
	return false
}

// Owner is the operator that telegram's master_user_id names. Without one who is
// also allowed in, C3 doesn't know who the owner is.
func (mf *MappingsFile) Owner() (userID int64, isKnown bool) {
	if mf == nil {
		return 0, false
	}
	userID = mf.Channels["telegram"].MasterUserID
	return userID, userID != 0 && mf.IsUserAllowed(userID)
}

// IsGroupAllowed reports whether chatID is in the group-cleared set, as an
// ordinary group or a guest group.
func (mf *MappingsFile) IsGroupAllowed(chatID int64) bool {
	return mf != nil && mf.Allowlist != nil && (slices.Contains(mf.Allowlist.Groups, chatID) || slices.Contains(mf.Allowlist.GuestGroups, chatID))
}

// AddAllowedUser appends userID to the allowlist if not already present.
// Idempotent. Allocates mf.Allowlist if nil. Who comes in anew has to say again
// that their private chat, which has the same id, may keep full access.
func (mf *MappingsFile) AddAllowedUser(userID int64) {
	if mf.Allowlist == nil {
		mf.Allowlist = &Allowlist{}
	}
	for _, u := range mf.Allowlist.Users {
		if u == userID {
			return
		}
	}
	mf.TrustChat(userID, false)
	mf.Allowlist.Users = append(mf.Allowlist.Users, userID)
}

// AddAllowedGroup appends chatID to the allowlist if not already present.
// Idempotent. Allocates mf.Allowlist if nil. One that is or was a guest group
// comes in as a guest group.
func (mf *MappingsFile) AddAllowedGroup(chatID int64) {
	if mf.IsGuestGroup(chatID) {
		mf.AddGuestGroup(chatID)
	} else if !mf.IsGroupAllowed(chatID) {
		if mf.Allowlist == nil {
			mf.Allowlist = &Allowlist{}
		}
		mf.TrustChat(chatID, false) // somebody can have taken the group out of the file by hand
		mf.Allowlist.Groups = append(mf.Allowlist.Groups, chatID)
	}
}

// IsGuestGroup reports whether chatID was ever paired with --guests. It says
// nothing about whether the group is let in: that is IsGroupAllowed.
func (mf *MappingsFile) IsGuestGroup(chatID int64) bool {
	return mf != nil && mf.Allowlist != nil && (slices.Contains(mf.Allowlist.GuestGroups, chatID) || slices.Contains(mf.Allowlist.RemovedGuestGroups, chatID))
}

// AddGuestGroup lets the group in, as a guest group.
func (mf *MappingsFile) AddGuestGroup(chatID int64) {
	mf.TrustChat(chatID, false)
	if mf.Allowlist == nil {
		mf.Allowlist = &Allowlist{}
	}
	list := mf.Allowlist
	list.Groups, list.RemovedGuestGroups = without(list.Groups, chatID), without(list.RemovedGuestGroups, chatID)
	if !slices.Contains(list.GuestGroups, chatID) {
		list.GuestGroups = append(list.GuestGroups, chatID)
	}
}

// RemoveAllowedGroup shuts a group out and reports whether it was in. One that
// was a guest group is one again if it is ever paired anew.
func (mf *MappingsFile) RemoveAllowedGroup(chatID int64) bool {
	if !mf.IsGroupAllowed(chatID) {
		return false
	}
	mf.TrustChat(chatID, false)
	list := mf.Allowlist
	if slices.Contains(list.GuestGroups, chatID) {
		list.RemovedGuestGroups = append(without(list.RemovedGuestGroups, chatID), chatID)
	}
	list.Groups, list.GuestGroups = without(list.Groups, chatID), without(list.GuestGroups, chatID)
	return true
}

// IsTrustedChat reports whether T3 threads keep full access in the chat.
func (mf *MappingsFile) IsTrustedChat(chatID int64) bool {
	return mf != nil && slices.Contains(mf.T3.TrustedChats, chatID)
}

// TrustChat puts a chat on that list or takes it off, and reports whether that changed anything.
func (mf *MappingsFile) TrustChat(chatID int64, isTrusted bool) (isChanged bool) {
	if chatID == 0 || mf.IsTrustedChat(chatID) == isTrusted {
		return false
	}
	mf.T3.TrustedChats = without(mf.T3.TrustedChats, chatID)
	if isTrusted {
		mf.T3.TrustedChats = append(mf.T3.TrustedChats, chatID)
	}
	return true
}

// without returns a list of its own, so that whoever ranges over the old one sees all of it.
func without(ids []int64, id int64) []int64 {
	return slices.DeleteFunc(slices.Clone(ids), func(other int64) bool { return other == id })
}
