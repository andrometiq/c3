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

// IsGroupAllowed reports whether chatID is in the group-cleared set.
func (mf *MappingsFile) IsGroupAllowed(chatID int64) bool {
	if mf == nil || mf.Allowlist == nil {
		return false
	}
	for _, g := range mf.Allowlist.Groups {
		if g == chatID {
			return true
		}
	}
	return false
}

// AddAllowedUser appends userID to the allowlist if not already present.
// Idempotent. Allocates mf.Allowlist if nil.
func (mf *MappingsFile) AddAllowedUser(userID int64) {
	if mf.Allowlist == nil {
		mf.Allowlist = &Allowlist{}
	}
	for _, u := range mf.Allowlist.Users {
		if u == userID {
			return
		}
	}
	mf.Allowlist.Users = append(mf.Allowlist.Users, userID)
}

// AddAllowedGroup appends chatID to the allowlist if not already present.
// Idempotent. Allocates mf.Allowlist if nil.
func (mf *MappingsFile) AddAllowedGroup(chatID int64) {
	if mf.Allowlist == nil {
		mf.Allowlist = &Allowlist{}
	}
	for _, g := range mf.Allowlist.Groups {
		if g == chatID {
			return
		}
	}
	mf.Allowlist.Groups = append(mf.Allowlist.Groups, chatID)
}

// IsGuestGroup reports whether chatID was paired with --guests. It says
// nothing about whether the group is let in: that is IsGroupAllowed.
func (mf *MappingsFile) IsGuestGroup(chatID int64) bool {
	return mf != nil && mf.Allowlist != nil && slices.Contains(mf.Allowlist.GuestGroups, chatID)
}

// AddGuestGroup lets the group in, as a guest group.
func (mf *MappingsFile) AddGuestGroup(chatID int64) {
	mf.AddAllowedGroup(chatID)
	if !mf.IsGuestGroup(chatID) {
		mf.Allowlist.GuestGroups = append(mf.Allowlist.GuestGroups, chatID)
	}
}

// RemoveAllowedGroup shuts a group out and reports whether it was in. One that
// was a guest group is one again if it is ever paired anew.
func (mf *MappingsFile) RemoveAllowedGroup(chatID int64) bool {
	if !mf.IsGroupAllowed(chatID) {
		return false
	}
	mf.Allowlist.Groups = slices.DeleteFunc(mf.Allowlist.Groups, func(id int64) bool { return id == chatID })
	return true
}
