package mappings

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/Andrometiq/c3/internal/osutil"
)

// Read parses the mappings.json file at path. Returns os.IsNotExist-friendly
// error if the file is missing.
func Read(path string) (*MappingsFile, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var mf MappingsFile
	if err := json.Unmarshal(data, &mf); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	return &mf, nil
}

// ReadWithBak reads AND validates the mappings file at path, with a one-
// generation backup fallback. It exists so a hand-edit that corrupts
// mappings.json no longer dead-ends the broker at startup the way it did before
// (every successful Write leaves a last-good path+".bak").
//
//   - Missing primary: returns the os.IsNotExist error UNCHANGED so the caller
//     can seed a skeleton (do not mask "no config" as "bad config").
//   - Primary parses AND validates: returns it, usedBak=false.
//   - Primary missing-fields / unparseable: if path+".bak" parses AND validates,
//     returns THAT with usedBak=true; otherwise returns the primary's original
//     error (usedBak=false) so the caller can surface it.
func ReadWithBak(path string) (mf *MappingsFile, usedBak bool, err error) {
	mf, err = Read(path)
	switch {
	case err != nil:
		if os.IsNotExist(err) {
			return nil, false, err // caller seeds a skeleton
		}
		// primary unparseable — fall through to the .bak attempt
	default:
		if verr := mf.Validate(); verr != nil {
			err = fmt.Errorf("validate %s: %w", path, verr)
			mf = nil
		} else {
			return mf, false, nil // primary good
		}
	}

	// Primary is present but bad (parse or validate). Try the last-good backup.
	primaryErr := err
	bmf, berr := Read(path + ".bak")
	if berr != nil {
		return nil, false, primaryErr // no usable backup — surface the primary error
	}
	if verr := bmf.Validate(); verr != nil {
		return nil, false, primaryErr // backup also bad — surface the primary error
	}
	return bmf, true, nil
}

// Write atomically rewrites the mappings file at path, at mode 0600 because it
// contains the bot token.
//
// The file it replaces is kept, one generation (spec §4.3): as path+".bak" if it
// is valid, else as path+".invalid", so a broken hand edit neither gets lost nor
// takes the place of the last good backup. A file that can't be read is not
// replaced.
func Write(path string, mf *MappingsFile) error {
	data, err := json.MarshalIndent(mf, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal mappings: %w", err)
	}
	old, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("back up mappings: %w", err)
	}
	if err == nil {
		backup := path + ".bak"
		var prev MappingsFile
		if json.Unmarshal(old, &prev) != nil || prev.Validate() != nil {
			backup = path + ".invalid"
		}
		if err := osutil.WriteFileAtomic(backup, old, 0o600); err != nil {
			return fmt.Errorf("backup %s -> %s: %w", path, backup, err)
		}
	}
	return osutil.WriteFileAtomic(path, data, 0o600)
}
