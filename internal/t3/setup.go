package t3

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/c3dir"
	"github.com/Andrometiq/c3/internal/osutil"
)

// ToolServer is C3's name on T3's list of MCP servers, and so a part of its tools' names. T3 skips the agents'
// own servers by name, so it must not be a name that C3 has in an agent's own settings.
const ToolServer = "c3_t3"

// Setup is what `c3-broker t3 on` found. It stays until `c3-broker t3 off` has undone all of it.
type Setup struct {
	Home    string // T3's folder
	Command string // T3's command
	Adapter string // c3-t3-adapter
}

// StateFolder holds all that C3 stores about T3, for its owner only.
func StateFolder() (string, error) {
	state, err := c3dir.State()
	if err != nil {
		return "", err
	}
	return filepath.Join(state, "t3"), nil
}

func statePath(name string) (string, error) {
	folder, err := StateFolder()
	return filepath.Join(folder, name), err
}

// IsOn tells whether T3 support is on. C3's direct adapters stand down inside T3 only then.
func IsOn() bool {
	path, err := statePath("on")
	if err == nil {
		_, err = os.Stat(path)
	}
	return err == nil
}

// SetOn makes IsOn say so from now on.
func SetOn(isOn bool) error {
	path, err := statePath("on")
	if err != nil {
		return err
	}
	if isOn {
		return WriteFile(path, nil, 0o600)
	}
	return os.RemoveAll(path)
}

// LoadSetup returns nil if there is none.
func LoadSetup() (*Setup, error) {
	path, err := statePath("setup.json")
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	var setup Setup
	if err == nil {
		err = json.Unmarshal(data, &setup)
	}
	if err != nil {
		return nil, fmt.Errorf("t3: %s: %w", path, err)
	}
	return &setup, nil
}

// Save stores the setup; nil removes it.
func (s *Setup) Save() error {
	path, err := statePath("setup.json")
	if err != nil {
		return err
	}
	if s == nil {
		return os.RemoveAll(path)
	}
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return WriteFile(path, data, 0o600)
}

// WriteFile replaces a file in one step, so that nobody reads a part of it. A folder it has to make is for
// the owner only.
func WriteFile(path string, data []byte, mode os.FileMode) error {
	return ReplaceFile(path, data, mode, func() error { return nil })
}

// ReplaceFile is WriteFile for a file others write too: check runs right before the old file goes, and its
// error keeps it.
func ReplaceFile(path string, data []byte, mode os.FileMode, check func() error) error {
	folder := filepath.Dir(path)
	if err := os.MkdirAll(folder, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(folder, "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(data)
	if err = errors.Join(err, file.Chmod(mode), file.Sync(), file.Close()); err != nil {
		return err
	}
	if err := check(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	return osutil.SyncDir(folder)
}

// Keys is C3's key to the T3 of this setup. While T3 isn't running, Server is empty.
func (s *Setup) Keys() (*Keys, error) {
	path, err := statePath("token.json")
	if err != nil {
		return nil, err
	}
	keys := &Keys{Path: path, Command: s.Command, Home: s.Home}
	_ = keys.locate()
	return keys, nil
}

// SettingsPath is where T3 keeps its settings.
func (s *Setup) SettingsPath() string { return filepath.Join(s.Home, "userdata", "settings.json") }

// locate asks T3's folder for the server's address, which can be another after each start of T3.
func (k *Keys) locate() error {
	if k.Home == "" {
		return nil
	}
	path := filepath.Join(k.Home, "userdata", "server-runtime.json")
	var running struct{ Origin string }
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("t3: T3 isn't running: there is no %s", path)
	}
	if err == nil {
		err = json.Unmarshal(data, &running)
	}
	if err != nil {
		return fmt.Errorf("t3: %s: %w", path, err)
	}
	k.Server = Server(running.Origin)
	return nil
}

// CheckServer finds T3's server and tells its version, or why C3 can't work with it. It takes no key.
func (k *Keys) CheckServer(ctx context.Context) (version string, err error) {
	if err := k.locate(); err != nil {
		return "", err
	}
	var contract Contract
	err = contract.checkServer(ctx, k.Server)
	return contract.version, err
}

// Check returns the stored key, and an error if T3 doesn't accept it.
func (k *Keys) Check(ctx context.Context) (Key, error) {
	key, err := k.Load()
	if err == nil {
		err = k.checkKey(ctx, key)
	}
	return key, err
}
