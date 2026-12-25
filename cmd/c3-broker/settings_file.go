package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/t3"
)

var errSettingsSaved = errors.New("it was saved meanwhile")

// changeSettings is how C3 writes into another program's settings: change makes the new content from the
// current one (nil: there is no file). That program can save them at any time too, so the content is looked at
// again right before the new file takes its place. A file that the user made read-only stays as it is.
func changeSettings(path string, change func([]byte) ([]byte, error)) error {
	if real := behindLinks(path); real != path {
		if _, err := os.Stat(filepath.Dir(real)); err != nil {
			return fmt.Errorf("%s is a link into a folder that isn't there: %w", path, err)
		}
		path = real
	}
	for range 5 {
		data, mode, err := readSettings(path)
		if err != nil {
			return err
		}
		changed, err := change(data)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		if bytes.Equal(changed, data) {
			return nil
		}
		if err := checkWritable(path); err != nil {
			return err
		}
		err = t3.ReplaceFile(path, changed, mode, func() error {
			if now, _, err := readSettings(path); err != nil || !bytes.Equal(now, data) {
				return errSettingsSaved
			}
			return nil
		})
		if !errors.Is(err, errSettingsSaved) {
			return err
		}
	}
	return fmt.Errorf("%s keeps changing", path)
}

// behindLinks is the file that path stands for, also when that one doesn't exist yet.
func behindLinks(path string) string {
	for range 40 {
		if real, err := filepath.EvalSymlinks(path); err == nil {
			return real
		}
		target, err := os.Readlink(path)
		if err != nil {
			break
		}
		if !filepath.IsAbs(target) {
			folder := filepath.Dir(path)
			if real, err := filepath.EvalSymlinks(folder); err == nil {
				folder = real
			}
			target = filepath.Join(folder, target)
		}
		path = target
	}
	return path
}

// checkWritable fails if path is a file that may not be written.
func checkWritable(path string) error {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return file.Close()
}

// readSettings gives the content and the mode of a file, and nil and the mode for a new one if there is none.
func readSettings(path string) ([]byte, os.FileMode, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0o600, nil
	}
	if err != nil {
		return nil, 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, 0, err
	}
	return data, info.Mode().Perm(), nil
}

// parseSettings takes only the outermost level apart, so that the rest is written back as it was. Nothing and
// null are an empty object.
func parseSettings(data []byte) (map[string]json.RawMessage, error) {
	object := map[string]json.RawMessage{}
	if len(bytes.TrimSpace(data)) == 0 {
		return object, nil
	}
	if err := json.Unmarshal(data, &object); err != nil {
		return nil, fmt.Errorf("C3 left it alone, as it isn't the plain JSON object that C3 expects (%w); correct it and try again", err)
	}
	if object == nil {
		object = map[string]json.RawMessage{}
	}
	return object, nil
}

func encodeSettings(value any) ([]byte, error) {
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	err := encoder.Encode(value)
	return out.Bytes(), err
}

// mergeMCPServer makes command the server c3 in the MCP settings of an agent.
func mergeMCPServer(path, command string) error {
	return changeSettings(path, func(data []byte) ([]byte, error) { return putMCPServer(data, command) })
}

// putMCPServer keeps the other servers, and what the user added to C3's own, such as env. The arguments belong
// to the command that was there.
func putMCPServer(data []byte, command string) ([]byte, error) {
	all, err := parseSettings(data)
	if err != nil {
		return nil, err
	}
	servers, err := parseSettings(all["mcpServers"])
	if err != nil {
		return nil, fmt.Errorf("mcpServers: %w", err)
	}
	entry, err := parseSettings(servers["c3"])
	if err != nil {
		return nil, fmt.Errorf("mcpServers.c3: %w", err)
	}
	var old string
	if entry["command"] == nil {
		entry = map[string]json.RawMessage{} // a server at an address, if any
	} else if _ = json.Unmarshal(entry["command"], &old); old == command && entry["args"] == nil {
		return data, nil
	}
	delete(entry, "args")
	var errs [4]error
	entry["command"], errs[0] = encodeSettings(command)
	servers["c3"], errs[1] = encodeSettings(entry)
	all["mcpServers"], errs[2] = encodeSettings(servers)
	data, errs[3] = encodeSettings(all)
	return data, errors.Join(errs[:]...)
}
