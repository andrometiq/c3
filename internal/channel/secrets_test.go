package channel

import (
	"errors"
	"slices"
	"testing"
)

func TestOneUnreadableListOfKeysKeepsTheOthers(t *testing.T) {
	before := secretFiles
	defer func() { secretFiles = before }()
	secretFiles = nil
	RegisterSecretFiles(func() ([]string, error) { return []string{"/a"}, nil })
	RegisterSecretFiles(func() ([]string, error) { return nil, errors.New("no home") })
	RegisterSecretFiles(func() ([]string, error) { return []string{"/b"}, nil })
	if files, err := SecretFiles(); err == nil || !slices.Equal(files, []string{"/a", "/b"}) {
		t.Errorf("%v, %v", files, err)
	}
}
