package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path/filepath"

	"github.com/Andrometiq/c3/internal/machine"
	"github.com/Andrometiq/c3/internal/sessionrecord"
)

// spareRoom stays free on the disk after a copy.
var spareRoom uint64 = 1 << 30

var (
	errNoHome    = errors.New("C3 can't find the folder of T3's Antigravity, so nothing was done.")
	errUnsettled = errors.New("This conversation isn't written down completely. Open it in a terminal once more, close it there, then send /t3 again.")
	errNoRoom    = errors.New("There isn't enough room on the disk for T3's copy of this conversation, so nothing was done.")
	errNoCopy    = errors.New("C3 couldn't copy this conversation for T3, so nothing was done. C3's log says why.")
)

// homeOfCopies is where T3 has its Antigravity keep its conversations.
func (r *runner) homeOfCopies(instance string) string {
	return filepath.Join(r.home, "userdata", "providers", "antigravity", fmt.Sprintf("%x", sha256.Sum256([]byte(instance))), "antigravity-acp")
}

// copyForT3 gives T3's Antigravity a copy of a terminal's conversation, unless it has one: that has T3's own part by now.
// undo removes what was copied, for when no thread came of it.
func (r *runner) copyForT3(ctx context.Context, session keptSession) (undo func(), err error) {
	undo, err = copyConversation(ctx, session.home, r.homeOfCopies(session.agent.InstanceID), session.id)
	if err != nil && !errors.Is(err, errNoHome) && !errors.Is(err, errUnsettled) && !errors.Is(err, errNoRoom) {
		log.Printf("t3: copying a conversation of Antigravity: %v", err) // it names folders, which a group shouldn't read
		err = errNoCopy
	}
	return undo, err
}

// copyConversation copies a conversation from one home of Antigravity to another: its folder below brain, and its
// database, by which Antigravity knows it. All of it is put together aside and moved into place at the end, the database
// last. Of the first home it only reads these two.
func copyConversation(ctx context.Context, from, to, id string) (undo func(), err error) {
	undo = func() {}
	database, brain := filepath.Join("conversations", id+".db"), filepath.Join("brain", id)
	if info, err := os.Stat(to); err != nil || !info.IsDir() {
		return undo, errNoHome
	}
	if _, err := os.Lstat(filepath.Join(to, database)); !errors.Is(err, fs.ErrNotExist) {
		return undo, err
	}
	source, err := os.OpenRoot(from) // which no link leads out of
	if err != nil {
		return undo, err
	}
	defer source.Close()
	before, err := settled(source, database)
	if err != nil {
		return undo, err
	}
	if info, err := source.Lstat(brain); err != nil || !info.IsDir() { // a link could lead to the rest of that home
		return undo, errors.Join(err, errors.New("the conversation has no folder of its own"))
	}
	names, size := []string{database}, before.Size()
	err = fs.WalkDir(source.FS(), filepath.ToSlash(brain), func(name string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		info, err := entry.Info()
		if err == nil {
			names, size = append(names, filepath.FromSlash(name)), size+info.Size()
		}
		return err
	})
	if err != nil {
		return undo, err
	}
	if disks := machine.ReadDisks(to); len(disks) > 0 && disks[0].Free < uint64(size)+spareRoom {
		return undo, errNoRoom
	}

	aside := filepath.Join(to, ".c3-"+id)
	if err := os.RemoveAll(aside); err != nil { // C3 may have ended in the middle of the last try
		return undo, err
	}
	defer os.RemoveAll(aside)
	for _, name := range names {
		if err := errors.Join(ctx.Err(), copyFile(source, name, filepath.Join(aside, name))); err != nil {
			return undo, err
		}
	}
	if after, err := settled(source, database); err != nil || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) { // somebody opened it meanwhile
		return undo, errUnsettled
	}
	put := func(name string, move func(from, to string) error) error {
		return errors.Join(os.MkdirAll(filepath.Dir(filepath.Join(to, name)), 0o700), move(filepath.Join(aside, name), filepath.Join(to, name)))
	}
	if err := put(brain, os.Rename); err != nil {
		return undo, err
	}
	if err := put(database, os.Link); err != nil { // which replaces nothing, unlike Rename with a file
		return undo, errors.Join(err, os.RemoveAll(filepath.Join(to, brain)))
	}
	return func() { _, _ = os.Remove(filepath.Join(to, database)), os.RemoveAll(filepath.Join(to, brain)) }, nil
}

// settled returns a database that nobody has open: what isn't in it yet, or has to come out again, stands in a second
// file next to it.
func settled(home *os.Root, database string) (os.FileInfo, error) {
	for _, second := range []string{"-wal", "-journal"} {
		if rest, err := home.Lstat(database + second); err == nil && rest.Size() > 0 {
			return nil, errUnsettled
		}
	}
	info, err := home.Lstat(database)
	if err == nil && !info.Mode().IsRegular() {
		err = errors.New("the database is no regular file")
	}
	return info, err
}

func copyFile(home *os.Root, name, to string) error {
	in, err := home.Open(name)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(to), 0o700); err != nil {
		return err
	}
	out, err := os.OpenFile(to, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Sync(), out.Close())
}

// hasAllOf says whether T3's copy has all that the terminal's transcript has: both only grow, so one that got nothing
// new since is the beginning of the other.
func (r *runner) hasAllOf(session keptSession) bool {
	copied, _, _ := sessionrecord.Find("agy", r.homeOfCopies(session.agent.InstanceID), session.id)
	return copied == "" || isBeginning(session.path, copied) // without one C3 can't tell
}

func isBeginning(path, longer string) bool {
	first, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	second, err := os.ReadFile(longer)
	return err == nil && bytes.HasPrefix(second, first)
}
