//go:build !windows

package autohook

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// resolveTrustedAgyAdapterBinary resolves `c3-agy-adapter` by walking PATH
// strictly from left to right and fails closed unless:
//   - No PATH entry ahead of the match is empty or relative (preventing CWD
//     hijacking when run_command executes in in.CWD instead of the hook's CWD).
//   - The matched path and its EvalSymlinks target both lie outside the
//     session's writable workspace/artifact roots (preventing a sandboxed agent
//     from planting a binary in its workspace and self-approving it).
//   - Every directory along both the matched path's ancestor chain and the
//     resolved target's ancestor chain is owned by this user or root, with a
//     non-world-writable immediate parent and no non-sticky world-writable
//     ancestors (preventing symlink-swap or parent-rename TOCTOU).
//   - The resolved binary is a regular, executable, non-world-writable file
//     owned by this user or root.
func resolveTrustedAgyAdapterBinary(in agyHookInput) bool {
	pathEnv := os.Getenv("PATH")
	if pathEnv == "" {
		return false
	}
	var matched string
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" || !filepath.IsAbs(dir) {
			return false
		}
		cand := filepath.Join(dir, "c3-agy-adapter")
		if _, err := os.Lstat(cand); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return false
		}
		matched = cand
		break
	}
	if matched == "" {
		return false
	}
	return isTrustedAgyAdapterPath(matched, in)
}

func isTrustedAgyAdapterPath(cand string, in agyHookInput) bool {
	if !filepath.IsAbs(cand) {
		return false
	}
	if isPathWithinAgySafeRoots(cand, in.CWD, in.WorkspacePaths, in.ArtifactDirectoryPath) {
		return false
	}
	if !isTrustedDirChain(filepath.Dir(cand)) {
		return false
	}
	linfo, err := os.Lstat(cand)
	if err != nil {
		return false
	}
	uid := uint32(os.Getuid())
	if linfo.Mode()&os.ModeSymlink != 0 {
		if lst, ok := linfo.Sys().(*syscall.Stat_t); !ok || (lst.Uid != uid && lst.Uid != 0) {
			return false
		}
	}
	resolved, err := filepath.EvalSymlinks(cand)
	if err != nil || !filepath.IsAbs(resolved) {
		return false
	}
	if isPathWithinAgySafeRoots(resolved, in.CWD, in.WorkspacePaths, in.ArtifactDirectoryPath) {
		return false
	}
	if !isTrustedDirChain(filepath.Dir(resolved)) {
		return false
	}
	fi, err := os.Stat(resolved)
	if err != nil || !fi.Mode().IsRegular() || fi.Mode()&0111 == 0 || fi.Mode()&0002 != 0 {
		return false
	}
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || (st.Uid != uid && st.Uid != 0) {
		return false
	}
	return true
}

// isTrustedDirChain checks that dir (the immediate parent of the binary or
// symlink) is a non-world-writable directory owned by this user or root, and
// that every ancestor up to "/" is owned by this user or root and is not
// world-writable without the sticky bit (so another user cannot swap a parent).
func isTrustedDirChain(dir string) bool {
	cleaned := filepath.Clean(dir)
	if !filepath.IsAbs(cleaned) {
		return false
	}
	uid := uint32(os.Getuid())
	cur := cleaned
	for depth := 0; depth < 128; depth++ {
		fi, err := os.Lstat(cur)
		if err != nil {
			return false
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			if st, ok := fi.Sys().(*syscall.Stat_t); !ok || (st.Uid != uid && st.Uid != 0) {
				return false
			}
			fi, err = os.Stat(cur)
			if err != nil {
				return false
			}
		}
		if !fi.IsDir() {
			return false
		}
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok || (st.Uid != uid && st.Uid != 0) {
			return false
		}
		if depth == 0 {
			// Immediate parent must never be world-writable (rejects /tmp directly).
			if fi.Mode()&0002 != 0 {
				return false
			}
		} else {
			// Higher ancestors may be sticky world-writable (e.g. /tmp -> root
			// sticky), never non-sticky world-writable.
			if fi.Mode()&0002 != 0 && fi.Mode()&os.ModeSticky == 0 {
				return false
			}
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return true
		}
		cur = parent
	}
	return false
}
