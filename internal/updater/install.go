package updater

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// maxBinaryBytes caps a single extracted binary so a malicious tarball can't
// exhaust the disk during extraction. C3 binaries are a few MiB; 200 MiB is
// far above any real one.
const maxBinaryBytes = 200 << 20

const (
	sttBundleRelativePath  = "plugins/c3/stt"
	ttsBundleRelativePath  = "plugins/c3/tts"
	grokPluginRelativePath = "plugins/c3-grok"
	maxBundleBytes         = 50 << 20
)

// bundle is a folder of runtime files that is installed as a whole.
type bundle struct {
	name      string
	path      string // below the install folder
	providers string // below path; users add *.py files here
	keepAs    string // keep the folder it replaces under this name, beside it
	required  []string
}

var sttBundle = bundle{
	name:      "STT",
	path:      sttBundleRelativePath,
	providers: "stt-pkg/providers",
	required: []string{
		"stt-handler.py",
		"stt-pkg/stt.py",
		"stt-pkg/vocabulary.txt",
		"stt-pkg/providers/gemini-3-flash-openrouter.py",
		"stt-pkg/providers/soniox-stt-async-v5.py",
		"stt-pkg/providers/elevenlabs-scribe-v2.py",
		"stt-pkg/providers/sarvam-saaras-v3.py",
	},
}

var ttsBundle = bundle{
	name:      "TTS",
	path:      ttsBundleRelativePath,
	providers: "tts-pkg/providers",
	keepAs:    "tts.previous",
	required: []string{
		"tts-handler.py",
		"tts-pkg/tts.py",
		"tts-pkg/providers/__init__.py",
		"tts-pkg/providers/openrouter-gemini-tts.py",
		"tts-pkg/providers/sarvam-bulbul-v3.py",
		"tts-pkg/providers/elevenlabs-flash-v25.py",
	},
}

// ExecutableDir returns the directory the currently-running executable lives in,
// with symlinks resolved (os.Executable then EvalSymlinks). This is the install
// target: swapping binaries here means the swap lands next to the binary that's
// running now.
//
// Self-update safety (Linux): replacing the file backing a RUNNING process is
// safe. os.Rename replaces the DIRECTORY ENTRY; the running process keeps its
// open inode (the old code) until it exits, and the new file gets a fresh inode.
// The next exec of the path — an adapter re-spawning c3-broker after the old one
// drains — picks up the new binary.
func ExecutableDir() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve own executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Dir(exe), nil
}

// InstallBinaries stages then installs the binaries in srcPaths (name → source
// path) into destDir. Each individual rename is atomic:
//
//	Phase 1 (stage): copy EVERY source into a private temp file inside destDir
//	  (same filesystem ⇒ the later rename is atomic). If ANY staging step fails
//	  — a missing/short source, a read/write/disk error — every temp file is
//	  removed and the ORIGINAL binaries are left completely untouched. No rename
//	  has happened yet, so a mid-staging failure can never leave a partial
//	  install.
//
//	Phase 2 (swap): rename each staged temp file onto its final name. Renames are
//	  atomic per-file on the same fs and the destDir was already proven writable
//	  by staging. A residual rename failure after earlier siblings were replaced
//	  can leave a partial install; the error is returned honestly for repair.
//
// destDir must exist and be writable. All sources should be pre-verified present
// by the caller (Update does this after checksum + extraction).
//
// Update refuses Windows before calling this function: Phase-2 os.Rename cannot
// replace a currently-running .exe, and swapping the other siblings first would
// leave a mixed-version install.
func InstallBinaries(destDir string, srcPaths map[string]string) error {
	staged, err := stageBinaries(destDir, srcPaths)
	if err != nil {
		return err
	}
	defer cleanupStagedBinaries(staged)
	return installStagedBinaries(staged)
}

// stageBinaries copies every source beside its final destination without
// changing any installed component. Update uses this separately so a bad or
// unreadable binary cannot be discovered only after the STT bundle changed.
func stageBinaries(destDir string, srcPaths map[string]string) (map[string]string, error) {
	if len(srcPaths) == 0 {
		return nil, fmt.Errorf("install: no binaries to install")
	}
	if err := dirWritable(destDir); err != nil {
		return nil, err
	}

	staged := map[string]string{} // finalPath → tmpPath

	// Phase 1 — stage all, or abort with originals untouched.
	for name, src := range srcPaths {
		final := filepath.Join(destDir, name)
		tmp, err := stageBinary(destDir, src)
		if err != nil {
			cleanupStagedBinaries(staged)
			return nil, fmt.Errorf("install: stage %s: %w", name, err)
		}
		staged[final] = tmp
	}
	return staged, nil
}

func cleanupStagedBinaries(staged map[string]string) {
	for _, tmp := range staged {
		_ = os.Remove(tmp)
	}
}

func installStagedBinaries(staged map[string]string) error {
	// Phase 2 — swap. destDir is proven writable and all temps are on its fs.
	var firstErr error
	for final, tmp := range staged {
		if err := os.Rename(tmp, final); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("install: rename into %s: %w", final, err)
			}
			_ = os.Remove(tmp)
		}
	}
	return firstErr
}

// InstallSTTBundle atomically replaces the Python STT bundle next to the C3
// binaries. The release archive is checksum-verified before this is called;
// these checks still refuse a malformed extracted layout or a symlinked install
// target that could redirect the copy outside the binary directory.
func InstallSTTBundle(destDir, srcDir string) error {
	return InstallSTTBundleFS(destDir, os.DirFS(srcDir))
}

// InstallSTTBundleFS is InstallSTTBundle for the runtime embedded in release
// builds, which repairs the binary-only layout of the v0.1.0-rc1 updater.
func InstallSTTBundleFS(destDir string, src fs.FS) error {
	_, err := sttBundle.install(destDir, src)
	return err
}

// InstallTTSBundleFS atomically replaces the Python TTS bundle. The user may
// have changed the files it replaces: that folder is kept, and previous is
// where ("" if there was none).
func InstallTTSBundleFS(destDir string, src fs.FS) (previous string, err error) {
	return ttsBundle.install(destDir, src)
}

var renameFn = os.Rename

func (b bundle) install(destDir string, src fs.FS) (previous string, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("install %s bundle: %w", b.name, err)
		}
	}()
	if err := b.validate(src); err != nil {
		return "", err
	}
	dest := filepath.Join(destDir, filepath.FromSlash(b.path))
	parent := filepath.Dir(dest)
	for _, dir := range []string{destDir, filepath.Dir(parent), parent} {
		if err := ensureRealDir(dir); err != nil {
			return "", err
		}
	}

	stage, err := os.MkdirTemp(parent, ".c3-stage-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(stage)
	staged := filepath.Join(stage, "bundle")
	if err := copyBundle(src, staged); err != nil {
		return "", err
	}

	backup := filepath.Join(parent, ".c3-"+filepath.Base(dest)+"-backup")
	if b.keepAs != "" {
		backup = filepath.Join(parent, b.keepAs)
	}
	old := dest
	info, err := os.Lstat(dest)
	switch {
	case os.IsNotExist(err):
		old = backup // left by an install that was cut short
	case err != nil:
		return "", err
	case !info.IsDir():
		return "", fmt.Errorf("destination %s is not a real directory", dest)
	}
	if err := copyUserProviders(filepath.Join(old, b.providers), filepath.Join(staged, b.providers)); err != nil {
		return "", fmt.Errorf("preserve custom providers: %w", err)
	}
	if old == backup {
		return "", renameFn(staged, dest)
	}

	// After an update with sudo the backup can belong to root. A folder that
	// can't be removed is moved aside, and a later update that can removes it.
	leftovers, _ := filepath.Glob(filepath.Join(parent, ".c3-stage-*-old"))
	for _, dir := range leftovers {
		_ = os.RemoveAll(dir)
	}
	if os.RemoveAll(backup) != nil {
		if err := renameFn(backup, stage+"-old"); err != nil {
			return "", err
		}
	}
	if err := renameFn(dest, backup); err != nil {
		return "", err
	}
	if err := renameFn(staged, dest); err != nil {
		if backErr := renameFn(backup, dest); backErr != nil {
			return "", fmt.Errorf("%w; the old files are in %s: %v", err, backup, backErr)
		}
		return "", err
	}
	if b.keepAs != "" {
		return backup, nil
	}
	_ = os.RemoveAll(backup)
	return "", nil
}

// refreshGrokPlugin renews the files of an installed Grok plugin one by one:
// the user's own files stay, and the folder is never missing.
func refreshGrokPlugin(destDir, srcDir string) error {
	dest := filepath.Join(destDir, grokPluginRelativePath)
	for _, dir := range []string{dest, srcDir} {
		if _, err := os.Lstat(dir); os.IsNotExist(err) {
			return nil
		}
	}
	if err := ensureRealDir(dest); err != nil {
		return err
	}
	stage, err := os.MkdirTemp(filepath.Dir(dest), ".c3-stage-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	if err := copyBundle(os.DirFS(srcDir), stage); err != nil {
		return err
	}
	return fs.WalkDir(os.DirFS(stage), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return ensureRealDir(filepath.Join(dest, name))
		}
		return os.Rename(filepath.Join(stage, name), filepath.Join(dest, name))
	})
}

// copyBundle copies the regular files of src and refuses anything else.
func copyBundle(src fs.FS, dest string) error {
	left := int64(maxBundleBytes)
	return fs.WalkDir(src, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		target := filepath.Join(dest, filepath.FromSlash(name))
		if entry.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		n, err := copyRegularFile(src, name, entry, target, left)
		left -= n
		return err
	})
}

// copyUserProviders carries the providers that the user added over to the new
// bundle. A name that the new bundle ships is the release's.
func copyUserProviders(oldDir, newDir string) error {
	old := os.DirFS(oldDir)
	entries, err := fs.ReadDir(old, ".")
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".py") {
			continue
		}
		target := filepath.Join(newDir, entry.Name())
		if _, err := os.Lstat(target); err == nil {
			continue
		} else if !os.IsNotExist(err) {
			return err
		}
		if _, err := copyRegularFile(old, entry.Name(), entry, target, maxBundleBytes); err != nil {
			return err
		}
	}
	return nil
}

func copyRegularFile(src fs.FS, name string, entry fs.DirEntry, target string, limit int64) (int64, error) {
	info, err := entry.Info()
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("refusing non-regular file %s", name)
	}
	in, err := src.Open(name)
	if err != nil {
		return 0, err
	}
	defer in.Close()
	// Embedded files are read-only; an installed one must stay writable.
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, info.Mode().Perm()|0o200)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, io.LimitReader(in, limit+1))
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	if err == nil && n > limit {
		err = fmt.Errorf("%s takes the bundle over %d bytes", name, int64(maxBundleBytes))
	}
	return n, err
}

func ensureRealDir(path string) error {
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return os.MkdirAll(path, 0o755)
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%s is not a real directory", path)
	}
	return nil
}

// ValidateSTTBundle verifies that dir contains the complete runnable release
// asset set. Callers use it before treating a discovered bundle as
// authoritative; a lone handler with a missing runner/provider is not usable.
func ValidateSTTBundle(dir string) error { return sttBundle.validate(os.DirFS(dir)) }

// ValidateTTSBundle verifies the complete runnable TTS release asset set.
func ValidateTTSBundle(dir string) error { return ttsBundle.validate(os.DirFS(dir)) }

func (b bundle) validate(src fs.FS) error {
	if src == nil {
		return errors.New("nil source filesystem")
	}
	for _, name := range b.required {
		info, err := fs.Stat(src, name)
		if err != nil {
			return fmt.Errorf("missing %s: %w", name, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", name)
		}
		if info.Size() == 0 {
			return fmt.Errorf("%s is empty", name)
		}
	}
	return nil
}

// stageBinary copies src into a fresh temp file in destDir with mode 0755,
// returning the temp file's path. Same-fs placement means InstallBinaries can
// atomically rename it into place.
func stageBinary(destDir, src string) (string, error) {
	in, err := os.Open(src)
	if err != nil {
		return "", err
	}
	defer in.Close()
	// Reject an empty source outright — an empty binary means a broken extraction
	// and must never be swapped in.
	if fi, err := in.Stat(); err != nil {
		return "", err
	} else if fi.Size() == 0 {
		return "", fmt.Errorf("source %s is empty", src)
	}

	tmp, err := os.CreateTemp(destDir, ".c3-update-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	if _, err := io.Copy(tmp, io.LimitReader(in, maxBinaryBytes+1)); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Chmod(0o755); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}

// dirWritable verifies destDir exists, is a directory, and accepts a temp file.
// Doing this up front turns a permission problem into a clean pre-swap error
// rather than a mid-install failure.
func dirWritable(destDir string) error {
	fi, err := os.Stat(destDir)
	if err != nil {
		return fmt.Errorf("install: dest dir %s: %w", destDir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("install: dest %s is not a directory", destDir)
	}
	probe, err := os.CreateTemp(destDir, ".c3-write-probe-*")
	if err != nil {
		return fmt.Errorf("install: dest dir %s not writable: %w", destDir, err)
	}
	name := probe.Name()
	_ = probe.Close()
	_ = os.Remove(name)
	return nil
}

// extractTarGz extracts a .tar.gz into destDir. It defends against path-traversal
// (an entry whose cleaned path escapes destDir is rejected) and only writes
// regular files and directories — symlinks/devices/etc. in the archive are
// skipped. Extracted files get mode 0755 (they are executables). Caps each file
// at maxBinaryBytes.
func extractTarGz(tarballPath, destDir string) error {
	f, err := os.Open(tarballPath)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("extract: gzip: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	cleanDest := filepath.Clean(destDir)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("extract: tar: %w", err)
		}
		// Reject path traversal: the joined+cleaned target must stay under destDir.
		target := filepath.Join(cleanDest, hdr.Name)
		if target != cleanDest && !strings.HasPrefix(target, cleanDest+string(os.PathSeparator)) {
			return fmt.Errorf("extract: entry %q escapes destination", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
			if err != nil {
				return err
			}
			n, err := io.Copy(out, io.LimitReader(tr, maxBinaryBytes+1))
			cerr := out.Close()
			if err != nil {
				return err
			}
			if cerr != nil {
				return cerr
			}
			if n > maxBinaryBytes {
				return fmt.Errorf("extract: %q exceeds %d-byte cap", hdr.Name, int64(maxBinaryBytes))
			}
		default:
			// Skip symlinks, hardlinks, devices, fifos — a binary release tarball
			// contains only dirs + regular files; anything else is unexpected.
			continue
		}
	}
}
