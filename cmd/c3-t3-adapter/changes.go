package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Andrometiq/c3/internal/c3types"
	"github.com/Andrometiq/c3/internal/ipc"
	"github.com/Andrometiq/c3/internal/t3"
)

type repoDiff struct{ RelativePath, Diff string }

// savedWithin is how long after a turn T3 can still be saving what it changed. Until then it refuses to tell.
const savedWithin = 5 * time.Second

// changes lists the files of the newest ended run with changes, among the last five, or returns one file's diff.
func (r *runner) changes(ctx context.Context, request ipc.T3Request) ([]ipc.T3Step, error) {
	m, err := r.member(request.ThreadID)
	if err != nil {
		return nil, err
	}
	ended := func(run t3.Run) bool {
		return run.Ordinal > 0 && slices.Contains([]string{"completed", "interrupted", "cancelled"}, run.Status)
	}
	var runs []t3.Run
	var wantPath string
	m.locked(func() {
		chat := m.readerAt(request.Chat)
		if chat == nil {
			err = errNotShown
		} else if runID, path, ok := strings.Cut(request.Item, "\n"); request.Item != "" {
			if run := m.runs[runID]; !ok || path == "" || !ended(run) || !m.isFor(chat, runID) {
				err = errors.New("T3 doesn't have this change any more")
			} else {
				runs, wantPath = []t3.Run{run}, path
			}
		} else {
			for _, run := range m.runs {
				if ended(run) && m.isFor(chat, run.ID) {
					runs = append(runs, run)
				}
			}
			slices.SortFunc(runs, func(a, b t3.Run) int { return cmp.Or(cmp.Compare(b.Ordinal, a.Ordinal), cmp.Compare(b.ID, a.ID)) })
			runs = runs[:min(len(runs), 5)]
		}
	})
	if err != nil || len(runs) == 0 {
		return nil, err
	}
	stepOf := func(run t3.Run, f diffFile, path, out string) ipc.T3Step {
		words := ""
		if f.additions > 0 || f.deletions > 0 {
			words = fmt.Sprintf("+%d −%d", f.additions, f.deletions)
		}
		return ipc.T3Step{Step: c3types.Step{ID: run.ID + "\n" + path, Kind: ipc.T3IsFile, Object: path, Words: words}, Ended: cmp.Or(at(run.CompletedAt), at(run.StartedAt)), Output: out}
	}
	refused := 0
	for _, run := range runs {
		var got struct {
			Diff         string
			Repositories []repoDiff
		}
		for {
			err = r.server.Call(ctx, "orchestration.getTurnDiff", map[string]any{"threadId": m.id, "fromTurnCount": run.Ordinal - 1, "toTurnCount": run.Ordinal}, &got)
			if !errors.As(err, new(*t3.CallError)) || time.Since(at(run.CompletedAt)) > savedWithin || ctx.Err() != nil {
				break
			}
			time.Sleep(savedWithin / 20)
		}
		if errors.As(err, new(*t3.CallError)) {
			refused++
			continue
		} else if err != nil {
			return nil, err
		}
		files, truncated := []diffFile(nil), false
		for _, part := range append([]repoDiff{{Diff: got.Diff}}, got.Repositories...) {
			truncated = truncated || strings.HasSuffix(strings.TrimSpace(part.Diff), "[truncated]")
			files = append(files, splitDiff(part.Diff, strings.Trim(part.RelativePath, "/"))...)
		}
		if request.Item == "" {
			if len(files) == 0 {
				continue
			}
			files = files[:min(len(files), ipc.T3MostFiles)]
			told := make([]ipc.T3Step, len(files))
			for i, f := range files {
				told[i] = stepOf(run, f, f.path, "")
			}
			return told, nil
		}
		if atFile := slices.IndexFunc(files, func(f diffFile) bool { return f.path == wantPath }); atFile < 0 && truncated {
			return nil, errors.New("T3 cut the diff short before this file")
		} else if atFile < 0 {
			return nil, errors.New("T3 doesn't have the diff for this file")
		} else {
			found := files[atFile]
			return []ipc.T3Step{stepOf(run, found, wantPath, strings.ToValidUTF8(found.text[:min(len(found.text), toldOfStep)], ""))}, nil
		}
	}
	if refused == len(runs) {
		return nil, errors.New("T3 has no record of the changes")
	}
	return nil, nil
}

type diffFile struct {
	path, oldPath, text  string
	additions, deletions int
}

func splitDiff(diff, rel string) (files []diffFile) {
	for i, section := range strings.Split(diff, "\ndiff --git ") {
		if i > 0 {
			section = "diff --git " + section
		} else if !strings.HasPrefix(section, "diff --git ") {
			continue
		}
		f, inHunk := diffFile{text: section}, false
		for line := range strings.SplitSeq(section, "\n") {
			line = strings.TrimSuffix(line, "\r")
			switch {
			case strings.HasPrefix(line, "@@ "):
				inHunk = true
			case inHunk && strings.HasPrefix(line, "+"):
				f.additions++
			case inHunk && strings.HasPrefix(line, "-"):
				f.deletions++
			case inHunk:
			case strings.HasPrefix(line, "rename from "):
				f.oldPath = unquoteGit(line[12:], "")
			case strings.HasPrefix(line, "rename to "):
				f.path = unquoteGit(line[10:], "")
			case strings.HasPrefix(line, "--- ") && line != "--- /dev/null":
				f.oldPath = cmp.Or(f.oldPath, unquoteGit(line[4:], "a/"))
			case strings.HasPrefix(line, "+++ ") && line != "+++ /dev/null":
				f.path = cmp.Or(f.path, unquoteGit(line[4:], "b/"))
			}
		}
		if f.path == "" {
			first, _, _ := strings.Cut(strings.TrimPrefix(section, "diff --git "), "\n")
			header := strings.TrimSuffix(first, "\r")
			if n := len(header); n%2 == 1 && header[n/2] == ' ' {
				if a, b := unquoteGit(header[:n/2], ""), unquoteGit(header[n/2+1:], ""); strings.HasPrefix(a, "a/") && strings.HasPrefix(b, "b/") && a[2:] == b[2:] {
					f.path = a[2:]
				}
			}
			if _, right, _ := strings.Cut(header, " b/"); f.path == "" {
				f.path = cmp.Or(f.oldPath, unquoteGit(right, ""))
			}
		}
		if f.path == "" || !inHunk && strings.HasSuffix(section, "\n\n[truncated]") {
			continue // cut inside its header, so its name can be half of one
		}
		if rel != "" {
			f.path = rel + "/" + f.path
		}
		files = append(files, f)
	}
	return files
}

func unquoteGit(raw, prefix string) string {
	if strings.HasPrefix(raw, `"`) {
		if s, err := strconv.Unquote(raw); err == nil {
			return strings.TrimPrefix(s, prefix)
		}
	}
	return strings.TrimPrefix(strings.TrimRight(raw, "\t"), prefix)
}
