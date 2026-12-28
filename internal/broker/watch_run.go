package broker

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Andrometiq/c3/internal/hostid"
)

const (
	taskEvery     = time.Minute    // the shortest wait between two runs, and the usual one
	taskDay       = 24 * time.Hour // the longest wait, and the longest run
	taskLimit     = 1000           // characters of a command
	mostTasks     = 5              // that run at a time
	mostFailures  = 3              // in a row pause a watch
	mostCards     = 3              // of commands that wait for the owner at a time
	mostAsked     = 10             // cards that the agents of a chat can ask for in an hour
	taskPrints    = 1 << 20        // bytes; more is a command that prints for ever
	taskKeeps     = 16 << 10       // bytes of what it printed, for the agent
	taskShows     = 1000           // characters of it, for the chat
	taskFileLimit = 256 << 20      // bytes: C3 reads such a file before and after each run
	taskLookLimit = 10 * time.Second
	taskPipeLimit = 2 * time.Second // for what a command left behind and still holds its output

	taskMark = "C3_WATCH=" // in the environment of a run, and of what it starts

	taskWayOut = "Put the command into a script of its own, executable and beginning with #!, and name only the script"
)

// watchTask is the command of a watch. It runs only as the owner's tap on its card allowed it, and only while the files it
// names are as they were then.
type watchTask struct {
	Text      string        `json:"text"`
	Words     []string      `json:"words"` // what runs: the full path of the program, and its words
	Folder    string        `json:"folder"`
	Every     time.Duration `json:"every"` // from the end of a run to the next
	Asker     string        `json:"asker"` // for the card
	IsPrivate bool          `json:"private,omitempty"`
	isAgents  bool          // an agent asks for it

	IsAllowed bool       `json:"allowed,omitempty"`
	Files     []taskFile `json:"files,omitempty"`     // as they are on the card
	Why       string     `json:"why,omitempty"`       // C3 asks again
	CardID    int64      `json:"card_id,omitempty"`   // the message, until it is answered
	CardChat  RouteKey   `json:"card_chat,omitzero"`  // where it is
	CardText  string     `json:"card_text,omitempty"` // to write the answer below it
	Print     string     `json:"print,omitempty"`     // stands in its buttons too

	Next     time.Time `json:"next,omitzero"`
	Failures int       `json:"failures,omitempty"`

	HasLeft bool `json:"left,omitempty"` // the user heard that a program ran on after the command

	Process taskProcess `json:"process,omitzero"` // the last one
}

// taskProcess is a process that no later one can pass for.
type taskProcess struct {
	PID     int    `json:"pid,omitempty"`
	Started int64  `json:"started,omitempty"`
	Boot    string `json:"boot,omitempty"` // the start of the computer; Linux only, like Started
}

func processOf(pid int) taskProcess {
	started, _ := hostid.ProcStartTime(pid)
	boot, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return taskProcess{pid, started, strings.TrimSpace(string(boot))}
}

func (process taskProcess) isRunning() bool {
	return process.PID > 1 && process.Started > 0 && process == processOf(process.PID)
}

// taskFile is a file that a command names and that the user can change.
type taskFile struct {
	Path string `json:"path"`
	Real string `json:"real"` // where its links lead
	Sum  string `json:"sum"`

	isCode bool   // a program or a script, and no file that the command only reads or writes
	text   string // of a short script, for the card
	first  string // the first line of a script
	stamp  [4]int64
}

func (watch *watch) isTask() bool { return watch.Task.Text != "" }

var (
	errTaskFlood = errors.New("it printed more than 1 MB and was ended")
	errTaskDay   = errors.New("it still ran after 24 hours and was ended")
	errTaskOver  = errors.New("the watch was stopped")
	errC3Ends    = errors.New("C3 ends")

	errTaskGuests = errors.New("guests can write in its chat, and C3 runs no command for such a chat")
)

// afterStart looks at the commands once after C3 started, under mu. It ends one that ran on because C3 was killed. An allowed
// command needs no new tap, not even after a restart of the computer.
func (w *watches) afterStart() {
	for _, watch := range w.file.Watches {
		task := &watch.Task
		if task.Process.isRunning() {
			log.Printf("watch %d: its command was still running after C3's end: %v", watch.ID, killGroup(task.Process.PID))
		}
	}
}

// canRun: a command is allowed and due, under mu. A next run that is too far away was set before the clock was set back.
func (w *watches) canRun(watch *watch, now time.Time) bool {
	task := &watch.Task
	return task.IsAllowed && !watch.IsPaused && w.running[watch.ID] == nil && (watch.IsRepeated || !watch.IsUntold) &&
		(!now.Before(task.Next) || task.Next.Sub(now) > task.Every)
}

// startTasks starts the commands that are due, under mu.
func (b *Broker) startTasks(now time.Time) {
	w := b.watches
	for _, watch := range w.file.Watches {
		if len(w.running) >= mostTasks || w.isEnding {
			return
		}
		if w.canRun(watch, now) {
			ctx, stop := context.WithCancelCause(b.ctx)
			w.running[watch.ID] = stop
			watch.Task.Next, w.isDirty = now.Add(watch.Task.Every), true
			copied := *watch
			w.runs.Go(func() { b.runTask(ctx, stop, copied) })
		}
	}
}

// endTasks ends the commands that run, at the end of C3. The next start begins them again.
func (w *watches) endTasks() {
	w.mu.Lock()
	w.isEnding = true
	for _, stop := range w.running {
		stop(errC3Ends)
	}
	w.mu.Unlock()
	over := make(chan struct{})
	go func() { w.runs.Wait(); close(over) }()
	select {
	case <-over:
	case <-time.After(2 * taskPipeLimit): // one still looks at files that don't answer
	}
}

// runTask runs a command and writes down what came of it.
func (b *Broker) runTask(ctx context.Context, stop context.CancelCauseFunc, asked watch) {
	defer recoverGoroutine("a watch's command")
	w := b.watches
	var record func(*watch)
	defer func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.running, asked.ID)
		if found := w.find(asked.ID); found != nil {
			found.Task.Next, w.isDirty = w.now().Add(asked.Task.Every), true
			if record != nil {
				record(found)
			} else if context.Cause(ctx) == errC3Ends {
				found.Task.Next = time.Time{}
			}
			_ = w.save()
		}
		stop(errTaskOver)
		w.nudge()
	}()
	var files []taskFile
	if files, record = b.compareFiles(asked, asked.Task.Files, false); record == nil {
		record = b.runOnce(ctx, stop, asked, files)
	}
}

// compareFiles says what to write down if a command's files aren't as they were then, or if guests came to its chat. During a
// run it counts as well that a file was exchanged and put back.
func (b *Broker) compareFiles(asked watch, then []taskFile, isDuringRun bool) (now []taskFile, record func(*watch)) {
	now, _, err := asked.Task.look()
	if b.isGuestChat(asked.Chat) {
		err = errTaskGuests
	}
	if err != nil {
		return nil, func(watch *watch) { watch.failed(b.watches.now(), "can't run: "+err.Error(), "") }
	}
	if changes := changedFiles(then, now, isDuringRun); changes != "" {
		return nil, func(watch *watch) { watch.askAgain(changes) }
	}
	return now, nil
}

// runOnce runs a command without a shell, so that nothing in its words has a meaning that C3 would have to guess. It compares
// the files again after the run, since a shell reads its script while it runs. That doesn't stop a change in between, but
// nobody is told what it printed.
func (b *Broker) runOnce(ctx context.Context, stop context.CancelCauseFunc, asked watch, files []taskFile) (record func(*watch)) {
	w, output, mark := b.watches, &taskOutput{stop: stop}, taskMark+rand.Text()
	cmd := exec.Command(asked.Task.Words[0], asked.Task.Words[1:]...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr, cmd.WaitDelay = asked.Task.Folder, append(taskEnv(), mark), output, output, taskPipeLimit
	ownGroup(cmd)
	if ctx.Err() != nil { // stopped while C3 looked at the files
		return nil
	}
	what, group := "", 0
	if err := cmd.Start(); err != nil {
		what = "it couldn't start: " + withoutPath(err).Error()
	} else {
		process := processOf(cmd.Process.Pid)
		group = process.PID
		_, _, _ = w.change(asked.ID, isAnyWatch, func(found *watch) { found.Task.Process = process })
		day := time.AfterFunc(w.taskDay, func() { stop(errTaskDay) })
		ended := make(chan struct{})
		go func() { waitForEnd(group); close(ended) }()
		select {
		case <-ended:
		case <-ctx.Done():
		}
		_ = killGroup(group) // with what it left behind; nothing else can have its number before Wait
		_ = cmd.Wait()
		day.Stop()
		if !cmd.ProcessState.Success() {
			what = strings.Replace(cmd.ProcessState.String(), "exit status", "exit code", 1)
		}
	}
	cause, printed := context.Cause(ctx), strings.TrimSpace(string(output.data))
	log.Printf("watch %d: its command ended: %s, %d bytes, %v", asked.ID, cmp.Or(what, "exit code 0"), len(output.data), cause)
	if left := leftBehind(mark, group); left != 0 && cause != errC3Ends && (cause != nil || !asked.Task.HasLeft) { // once, unless somebody stops it
		_, _, _ = w.change(asked.ID, isAnyWatch, func(found *watch) { found.Task.HasLeft = true })
		text := fmt.Sprintf("⚠️ Watch %d: its command has ended, but a program that it started had left it and still runs (process %d).", asked.ID, left)
		log.Printf("watch %d: process %d escaped its command, told: %v", asked.ID, left, b.tellWatch(asked.Chat, text, nil))
	}
	if cause != nil && cause != errTaskFlood && cause != errTaskDay {
		return nil
	}
	if _, record := b.compareFiles(asked, files, true); record != nil {
		return record
	}
	hasPrinted, hasFailed := printed != "", cause == nil && what != ""
	if refuseKeys(string(output.data)) != nil {
		printed = "(C3 doesn't show it: it holds one of C3's own keys.)"
	}
	printed = strings.ToValidUTF8(printed[:min(len(printed), taskKeeps)], "")
	if cause != nil {
		what = cause.Error()
	}
	return func(watch *watch) {
		failures := &watch.Task.Failures
		if *failures++; !hasFailed {
			*failures = 0
		}
		switch {
		case cause == errTaskFlood:
			watch.failed(w.now(), what, printed)
		case *failures >= mostFailures:
			watch.failed(w.now(), fmt.Sprintf("failed %d times in a row, the last time: %s", *failures, what), printed)
		case !hasFailed && hasPrinted:
			watch.happened(w.now(), cmp.Or(what, "exit code 0"))
			watch.Event.Output = printed
		}
	}
}

// failed pauses a watch until somebody says that it may go on.
func (watch *watch) failed(now time.Time, what, printed string) {
	watch.happened(now, what)
	watch.Event.Output, watch.Event.IsTrouble, watch.IsPaused = printed, true, true
}

// askAgain takes back the owner's tap. The loop then posts a new card.
func (watch *watch) askAgain(why string) {
	watch.Task.IsAllowed, watch.Task.Why, watch.IsUnshown = false, why, true
}

// taskOutput keeps what a command prints. exec has one goroutine write there, as stdout and stderr are the same.
type taskOutput struct {
	data []byte
	stop context.CancelCauseFunc
}

func (o *taskOutput) Write(data []byte) (int, error) {
	o.data = append(o.data, data[:min(len(data), taskPrints-len(o.data))]...)
	if len(o.data) >= taskPrints {
		o.stop(errTaskFlood)
	}
	return len(data), nil
}

// taskEnv is all that a command gets: C3's own environment can hold keys.
func taskEnv() []string {
	env := []string{"PATH=" + strings.Join(programFolders(), string(filepath.ListSeparator))}
	for _, name := range []string{"HOME", "USER", "LANG", "XDG_RUNTIME_DIR"} {
		if value := os.Getenv(name); value != "" {
			env = append(env, name+"="+value)
		}
	}
	return env
}

// programFolders are those of PATH, without the ones that depend on where a program runs.
func programFolders() []string {
	return slices.DeleteFunc(filepath.SplitList(os.Getenv("PATH")), func(folder string) bool { return !filepath.IsAbs(folder) })
}

// findProgram has the path of a program, or nothing.
func (task watchTask) findProgram(name string) string {
	paths := []string{task.pathOf(name)}
	if !strings.Contains(name, "/") {
		paths = paths[:0]
		for _, folder := range programFolders() {
			paths = append(paths, folder+"/"+name)
		}
	}
	for _, path := range paths {
		if _, err := exec.LookPath(path); err == nil { // the user can run it
			return path
		}
	}
	return ""
}

// pathOf is a path as the system takes it from the command's folder. It isn't cleaned: "link/.." isn't where the link is.
func (task watchTask) pathOf(word string) string {
	if filepath.IsAbs(word) {
		return word
	}
	return task.Folder + "/" + strings.TrimPrefix(word, "./")
}

var (
	pathStart = regexp.MustCompile(`^\.{0,2}/`)
	shells    = regexp.MustCompile(`^(|ba|rba|da|a|z|k|mk|ok|ya|c|tc|fi|pw)sh[\d.-]*$`)
	starters  = regexp.MustCompile(`^g?(env|timeout|nice|nohup|setsid|stdbuf|xargs|ionice|chrt|time|sudo|doas|su|busybox|toybox)$`)
)

// startsAnother refuses the common programs that take what they run from the words: which file that is, C3 could only guess.
// A shell may have a script, which has to be there: else bash looks for it in PATH.
func (task watchTask) startsAnother() error {
	for _, path := range []string{task.Words[0], realPlace(task.Words[0])} {
		name := filepath.Base(path)
		if starters.MatchString(name) {
			return fmt.Errorf("%s starts another program, and C3 can't tell which file that is. %s", name, taskWayOut)
		}
		if !shells.MatchString(name) {
			continue
		}
		script := append(task.Words[1:len(task.Words):len(task.Words)], "")[0]
		if info, err := os.Stat(task.pathOf(script)); err != nil || info.IsDir() || strings.ContainsRune("-+", rune(script[0])) {
			return fmt.Errorf("%s is a shell, so the first word after it has to be a file that is there. %s", name, taskWayOut)
		}
	}
	return nil
}

// splitCommand parts a command at its blanks; quotes keep them. Nothing else has a meaning, so what a shell would read in
// another way is refused.
func splitCommand(text string) (words []string, err error) {
	var word []rune
	var quote rune
	isWord := false
	for _, r := range text + " " {
		switch {
		case quote != 0 && r == quote:
			quote = 0
		case quote == 0 && (r == '\'' || r == '"'):
			quote, isWord = r, true
		case quote != 0 || r != ' ':
			word, isWord = append(word, r), true
		case isWord:
			words, word, isWord = append(words, string(word)), nil, false
		}
	}
	if quote != 0 {
		return nil, errors.New("a quote in the command isn't closed")
	}
	home, _ := os.UserHomeDir()
	for i, word := range words {
		word, isHome := strings.CutPrefix(word, "~/")
		if isHome {
			words[i] = home + "/" + word
		}
		for _, r := range word {
			if unicode.IsControl(r) || strings.ContainsRune(";|&<>()$`\\*?[]{}~#!'\"", r) {
				return nil, fmt.Errorf("C3 runs one program with plain words and without a shell, so there can't be a %q. %s", r, taskWayOut)
			}
		}
	}
	return words, nil
}

// look finds the files that a command names and that the user can change, and the names of files that aren't there.
func (task watchTask) look() (files []taskFile, missing []string, err error) {
	done := make(chan func() ([]taskFile, []string, error), 1)
	go func() { // a network folder can hang for ever
		files, missing, err := task.lookNow()
		done <- func() ([]taskFile, []string, error) { return files, missing, err }
	}()
	select {
	case found := <-done:
		return found()
	case <-time.After(taskLookLimit):
		return nil, nil, errors.New("its folder or files don't answer")
	}
}

// lookNow errs on the side of too many: every word counts and every part of one, also if it is only read or no file until later.
func (task watchTask) lookNow() (files []taskFile, missing []string, err error) {
	if real, err := filepath.EvalSymlinks(task.Folder); err != nil || real != task.Folder {
		return nil, nil, errors.New("its folder is gone or leads elsewhere")
	}
	if err := task.startsAnother(); err != nil {
		return nil, nil, err
	}
	words := slices.Clone(task.Words)
	for i := 0; i < len(words); i++ {
		word := words[i]
		_, value, _ := strings.Cut(word, "=")
		parts := append([]string{word, value}, strings.FieldsFunc(word, func(r rune) bool { return strings.ContainsRune(" =,:@", r) })...)
		for i := range word { // -f./x and @x have a path at their end
			if strings.ContainsRune("-@+%", rune(word[0])) || i > 0 && !strings.ContainsRune("./", rune(word[i-1])) && pathStart.MatchString(word[i:]) {
				parts = append(parts, word[i:])
			}
		}
		isThere := strings.Contains(word, "://") || !strings.Contains(word, "/")
		ofWord := len(files)
		for _, part := range slices.Compact(parts) {
			path := task.pathOf(part)
			if slices.ContainsFunc(files[ofWord:], func(taken taskFile) bool { return taken.Path == path }) {
				continue // already hashed in this word
			}
			file, isFound, err := readTaskFile(path)
			if err != nil {
				return nil, nil, fmt.Errorf("%s %w", permCut(permLine(path)), err)
			}
			if isThere = isThere || isFound && part != "" && part != "/"; file == nil {
				continue
			}
			if slices.ContainsFunc(files[ofWord:], func(taken taskFile) bool {
				return taken.Real == file.Real && strings.HasSuffix(taken.Path, file.Path)
			}) {
				continue // /var/x inside /private/var/x
			}
			if files = append(files, *file); i < len(task.Words) {
				starts, err := task.interpreters(file.first)
				if err != nil {
					return nil, nil, fmt.Errorf("%s %w", permCut(permLine(path)), err)
				}
				words = append(words, starts...)
			}
		}
		if !isThere {
			missing = append(missing, word)
		}
	}
	slices.SortFunc(files, func(a, b taskFile) int { return strings.Compare(a.Path, b.Path) })
	files = slices.CompactFunc(files, func(a, b taskFile) bool { return a.Path == b.Path })
	return files, missing, nil
}

// interpreters are what the first line of a script starts: a program, and the one that env then looks for.
func (task watchTask) interpreters(first string) ([]string, error) {
	words := strings.Fields(strings.TrimPrefix(first, "#!"))
	if len(words) == 0 || filepath.Base(words[0]) != "env" {
		return words[:min(1, len(words))], nil
	}
	for _, word := range words[1:] {
		word = strings.TrimPrefix(word, "-S")
		if strings.HasPrefix(word, "-") { // its value would look like the program
			return nil, errors.New("begins with an env that has an option other than -S, so C3 can't tell which program it starts")
		}
		if word != "" && !strings.Contains(word, "=") {
			return []string{words[0], task.findProgram(word)}, nil
		}
	}
	return words[:1], nil
}

// readTaskFile looks at what the system finds at a path. It returns no file for a folder and for what only the system can
// change: where the user can write to neither the file nor any folder on the way to it.
func readTaskFile(path string) (read *taskFile, isFound bool, err error) {
	if slices.ContainsFunc(strings.Split(path, "/"), func(name string) bool { return len(name) > 255 }) { // no file has such a name
		return nil, false, nil
	}
	canChange := false
	read = &taskFile{Path: path, stamp: stampOf(path)}
	if read.Real = walkPlace(path, func(folder string) { canChange = canChange || isWritable(folder) }); read.Real == "" || strings.ContainsFunc(read.Real, unicode.IsControl) {
		return nil, false, errors.New("leads to where C3 can't follow")
	}
	info, err := os.Stat(path)
	switch {
	case err != nil:
		return nil, false, nil
	case info.IsDir() || info.Mode()&fs.ModeDevice != 0 && filepath.Dir(read.Real) == "/dev":
		return nil, true, nil
	case !info.Mode().IsRegular():
		return nil, false, errors.New("is neither a file nor a folder. " + taskWayOut)
	case !canChange && !isWritable(read.Real):
		return nil, true, nil
	case info.Size() > taskFileLimit:
		return nil, false, errors.New("is larger than 256 MB. " + taskWayOut)
	}
	var start strings.Builder
	hash := sha256.New()
	file, err := os.Open(path)
	if err == nil {
		defer file.Close()
		_, err = io.Copy(io.MultiWriter(hash, &start), io.LimitReader(file, taskKeeps+1))
	}
	if err == nil {
		_, err = io.Copy(hash, io.LimitReader(file, taskFileLimit))
	}
	if err != nil {
		return nil, false, fmt.Errorf("can't be read: %w", withoutPath(err))
	}
	isScript := strings.HasPrefix(start.String(), "#!")
	read.Sum, read.isCode = fmt.Sprintf("%x", hash.Sum(nil)), isScript || info.Mode()&0o111 != 0
	if isScript { // anything else could be a private key
		read.first, _, _ = strings.Cut(start.String(), "\n")
		if start.Len() <= taskKeeps && utf8.ValidString(start.String()) {
			read.text = start.String()
		}
	}
	return read, true, nil
}

// changedFiles says what is different, or nothing.
func changedFiles(then, now []taskFile, isDuringRun bool) string {
	var changes []string
	for _, file := range slices.Concat(then, now) {
		isIt := func(other taskFile) bool { return other.Path == file.Path }
		was, is, what := slices.IndexFunc(then, isIt), slices.IndexFunc(now, isIt), " changed"
		if was < 0 {
			what = " is new"
		} else if is < 0 {
			what = " is gone"
		} else if then[was].Real == now[is].Real && then[was].Sum == now[is].Sum && (!isDuringRun || then[was].stamp == now[is].stamp) {
			continue
		} else if isDuringRun {
			what = " changed during the run"
		}
		if change := permCut(permLine(file.Path)) + what; !slices.Contains(changes, change) {
			changes = append(changes, change)
		}
	}
	return strings.Join(changes, ", ")
}
