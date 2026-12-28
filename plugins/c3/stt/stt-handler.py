#!/usr/bin/env python3
"""Voice STT handler for C3.

Called by the Go-side STT plugin (internal/plugin/builtins/stt/stt.go) for
every incoming voice message:

    argv:  python3 stt-handler.py <chat_id> <reply_msg_id> <file_id> [<message_thread_id>]
    env:   C3_STT_LOCAL_FILE=<path>

The broker fetches remote audio itself (or copies channel-retained local audio)
into an attempt-owned file passed via C3_STT_LOCAL_FILE. The positional argv
layout is kept so older and newer brokers and handlers interoperate.

On success: prints the transcript to stdout (the Go broker/channel renders the
readback echo). On POSIX, gives stt.py a copy of stderr via C3_STT_STATUS_FD so
"[stt-engine] <service> | <model>" lines stream live while stt.py's own stderr
stays captured.
On failure: prints nothing and exits non-zero (the Go shim returns an
[STT FAILED] marker and the broker notifies the sender).
"""
import sys
import os
import time
import importlib.util
import logging
import secrets
import shutil
import stat

# ── Config ────────────────────────────────────────────────────────────────────

_HERE      = os.path.dirname(os.path.realpath(__file__))
STT_PKG    = os.path.join(_HERE, 'stt-pkg', 'stt.py')
ENV_FILE   = os.environ.get('STT_ENV_FILE',  os.path.expanduser('~/.claude/stt.env'))
INBOX_DIR  = os.environ.get('STT_INBOX_DIR', os.path.expanduser('~/.claude/channels/telegram/inbox'))
LOG_FILE   = os.environ.get('STT_LOG_FILE',  os.path.expanduser('~/.claude/channels/telegram/stt-handler.log'))

# On a fresh install ~/.claude/channels/telegram/
# doesn't exist, and logging.basicConfig(filename=...) does NOT create
# parent dirs — import would FileNotFoundError before any provider code
# ran, and the broker only surfaced "[STT FAILED: error]" (byte-identical
# with or without an API key, undiagnosable). Belt-and-suspenders: mkdir
# both parents up front, then try basicConfig with a stderr fallback so
# a read-only / no-perms FS still gets logs into broker.log (the broker
# captures stderr).
_LOG_DIR = os.path.dirname(LOG_FILE)
if _LOG_DIR:
    os.makedirs(_LOG_DIR, exist_ok=True)
os.makedirs(INBOX_DIR, exist_ok=True)

def _one_line(text):
    """Collapse text onto a single line so it can never start a new one.

    Anything reaching stderr may carry server- or provider-controlled bytes;
    a bare newline in it would let that text begin a line of its own."""
    return str(text).replace('\\', '\\\\').replace('\r', '\\r').replace('\n', '\\n')


class _SingleLineFormatter(logging.Formatter):
    """A Formatter whose every record occupies exactly one line."""

    def format(self, record):
        return _one_line(super().format(record))


LOG_MAX_BYTES = 1 << 20


def _prepare_log(path):
    """Make the log the owner's alone, also one that is there already, and start a
    new one when it is full. The full one is kept once, as '<name>.1'."""
    path = os.path.realpath(path)
    if os.path.isfile(path):
        os.chmod(path, 0o600)
        if os.path.getsize(path) > LOG_MAX_BYTES:
            mine = f'{path}.{os.getpid()}'
            try:
                os.replace(path, mine)
                # Another handler may have been faster: then this is its new log.
                os.replace(mine, path + '.1' if os.path.getsize(mine) > LOG_MAX_BYTES else path)
            except OSError:
                pass  # on Windows, while another handler has it open: next time
    os.close(os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600))


_LOG_FORMAT  = '%(asctime)s %(levelname)s %(message)s'
_LOG_DATEFMT = '%Y-%m-%d %H:%M:%S'
try:
    _prepare_log(LOG_FILE)
    logging.basicConfig(
        filename=LOG_FILE,
        level=logging.DEBUG,
        format=_LOG_FORMAT,
        datefmt=_LOG_DATEFMT,
    )
except Exception:
    # File handler couldn't be opened (read-only FS, perms, race, etc.).
    # Fall back to stderr — the broker pipes our stderr into broker.log,
    # so logs still land somewhere the operator can find.
    _stderr_handler = logging.StreamHandler(sys.stderr)
    _stderr_handler.setFormatter(_SingleLineFormatter(
        '[stt-handler] ' + _LOG_FORMAT, datefmt=_LOG_DATEFMT))
    logging.basicConfig(level=logging.DEBUG, handlers=[_stderr_handler])

# ── Load API keys ─────────────────────────────────────────────────────────────

def load_env(path):
    env = {}
    try:
        with open(os.path.realpath(path)) as f:
            for line in f:
                line = line.strip()
                m = line.split('=', 1)
                if len(m) == 2 and m[0].isidentifier():
                    val = m[1].strip()
                    if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
                        val = val[1:-1]
                    env[m[0]] = val
    except Exception:
        pass
    return env

# ── Local audio copy ──────────────────────────────────────────────────────────

def copy_local_file(source_path, dest_path):
    """Atomically copy channel-owned local audio into the STT inbox."""
    os.makedirs(os.path.dirname(dest_path), mode=0o700, exist_ok=True)
    tmp_path = f'{dest_path}.{os.getpid()}-{secrets.token_hex(8)}.part'
    source_fd = -1
    try:
        no_follow = getattr(os, 'O_NOFOLLOW', 0)
        if no_follow == 0 and os.path.islink(source_path):
            raise OSError('local audio must not be a symlink')
        flags = os.O_RDONLY | no_follow | getattr(os, 'O_BINARY', 0)
        source_fd = os.open(source_path, flags)
        if not stat.S_ISREG(os.fstat(source_fd).st_mode):
            raise OSError('local audio is not a regular file')
        with os.fdopen(source_fd, 'rb') as source:
            source_fd = -1
            with open(tmp_path, 'wb') as dest:
                shutil.copyfileobj(source, dest)
        os.replace(tmp_path, dest_path)
    finally:
        if source_fd >= 0:
            os.close(source_fd)
        try:
            os.remove(tmp_path)
        except OSError:
            pass

# ── STT ───────────────────────────────────────────────────────────────────────

def _stderr_snippet(raw, limit=800):
    """Best-effort printable snippet of a subprocess's captured stderr, which
    may be None or — depending on Python version / text mode — bytes even when
    text=True was requested. Guard both so logging the reason never itself
    raises (I-2)."""
    if raw is None:
        return ''
    if isinstance(raw, bytes):
        raw = raw.decode('utf-8', 'replace')
    return raw.strip()[:limit]


def run_stt(audio_path, extra_env, timeout=270):
    """Dynamically load stt.py and run it. Returns transcript or None.

    timeout: subprocess budget in seconds. main() passes a value reduced by the
    time the download already consumed so download + transcribe stays under the
    broker's 300s SIGKILL (stt-pipeline-5)."""
    spec = importlib.util.spec_from_file_location('stt', STT_PKG)
    # We call the providers directly rather than spawning a subprocess,
    # so we need to inject keys into the environment first.
    for k, v in extra_env.items():
        os.environ.setdefault(k, v)

    # Use stt.py's own chain logic via its main internals
    import subprocess
    env = {**os.environ, **extra_env}
    # Tell the provider chain how much wall-clock it has so the Sarvam batch wait
    # can size itself to return gracefully BEFORE this subprocess.run timeout
    # SIGKILLs it (the provider caps wait at min(240, budget-15)). main() shrinks
    # `timeout` by the elapsed download time so a slow download can't push the
    # total past the broker's Go-side 300s context (the true backstop).
    env["C3_STT_BUDGET_SECONDS"] = str(timeout)
    env.pop("C3_STT_STATUS_FD", None)
    status_fd = None
    run_kwargs = dict(capture_output=True, text=True, env=env, timeout=timeout)
    if os.name != "nt":
        try:
            status_fd = os.dup(sys.stderr.fileno())
        except Exception:
            try:
                status_fd = os.dup(2)
            except OSError:
                status_fd = None
    if status_fd is not None:
        env["C3_STT_STATUS_FD"] = str(status_fd)
        run_kwargs["pass_fds"] = (status_fd,)
    # I-2: never let a TimeoutExpired (or any other subprocess failure) escape as
    # a bare traceback — that would bypass main()'s human "could not transcribe"
    # notice and the clean-exit path. Return None on any failure so the caller's
    # existing `if not transcript:` branch fires uniformly.
    try:
        result = subprocess.run(
            [sys.executable, STT_PKG, audio_path],
            **run_kwargs
        )
    except subprocess.TimeoutExpired as e:
        snippet = _stderr_snippet(getattr(e, 'stderr', None))
        logging.error(f'STT subprocess timed out after {timeout}s'
                      + (f'; partial stderr: {snippet}' if snippet else ''))
        return None
    except Exception as e:
        logging.error(f'STT subprocess failed to run: {e}')
        return None
    finally:
        if status_fd is not None:
            try:
                os.close(status_fd)
            except OSError:
                pass
    transcript = result.stdout.strip()
    if result.returncode != 0 or not transcript:
        stderr_out = result.stderr.strip()
        logging.error(f'STT failed (rc={result.returncode}): {stderr_out}')
        print('[stt-provider] ' + _one_line(stderr_out), file=sys.stderr)
        return None
    return transcript

# ── Cleanup ─────────────────────────────────────────────────────────────────────

def prune_inbox(keep_n):
    """Keep the newest keep_n .oga files in INBOX_DIR; delete older ones. Unlike a
    delete-immediately-after-transcription, this RETAINS recent audio so the user
    or agent can retranscribe / re-test by file_id without re-fetching, while still
    bounding disk use. keep_n comes from STT_AUDIO_RETENTION (the Go shim passes
    mappings.json:plugins.stt.audio_retention; default 500). A negative keep_n
    disables pruning (keep everything). Non-fatal — recovery never depends on this
    cache (download_attachment / retranscribe re-fetch from Telegram by file_id)."""
    # F10b: sweep stale nonce-owned "*.part" files a SIGKILL'd atomic download
    # left behind (the Go shim's SIGKILL bypasses download_file's finally). The
    # threshold is over twice the 750s outer deadline, so an active attempt can
    # never be mistaken for an orphan.
    # Runs regardless of keep_n (even "keep all" should not accumulate dead temps).
    try:
        now = time.time()
        for f in os.listdir(INBOX_DIR):
            if not f.endswith('.part'):
                continue
            p = os.path.join(INBOX_DIR, f)
            try:
                if now - os.path.getmtime(p) > 1800:
                    os.remove(p)
            except OSError:
                continue
    except OSError:
        pass
    if keep_n < 0:
        return
    try:
        names = [f for f in os.listdir(INBOX_DIR) if f.endswith('.oga')]
    except OSError:
        return
    stamped = []
    for f in names:
        p = os.path.join(INBOX_DIR, f)
        try:
            stamped.append((os.path.getmtime(p), p))
        except OSError:
            continue  # vanished under us (concurrent prune); skip
    stamped.sort(reverse=True)  # newest first
    for _, p in stamped[keep_n:]:
        try:
            os.remove(p)
        except OSError as e:
            logging.warning(f'prune_inbox: failed to remove {p}: {e}')


def find_cached_audio(file_id):
    """Return the path of an already-downloaded, COMPLETE '<millis>-<file_id>.oga'
    in INBOX_DIR, or None. Exact match after the millis prefix (a file_id can itself
    contain '-'), non-empty required. Lets retranscribe and a network-recovery retry
    REUSE local audio instead of re-fetching — making the broker's cache-reuse notice
    true and letting recovery work even while the network is still flaky (F11)."""
    want = file_id + '.oga'
    try:
        entries = os.listdir(INBOX_DIR)
    except OSError:
        return None
    for f in entries:
        i = f.find('-')
        if i <= 0 or not f[:i].isdigit() or f[i + 1:] != want:
            continue
        p = os.path.join(INBOX_DIR, f)
        try:
            if os.path.getsize(p) > 0:
                return p
        except OSError:
            continue
    return None


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    if len(sys.argv) < 4:
        sys.exit(1)

    local_file = os.environ.get('C3_STT_LOCAL_FILE', '')
    if not local_file:
        logging.error('stt-handler: C3_STT_LOCAL_FILE is not set')
        sys.exit(1)
    try:
        local_mode = os.lstat(local_file).st_mode
    except OSError:
        local_mode = 0
    if not stat.S_ISREG(local_mode):
        logging.error('stt-handler: C3_STT_LOCAL_FILE is not a regular file')
        sys.exit(1)
    if os.path.getsize(local_file) <= 0:
        logging.error('stt-handler: C3_STT_LOCAL_FILE is empty')
        sys.exit(1)

    msg_id  = int(sys.argv[2])
    file_id = sys.argv[3]

    audio_path = os.path.join(INBOX_DIR, f'{int(time.time()*1000)}-{file_id}.oga')
    logging.info(f'Processing voice msg_id={msg_id} file_id={file_id}')
    start = time.time()
    # The caller owns this file for the whole run, so transcribe IT: an inbox
    # copy can be pruned by a concurrent handler. The inbox copy is retention
    # only, and failing to make one does not fail the transcription.
    if not find_cached_audio(file_id):
        try:
            copy_local_file(local_file, audio_path)
            logging.info(f'Retained local audio as {audio_path}')
        except Exception as e:
            logging.warning(f'Local audio retention copy failed: {e}')
    audio_path = local_file
    logging.info(f'Transcribing local audio {audio_path}')

    try:
        # Load API keys
        keys = load_env(ENV_FILE)

        # Budget the transcription against the broker's ACTUAL SIGKILL deadline
        # (C3_STT_DEADLINE_SECONDS, size-scaled by the Go shim), not a hardcoded 270.
        # Keep the subprocess budget strictly below the Go SIGKILL with a margin.
        elapsed = time.time() - start
        deadline = int(os.environ.get('C3_STT_DEADLINE_SECONDS', '300'))
        MARGIN = 30
        stt_timeout = deadline - int(elapsed) - MARGIN
        if stt_timeout < 30:
            logging.error(f'Setup took {elapsed:.1f}s of a {deadline}s deadline; '
                          f'only {stt_timeout + MARGIN}s of budget left — too little to '
                          f'transcribe before the broker SIGKILL, failing gracefully')
            sys.exit(1)
        logging.info(f'deadline={deadline}s; STT subprocess budget={stt_timeout}s')

        # Transcribe
        transcript = run_stt(audio_path, keys, timeout=stt_timeout)
        if not transcript:
            logging.error(f'STT returned no transcript for {audio_path}')
            sys.exit(1)
        logging.info(f'Transcript ({len(transcript)} chars)')  # never its words

        print(transcript)
    finally:
        # Rolling-window audio cleanup: keep the newest N .oga in the inbox so
        # recent audio stays available for retranscribe/testing while bounding
        # disk use. Runs on success and failure alike.
        try:
            _keep_n = int(os.environ.get('STT_AUDIO_RETENTION', '500'))
        except ValueError:
            _keep_n = 500
        prune_inbox(_keep_n)

if __name__ == '__main__':
    main()
