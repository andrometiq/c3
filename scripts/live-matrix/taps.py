#!/usr/bin/env python3
"""Real Claude Code: a tap on a button waits for the turn's end and is a turn of its own."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
from types import SimpleNamespace

from host import Host, _stamp, broker_env, wait_for

TOOL_SECONDS = 20


class Try:
    def __init__(self, root, claude, binaries, transport):
        self.root, self.binaries, self.broker = root, binaries, None
        self.start_broker()
        self.host = Host(root, claude, binaries / "c3-broker", binaries / "c3-claude-adapter",
                         Path(__file__).parent.resolve(), SimpleNamespace(transport=transport), claude.name)
        try:
            self.host.launch()
            self.host.wait_event("attached")
            self.host.ready_turn()
        except Exception:
            self.close()
            raise

    def start_broker(self, *again):
        with (self.root / "broker-stderr.log").open("ab") as err:
            self.broker = subprocess.Popen([str(self.binaries / "c3-broker"), "test-serve", "--allow-test-inject",
                                            "--state", str(self.root / "broker"), *again],
                                           env=broker_env(self.binaries), stdout=err, stderr=err)
        wait_for(lambda: self.is_answering(), 15, "the scratch broker doesn't answer")

    def is_answering(self):
        return subprocess.run([str(self.binaries / "c3-broker"), "inject", "--socket", str(self.root / "broker/c3.sock"),
                               "--topic", "43", "--text", "is it there"], capture_output=True, timeout=10).returncode == 0

    def stop_broker(self):
        self.broker.terminate()
        self.broker.wait(timeout=20)

    def inject(self, text, *kind):
        subprocess.run([str(self.binaries / "c3-broker"), "inject", "--socket", str(self.root / "broker/c3.sock"),
                        "--topic", "42", "--text", text, *kind], check=True, capture_output=True, timeout=10)

    def arrivals(self, *words):
        """(word, how, when) in the record's order: "turn" is the user's word, "during a turn" isn't."""
        found = []
        for record in self.host.records():
            text = json.dumps(record)
            how = {"user": "turn", "attachment": "during a turn"}.get(record.get("type"))
            found += [(word, how, _stamp(record)) for word in words if how and word in text and "tool_result" not in text]
        return found

    def wait_for(self, *words, seconds=90):
        wait_for(lambda: {found[0] for found in self.arrivals(*words)} == set(words), seconds, f"{words} didn't all arrive: {self.arrivals(*words)}")
        time.sleep(5)  # a second copy would come now
        return self.arrivals(*words)

    def tool(self):
        """Starts a turn with a tool that runs, and says what tells its end."""
        self.host.tool_state(False, TOOL_SECONDS)
        return lambda: not (self.host.cwd / "tool-running").exists()

    def rest(self):
        """Waits until no turn is on."""
        size = -1
        while size != (size := self.host.transcript().stat().st_size):
            time.sleep(6)

    def close(self):
        try:
            self.host.close()
        finally:
            self.stop_broker()


def expect(found, *wanted):
    got = [(word, how) for word, how, _ in found]
    if got != list(wanted):
        raise AssertionError(f"wanted {list(wanted)}, got {got}")


def between_turns(t):
    before = time.time()
    t.inject("tap-idle", "--tap")
    found = t.wait_for("tap-idle", seconds=30)
    expect(found, ("tap-idle", "turn"))
    if found[0][2] - before > 10:
        raise AssertionError("it waited although no turn was on")


def during_a_tool(t):
    has_ended = t.tool()
    t.inject("tap-tool", "--tap")
    wait_for(lambda: has_ended() or t.arrivals("tap-tool"), TOOL_SECONDS + 10, "the tool didn't end")
    if not has_ended():
        raise AssertionError("it came while the tool ran")
    expect(t.wait_for("tap-tool"), ("tap-tool", "turn"))


def two_taps(t):
    t.tool()
    t.inject("tap-first", "--tap")
    t.inject("tap-second", "--tap")
    expect(t.wait_for("tap-first", "tap-second"), ("tap-first", "turn"), ("tap-second", "turn"))


def beside_a_message(t):
    t.tool()
    t.inject("tap-beside", "--tap")
    t.inject("MATRIX_SAMPLE typed-beside")
    expect(t.wait_for("tap-beside", "typed-beside"), ("typed-beside", "during a turn"), ("tap-beside", "turn"))


def over_a_restart(t):
    t.tool()
    t.inject("tap-restart", "--tap")
    time.sleep(1)
    t.stop_broker()
    t.start_broker("--again")
    expect(t.wait_for("tap-restart", seconds=120), ("tap-restart", "turn"))


def after_esc(t):
    t.tool()
    t.inject("tap-esc", "--tap")
    t.host.tmux("send-keys", "-t", "matrix", "Escape")
    expect(t.wait_for("tap-esc", seconds=30), ("tap-esc", "turn"))


def after_clear(t):
    """The new record comes a moment after its first prompt, and shows nothing more until the first answer."""
    before = t.host.transcript()
    t.host.send("/clear")
    wait_for(lambda: t.host.transcript() != before, 20, "no new session")
    t.host.send("Write the numbers from 1 to 200, one on each line, and nothing else. Call no tools.")
    wait_for(t.host.transcript().exists, 20, "no record")
    t.inject("tap-clear", "--tap")
    expect(t.wait_for("tap-clear"), ("tap-clear", "turn"))


TRIES = (between_turns, during_a_tool, two_taps, beside_a_message, over_a_restart, after_esc, after_clear)


def remove(root):
    """Claude Code still writes for some seconds after its end. The copy of the login goes first."""
    (root / "claude/.credentials.json").unlink(missing_ok=True)
    gone = 0
    for _ in range(60):
        gone = 0 if root.exists() else gone + 1
        if gone == 10:
            return
        shutil.rmtree(root, ignore_errors=True)
        time.sleep(0.5)
    raise RuntimeError(f"{root} is still there")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--claude", type=Path, help="installed binary; default: the newest")
    parser.add_argument("--transport", choices=("channel", "inbox"), action="append")
    parser.add_argument("--evidence", type=Path, help="keep the pane and the adapter's log of a failure here")
    args = parser.parse_args()
    versions = [p for p in (Path.home() / ".local/share/claude/versions").glob("*") if p.name.replace(".", "").isdigit()]
    claude = (args.claude or max(versions, key=lambda p: tuple(map(int, p.name.split("."))))).resolve()
    repo, failures = Path(__file__).resolve().parents[2], 0
    print(f"Claude Code {claude.name}", flush=True)
    for transport in args.transport or ("channel", "inbox"):
        root = Path(tempfile.mkdtemp(prefix="c3taps-"))  # mode 700: it holds a copy of the login
        t = None
        try:
            for name in ("c3-broker", "c3-claude-adapter"):
                subprocess.run(["go", "build", "-o", str(root / "bin" / name), "./cmd/" + name], cwd=repo, check=True)
            t = Try(root, claude, root / "bin", transport)
            if "adapter upgrade: exec" in (t.host.control / "adapter.log").read_text(errors="replace"):
                raise RuntimeError("the adapter under test was replaced with the installed one")
            for one in TRIES:
                try:
                    t.rest()
                    one(t)
                    print(f"PASS {transport} {one.__name__}", flush=True)
                except (AssertionError, TimeoutError) as err:
                    failures += 1
                    print(f"FAIL {transport} {one.__name__}: {err}", flush=True)
        finally:
            try:
                if t:
                    t.close()
                if args.evidence and (failures or not t):
                    args.evidence.mkdir(parents=True, exist_ok=True)
                    for name in ("control/pane.txt", "control/adapter.log", "broker/broker.log"):
                        if (root / name).is_file():
                            shutil.copyfile(root / name, args.evidence / f"{transport}-{Path(name).name}")
            finally:
                remove(root)
    raise SystemExit(bool(failures))


if __name__ == "__main__":
    main()
