"""A home of their own for the speech tests, made when a test file imports this:
what they write goes there, and the user's folders, keys and settings are out of
reach. It is found through PYTHONPATH only, so a test file started any other way
stops at its import. All of them: scripts/ci.sh test. One, from the repo root:
PYTHONPATH=plugins/c3 python3 plugins/c3/stt/test_stt_handler.py
"""
import atexit
import os
import shutil
import sys
import tempfile
import unittest

HOME = tempfile.mkdtemp(prefix="c3-speech-home-")
atexit.register(shutil.rmtree, HOME, ignore_errors=True)
for _name in list(os.environ):
    if _name.startswith(("C3_", "STT_", "TTS_", "XDG_")) or _name.endswith("_API_KEY"):
        del os.environ[_name]
os.environ["HOME"] = os.environ["USERPROFILE"] = HOME  # USERPROFILE: Windows
if os.path.expanduser("~") != HOME:
    raise SystemExit("own_home: ~ is still the user's own; the speech tests don't run")


def function_tests(module):
    """The load_tests of a file whose tests are plain functions."""
    return lambda *_: unittest.TestSuite(
        unittest.FunctionTestCase(test) for name, test in vars(sys.modules[module]).items()
        if name.startswith("test_"))
