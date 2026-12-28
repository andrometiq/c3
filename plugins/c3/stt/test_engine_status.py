#!/usr/bin/env python3
"""Tests for [stt-engine] live status lines across providers, stt.py and stt-handler.py."""
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest

import own_home  # the tests' own HOME; see plugins/c3/own_home.py

HERE = os.path.dirname(os.path.abspath(__file__))
STT_PKG_DIR = os.path.join(HERE, "stt-pkg")
HANDLER_PATH = os.path.join(HERE, "stt-handler.py")
sys.path.insert(0, STT_PKG_DIR)

import stt  # noqa: E402


def _load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class TestProviderEngineConstants(unittest.TestCase):
    def test_each_shipped_provider_names_its_service_and_model(self):
        expected = {
            "gemini-3-flash-openrouter": ("OpenRouter", "google/gemini-3.7-flash"),
            "soniox-stt-async-v5": ("Soniox", "stt-async-v5"),
            "elevenlabs-scribe-v2": ("ElevenLabs", "scribe_v2"),
            "sarvam-saaras-v3": ("Sarvam", "saaras:v3"),
        }
        saved = {k: os.environ.pop(k, None) for k in ("C3_STT_GEMINI_MODEL", "C3_STT_SONIOX_MODEL")}
        try:
            for name, (want_service, want_model) in expected.items():
                mod = _load_module(f"prov_{name}", os.path.join(STT_PKG_DIR, "providers", f"{name}.py"))
                self.assertEqual(getattr(mod, "SERVICE", None), want_service, name)
                self.assertEqual(getattr(mod, "MODEL_ID", None), want_model, name)
        finally:
            for k, v in saved.items():
                if v is not None:
                    os.environ[k] = v


class TestRunChainEngineReporting(unittest.TestCase):
    def test_reports_each_service_change_and_deduplicates_retries(self):
        class FakeProv:
            def __init__(self, service, model, outcomes):
                if service is not None:
                    self.SERVICE = service
                if model is not None:
                    self.MODEL_ID = model
                self._outcomes = list(outcomes)

            def transcribe(self, _path, _bytes):
                out = self._outcomes.pop(0)
                if isinstance(out, Exception):
                    raise out
                return out

        reported = []
        providers = [
            ("first", FakeProv("OpenRouter", "google/gemini-3.7-flash", ["", RuntimeError("boom")])),
            ("second", FakeProv("Soniox", "stt-async-v5", ["hello world"])),
        ]
        got = stt.run_chain(
            providers, "a.oga", b"OggS", {"terms": [], "context": ""},
            retries=1, retry_delay=0.0, log=lambda _m: None,
            on_engine=lambda svc, mdl: reported.append((svc, mdl)),
        )
        self.assertEqual(got, "hello world")
        self.assertEqual(reported, [
            ("OpenRouter", "google/gemini-3.7-flash"),
            ("Soniox", "stt-async-v5"),
        ])

    def test_provider_without_service_uses_filename(self):
        class CustomProv:
            def transcribe(self, _path, _bytes):
                return "custom words"

        reported = []
        got = stt.run_chain(
            [("whisper", CustomProv())], "a.oga", b"OggS", {"terms": [], "context": ""},
            retries=0, retry_delay=0.0, log=lambda _m: None,
            on_engine=lambda svc, mdl: reported.append((svc, mdl)),
        )
        self.assertEqual(got, "custom words")
        self.assertEqual(reported, [("whisper", "")])

    def test_gemini_safety_fallback_reports_both_models(self):
        prov = _load_module(
            "gemini_engine_test",
            os.path.join(STT_PKG_DIR, "providers", "gemini-3-flash-openrouter.py"),
        )
        prov._OR_KEY = "test-key"
        prov.MODEL_ID = "google/gemini-3.7-flash"
        prov.FALLBACK_MODEL = "google/gemini-4-hydrogen"

        responses = [
            {"choices": [{"message": {"role": "assistant", "content": None},
                          "finish_reason": "content_filter", "native_finish_reason": "SAFETY"}]},
            {"choices": [{"message": {"role": "assistant", "content": json.dumps({"transcript": "safe words"})},
                          "finish_reason": "stop", "native_finish_reason": "STOP"}]},
        ]

        class FakeResp:
            def __init__(self, payload):
                self._raw = json.dumps(payload).encode()

            def read(self):
                return self._raw

            def __enter__(self):
                return self

            def __exit__(self, *_a):
                return False

        def fake_urlopen(_req, timeout=None):
            return FakeResp(responses.pop(0))

        prov.urllib.request.urlopen = fake_urlopen
        reported = []
        got = stt.run_chain(
            [("gemini-3-flash-openrouter", prov)], "a.oga", b"OggS", {"terms": [], "context": ""},
            retries=0, retry_delay=0.0, log=lambda _m: None,
            on_engine=lambda svc, mdl: reported.append((svc, mdl)),
        )
        self.assertEqual(got, "safe words")
        self.assertEqual(reported, [
            ("OpenRouter", "google/gemini-3.7-flash"),
            ("OpenRouter", "google/gemini-4-hydrogen"),
        ])
        self.assertIsNone(prov.on_model)


class TestHandlerPassesStatusFD(unittest.TestCase):
    @unittest.skipIf(os.name == "nt", "pass_fds is POSIX-only")
    def test_handler_streams_engine_line_and_keeps_stdout_clean(self):
        with tempfile.TemporaryDirectory(prefix="c3-stt-statusfd-") as tmp:
            pkg_dir = os.path.join(tmp, "stt-pkg")
            os.makedirs(pkg_dir)
            with open(HANDLER_PATH, "r", encoding="utf-8") as src:
                handler_copy = os.path.join(tmp, "stt-handler.py")
                with open(handler_copy, "w", encoding="utf-8") as dst:
                    dst.write(src.read())

            fake_stt = os.path.join(pkg_dir, "stt.py")
            with open(fake_stt, "w", encoding="utf-8") as f:
                f.write(
                    "import os, sys\n"
                    "fd = int(os.environ['C3_STT_STATUS_FD'])\n"
                    "with os.fdopen(fd, 'w', buffering=1) as s:\n"
                    "    s.write('[stt-engine] OpenRouter | google/gemini-3.7-flash\\n')\n"
                    "    s.write('[stt-engine] Soniox | stt-async-v5\\n')\n"
                    "sys.stderr.write('[stt] internal noise\\n')\n"
                    "print('clean transcript text')\n"
                )
            audio = os.path.join(tmp, "note.oga")
            with open(audio, "wb") as f:
                f.write(b"OggS")

            env = {
                **os.environ,
                "C3_STT_LOCAL_FILE": audio,
                "STT_LOG_FILE": os.path.join(tmp, "stt.log"),
                "STT_INBOX_DIR": os.path.join(tmp, "inbox"),
                "STT_ENV_FILE": os.path.join(tmp, "none.env"),
            }
            res = subprocess.run(
                [sys.executable, handler_copy, "42", "9", "FID", ""],
                capture_output=True, text=True, env=env, timeout=15,
            )
            self.assertEqual(res.returncode, 0, res.stderr)
            self.assertEqual(res.stdout.strip(), "clean transcript text")
            lines = [line.strip() for line in res.stderr.splitlines() if line.strip()]
            self.assertEqual(lines, [
                "[stt-engine] OpenRouter | google/gemini-3.7-flash",
                "[stt-engine] Soniox | stt-async-v5",
            ])


if __name__ == "__main__":
    unittest.main()
