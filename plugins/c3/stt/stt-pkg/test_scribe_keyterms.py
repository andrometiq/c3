#!/usr/bin/env python3
"""Hermetic test for providers/elevenlabs-scribe-v2.py keyterms encoding.

ElevenLabs reads `keyterms` as a repeated multipart field, one term per part.
Sending the whole list as one JSON-array string makes that single "term" longer
than the 50-character limit once there are a few terms, and the API answers
HTTP 400 ("All keywords must be at most 50 characters") on every request.

Stdlib only, no network: urllib.request.urlopen is replaced with a fake that
captures the request body.

Runnable as:  python3 test_scribe_keyterms.py   (or under pytest)
"""
import importlib.util
import io
import json
import os
import re
import urllib.request

PROVIDER_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "providers", "elevenlabs-scribe-v2.py")

TERMS = ["C3", "multipart reply", "Sarvam", "Gemini 3.1 Pro", "OpenRouter"]


def _load_provider():
    spec = importlib.util.spec_from_file_location("scribe_v2", PROVIDER_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    mod._EL_KEY = "test-key"
    mod._VOCAB = {"terms": [{"preferred": t} for t in TERMS]}
    return mod


def _send(mod):
    """Run transcribe() against a fake urlopen; return the request body."""
    seen = {}

    class _Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def fake_urlopen(req, timeout=None):
        seen["body"] = req.data
        return _Resp(json.dumps({"text": "hello"}).encode())

    real = urllib.request.urlopen
    urllib.request.urlopen = fake_urlopen
    try:
        out = mod.transcribe("note.ogg", b"OggS-fake-audio")
    finally:
        urllib.request.urlopen = real
    assert out == "hello"
    return seen["body"]


def _field_values(body, name):
    text = body.decode("utf-8", errors="replace")
    pat = r'name="%s"\r\n\r\n(.*?)\r\n--' % re.escape(name)
    return re.findall(pat, text, flags=re.S)


def test_one_keyterms_part_per_term():
    body = _send(_load_provider())
    assert _field_values(body, "keyterms") == TERMS


def test_every_keyterms_part_is_within_the_api_limit():
    body = _send(_load_provider())
    for value in _field_values(body, "keyterms"):
        assert len(value) <= 50, value


def test_terms_the_api_rejects_are_dropped():
    mod = _load_provider()
    ok = "x" * 50
    rejected = ["<tag>", "a[b]", "c{d}", "back\\slash", "y" * 51,
                "one two three four five six"]
    mod._VOCAB = {"terms": [{"preferred": t} for t in [ok] + rejected]}
    body = _send(mod)
    assert _field_values(body, "keyterms") == [ok]


def test_no_keyterms_field_without_vocabulary():
    mod = _load_provider()
    mod._VOCAB = {"terms": []}
    body = _send(mod)
    assert _field_values(body, "keyterms") == []
    assert _field_values(body, "model_id") == [mod.MODEL_ID]


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print("ok", name)
