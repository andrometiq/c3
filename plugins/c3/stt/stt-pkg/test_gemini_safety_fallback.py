#!/usr/bin/env python3
"""Hermetic test for providers/gemini-3-flash-openrouter.py: the safety
fallback and the reasoning effort.

Gemini can answer an ordinary voice note with no text and a SAFETY finish
reason. The provider must then ask the fallback model once, return its
transcript, and raise (not return "no speech") if that model blocks too.

The primary request carries OpenRouter's reasoning.effort: "low" by default,
C3_STT_GEMINI_REASONING_EFFORT when set, and no reasoning field when that is
blank. The fallback request never carries it.

Stdlib only, no network: urllib.request.urlopen is replaced with a fake that
records each request's payload and replays canned OpenRouter responses.

Runnable as:  python3 test_gemini_safety_fallback.py   (or under pytest)
"""
import importlib.util
import io
import json
import os
import sys

PROVIDER_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "providers", "gemini-3-flash-openrouter.py")


PRIMARY, FALLBACK = "test/primary", "test/fallback"
EFFORT_ENV = "C3_STT_GEMINI_REASONING_EFFORT"
UNSET = object()


def _load_provider(effort=UNSET, model=PRIMARY):
    """Load the provider with test models; effort=UNSET leaves the effort
    variable out of the environment, anything else sets it to that string.
    model=None loads with no model override (the shipped default model)."""
    saved = os.environ.pop(EFFORT_ENV, None)
    os.environ.pop("C3_STT_GEMINI_MODEL", None)
    if model is not None:
        os.environ["C3_STT_GEMINI_MODEL"] = model
    os.environ["C3_STT_GEMINI_FALLBACK_MODEL"] = FALLBACK
    if effort is not UNSET:
        os.environ[EFFORT_ENV] = effort
    try:
        spec = importlib.util.spec_from_file_location("gemini_or", PROVIDER_PATH)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        os.environ.pop("C3_STT_GEMINI_MODEL", None)
        os.environ.pop("C3_STT_GEMINI_FALLBACK_MODEL")
        os.environ.pop(EFFORT_ENV, None)
        if saved is not None:
            os.environ[EFFORT_ENV] = saved
    mod._OR_KEY = "test-key"
    return mod


def _choice(content, finish="stop", native="STOP"):
    return {"choices": [{"message": {"role": "assistant", "content": content},
                         "finish_reason": finish, "native_finish_reason": native}]}


BLOCKED = _choice(None, "content_filter", "SAFETY")


def _run_payloads(responses, effort=UNSET, model=PRIMARY):
    """transcribe() against canned responses; returns (result, payloads sent, provider)."""
    prov = _load_provider(effort, model)
    sent = []
    queue = list(responses)

    def fake_urlopen(req, timeout=None):
        sent.append(json.loads(req.data))
        return io.BytesIO(json.dumps(queue.pop(0)).encode())

    prov.urllib.request.urlopen = fake_urlopen
    try:
        return prov.transcribe("note.ogg", b"OggS"), sent, prov
    except RuntimeError as e:
        return e, sent, prov


def _run(responses):
    """transcribe() against canned responses; returns (result, models asked, provider)."""
    result, sent, prov = _run_payloads(responses)
    return result, [p["model"] for p in sent], prov


def test_safety_block_asks_fallback_once():
    result, asked, prov = _run([BLOCKED, _choice("hello there")])
    assert asked == [PRIMARY, FALLBACK], asked
    assert result == "hello there", result
    print("PASS test_safety_block_asks_fallback_once")


def test_normal_answer_makes_one_request():
    result, asked, prov = _run([_choice("hello there")])
    assert asked == [PRIMARY], asked
    assert result == "hello there", result
    print("PASS test_normal_answer_makes_one_request")


def test_fallback_also_blocked_raises():
    result, asked, prov = _run([BLOCKED, BLOCKED])
    assert asked == [PRIMARY, FALLBACK], asked
    assert isinstance(result, RuntimeError), f"expected a raise, got {result!r}"
    assert "safety" in str(result) and FALLBACK in str(result), result
    print("PASS test_fallback_also_blocked_raises")


def test_normalised_reason_alone_counts_as_block():
    only_normalised = {"choices": [{"message": {"content": ""},
                                    "finish_reason": "content_filter"}]}
    result, asked, prov = _run([only_normalised, _choice("hi")])
    assert asked == [PRIMARY, FALLBACK], asked
    assert result == "hi", result
    print("PASS test_normalised_reason_alone_counts_as_block")


def test_no_speech_is_not_a_block():
    result, asked, prov = _run([_choice("<<NO_SPEECH>>")])
    assert asked == [PRIMARY], asked
    assert result is None, result
    print("PASS test_no_speech_is_not_a_block")


def test_default_model_is_hydrogen_at_low_effort():
    result, sent, prov = _run_payloads([_choice("hello there")], model=None)
    assert result == "hello there", result
    assert sent[0]["model"] == "google/gemini-4-hydrogen", sent[0]["model"]
    assert sent[0]["reasoning"] == {"effort": "low"}, sent[0].get("reasoning")
    print("PASS test_default_model_is_hydrogen_at_low_effort")


def test_model_override_keeps_its_own_effort():
    # "low" was measured on the default model only; an override such as a
    # rollback to an older model must not silently inherit it.
    result, sent, prov = _run_payloads([_choice("hello there")])
    assert sent[0]["model"] == PRIMARY, sent[0]["model"]
    assert "reasoning" not in sent[0], sent[0].get("reasoning")
    print("PASS test_model_override_keeps_its_own_effort")


def test_reasoning_effort_follows_env():
    result, sent, prov = _run_payloads([_choice("hello there")], effort=" medium ")
    assert sent[0]["reasoning"] == {"effort": "medium"}, sent[0].get("reasoning")
    print("PASS test_reasoning_effort_follows_env")


def test_blank_reasoning_effort_sends_no_field():
    for blank in ("", "   "):
        result, sent, prov = _run_payloads([_choice("hello there")], effort=blank)
        assert result == "hello there", result
        assert "reasoning" not in sent[0], (blank, sent[0].get("reasoning"))
    print("PASS test_blank_reasoning_effort_sends_no_field")


def test_fallback_request_carries_no_reasoning():
    result, sent, prov = _run_payloads([BLOCKED, _choice("hello there")], model=None)
    assert [p["model"] for p in sent] == ["google/gemini-4-hydrogen", FALLBACK], sent
    assert sent[0]["reasoning"] == {"effort": "low"}, sent[0].get("reasoning")
    assert "reasoning" not in sent[1], sent[1].get("reasoning")
    assert result == "hello there", result
    print("PASS test_fallback_request_carries_no_reasoning")


def test_default_fallback_is_3_7_flash_not_the_primary():
    # gemini-2.5-flash, the old default, is gone from OpenRouter (404), so a
    # safety block skipped straight to the next provider. Load with no env.
    for var in ("C3_STT_GEMINI_MODEL", "C3_STT_GEMINI_FALLBACK_MODEL"):
        os.environ.pop(var, None)
    spec = importlib.util.spec_from_file_location("gemini_or_defaults", PROVIDER_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.FALLBACK_MODEL == "google/gemini-3.7-flash", mod.FALLBACK_MODEL
    assert mod.FALLBACK_MODEL != mod.MODEL_ID, (mod.FALLBACK_MODEL, mod.MODEL_ID)
    print("PASS test_default_fallback_is_3_7_flash_not_the_primary")


def test_http_error_says_why():
    import urllib.error
    prov = _load_provider()

    def fake_urlopen(req, timeout=None):
        raise urllib.error.HTTPError(
            "https://openrouter.ai/api/v1/chat/completions", 400, "Bad Request", {},
            io.BytesIO(b'{"error":{"message":"effort none is not supported"}}'))

    prov.urllib.request.urlopen = fake_urlopen
    try:
        prov.transcribe("note.ogg", b"OggS")
    except RuntimeError as e:
        assert "400" in str(e) and "effort none is not supported" in str(e), str(e)
    else:
        raise AssertionError("expected RuntimeError")
    print("PASS test_http_error_says_why")


if __name__ == "__main__":
    failed = 0
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
            except Exception as e:
                failed += 1
                print(f"FAIL {name}: {type(e).__name__}: {e}")
    sys.exit(1 if failed else 0)
