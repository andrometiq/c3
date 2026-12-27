#!/usr/bin/env python3
"""Hermetic test for providers/gemini-3-flash-openrouter.py: the safety
fallback, the reasoning effort, and structured output.

Gemini can answer an ordinary voice note with no text and a SAFETY finish
reason. The provider must then ask the fallback model once, return its
transcript, and raise (not return "no speech") if that model blocks too.

The primary request carries OpenRouter's reasoning.effort: "low" by default,
C3_STT_GEMINI_REASONING_EFFORT when set, and no reasoning field when that is
blank. The fallback request never carries it.

Both primary and fallback ask for the transcript JSON schema with
provider.require_parameters; HTTP 400/404 or unreadable JSON retries once the
old plain way, with at most one extra request per transcribe().

Stdlib only, no network: urllib.request.urlopen is replaced with a fake that
records each request's payload and replays canned OpenRouter responses.
"""
import importlib.util
import io
import json
import os
import unittest
import urllib.error

import own_home  # the tests' own HOME; see plugins/c3/own_home.py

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


def _json_choice(transcript, finish="stop", native="STOP"):
    return _choice(json.dumps({"transcript": transcript}, ensure_ascii=False), finish, native)


def _http_error(code, message="error"):
    return urllib.error.HTTPError(
        "https://openrouter.ai/api/v1/chat/completions", code, "Error", {},
        io.BytesIO(json.dumps({"error": {"message": message}}).encode()))


EXPECTED_RESPONSE_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "transcript",
        "strict": True,
        "schema": {
            "type": "object",
            "properties": {
                "transcript": {
                    "type": "string",
                    "description": "The transcript of the audio, or <<NO_SPEECH>>",
                }
            },
            "required": ["transcript"],
            "additionalProperties": False,
        },
    },
}


BLOCKED = _choice(None, "content_filter", "SAFETY")


def _run_payloads(responses, effort=UNSET, model=PRIMARY):
    """transcribe() against canned responses; returns (result, payloads sent, provider)."""
    prov = _load_provider(effort, model)
    sent = []
    queue = list(responses)

    def fake_urlopen(req, timeout=None):
        sent.append(json.loads(req.data))
        item = queue.pop(0)
        if isinstance(item, Exception):
            raise item
        return io.BytesIO(json.dumps(item).encode())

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
    result, sent, prov = _run_payloads([BLOCKED, _json_choice("hello there")])
    assert [p["model"] for p in sent] == [PRIMARY, FALLBACK], sent
    assert sent[0]["response_format"] == EXPECTED_RESPONSE_FORMAT, sent[0].get("response_format")
    assert sent[0]["provider"] == {"require_parameters": True}, sent[0].get("provider")
    assert sent[1]["response_format"] == EXPECTED_RESPONSE_FORMAT, sent[1].get("response_format")
    assert sent[1]["provider"] == {"require_parameters": True}, sent[1].get("provider")
    assert result == "hello there", result
    print("PASS test_safety_block_asks_fallback_once")


def test_safety_block_as_an_http_error_asks_fallback_once():
    blocked = _http_error(403, "Gemini blocked the request: SAFETY.")
    result, models, _ = _run([blocked, _json_choice("hello there")])
    assert models == [PRIMARY, FALLBACK], models
    assert result == "hello there", result
    print("PASS test_safety_block_as_an_http_error_asks_fallback_once")


def test_normal_answer_makes_one_request():
    result, sent, prov = _run_payloads([_json_choice("hello there")])
    assert [p["model"] for p in sent] == [PRIMARY], sent
    assert sent[0]["response_format"] == EXPECTED_RESPONSE_FORMAT, sent[0].get("response_format")
    assert sent[0]["provider"] == {"require_parameters": True}, sent[0].get("provider")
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
    result, asked, prov = _run([only_normalised, _json_choice("hi")])
    assert asked == [PRIMARY, FALLBACK], asked
    assert result == "hi", result
    print("PASS test_normalised_reason_alone_counts_as_block")


def test_no_speech_is_not_a_block():
    result, asked, prov = _run([_json_choice("<<NO_SPEECH>>")])
    assert asked == [PRIMARY], asked
    assert result is None, result
    print("PASS test_no_speech_is_not_a_block")


def test_default_model_is_3_7_flash_at_low_effort():
    result, sent, prov = _run_payloads([_json_choice("hello there")], model=None)
    assert result == "hello there", result
    assert sent[0]["model"] == "google/gemini-3.7-flash", sent[0]["model"]
    assert sent[0]["reasoning"] == {"effort": "low"}, sent[0].get("reasoning")
    print("PASS test_default_model_is_3_7_flash_at_low_effort")


def test_model_override_keeps_its_own_effort():
    # "low" was measured on the default model only; an override such as a
    # rollback to an older model must not silently inherit it.
    result, sent, prov = _run_payloads([_json_choice("hello there")])
    assert sent[0]["model"] == PRIMARY, sent[0]["model"]
    assert "reasoning" not in sent[0], sent[0].get("reasoning")
    print("PASS test_model_override_keeps_its_own_effort")


def test_reasoning_effort_follows_env():
    result, sent, prov = _run_payloads([_json_choice("hello there")], effort=" medium ")
    assert sent[0]["reasoning"] == {"effort": "medium"}, sent[0].get("reasoning")
    print("PASS test_reasoning_effort_follows_env")


def test_blank_reasoning_effort_sends_no_field():
    for blank in ("", "   "):
        result, sent, prov = _run_payloads([_json_choice("hello there")], effort=blank)
        assert result == "hello there", result
        assert "reasoning" not in sent[0], (blank, sent[0].get("reasoning"))
    print("PASS test_blank_reasoning_effort_sends_no_field")


def test_fallback_request_carries_no_reasoning():
    result, sent, prov = _run_payloads([BLOCKED, _json_choice("hello there")], model=None)
    assert [p["model"] for p in sent] == ["google/gemini-3.7-flash", FALLBACK], sent
    assert sent[0]["reasoning"] == {"effort": "low"}, sent[0].get("reasoning")
    assert "reasoning" not in sent[1], sent[1].get("reasoning")
    assert result == "hello there", result
    print("PASS test_fallback_request_carries_no_reasoning")


def test_structured_quotes_newlines_and_tamil():
    text = 'She said "hi"\nவணக்கம் — all good'
    result, sent, prov = _run_payloads([_json_choice(text)])
    assert len(sent) == 1, sent
    assert result == text, result
    # Raw unescaped newline requires strict=False in json.loads.
    raw = '{"transcript": "first line\nsecond line வணக்கம்"}'
    result, sent, prov = _run_payloads([_choice(raw)])
    assert len(sent) == 1, sent
    assert result == "first line\nsecond line வணக்கம்", result
    print("PASS test_structured_quotes_newlines_and_tamil")


def test_http_404_and_400_retry_plain_once():
    for code in (404, 400):
        result, sent, prov = _run_payloads([
            _http_error(code, "no endpoint"),
            _choice("plain transcript"),
        ])
        assert [p["model"] for p in sent] == [PRIMARY, PRIMARY], (code, sent)
        assert "response_format" in sent[0] and "provider" in sent[0], (code, sent[0])
        assert "response_format" not in sent[1] and "provider" not in sent[1], (code, sent[1])
        assert result == "plain transcript", (code, result)
    print("PASS test_http_404_and_400_retry_plain_once")


def test_broken_json_retries_plain_once():
    for bad in ('{"transcript": "cut off', "plain text answer", '{"other": "x"}',
                '{"transcript": 123}', ""):
        result, sent, prov = _run_payloads([_choice(bad), _choice("recovered")])
        assert [p["model"] for p in sent] == [PRIMARY, PRIMARY], (bad, sent)
        assert "response_format" in sent[0] and "provider" in sent[0], (bad, sent[0])
        assert "response_format" not in sent[1] and "provider" not in sent[1], (bad, sent[1])
        assert result == "recovered", (bad, result)
    print("PASS test_broken_json_retries_plain_once")


def test_at_most_one_extra_request_with_safety_fallback():
    # Primary falls back to plain then hits SAFETY -> fallback goes plain directly (3 total).
    result, sent, prov = _run_payloads([
        _http_error(404, "no endpoint"),
        BLOCKED,
        _choice("from fallback"),
    ])
    assert [p["model"] for p in sent] == [PRIMARY, PRIMARY, FALLBACK], sent
    assert "response_format" in sent[0], sent[0]
    assert "response_format" not in sent[1] and "provider" not in sent[1], sent[1]
    assert "response_format" not in sent[2] and "provider" not in sent[2], sent[2]
    assert result == "from fallback", result
    # Primary hits SAFETY -> fallback returns broken JSON -> fallback retries plain (3 total).
    result, sent, prov = _run_payloads([
        BLOCKED,
        _choice('{"transcript": "cut'),
        _choice("from fallback plain"),
    ])
    assert [p["model"] for p in sent] == [PRIMARY, FALLBACK, FALLBACK], sent
    assert "response_format" in sent[1], sent[1]
    assert "response_format" not in sent[2] and "provider" not in sent[2], sent[2]
    assert result == "from fallback plain", result
    print("PASS test_at_most_one_extra_request_with_safety_fallback")


def test_http_500_does_not_retry_plain():
    result, sent, prov = _run_payloads([_http_error(500, "server error")])
    assert [p["model"] for p in sent] == [PRIMARY], sent
    assert isinstance(result, RuntimeError) and "500" in str(result), result
    print("PASS test_http_500_does_not_retry_plain")


def test_default_fallback_is_hydrogen_not_the_primary():
    # gemini-2.5-flash, the old default, is gone from OpenRouter (404), so a
    # safety block skipped straight to the next provider. Load with no env.
    for var in ("C3_STT_GEMINI_MODEL", "C3_STT_GEMINI_FALLBACK_MODEL"):
        os.environ.pop(var, None)
    spec = importlib.util.spec_from_file_location("gemini_or_defaults", PROVIDER_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.FALLBACK_MODEL == "google/gemini-4-hydrogen", mod.FALLBACK_MODEL
    assert mod.FALLBACK_MODEL != mod.MODEL_ID, (mod.FALLBACK_MODEL, mod.MODEL_ID)
    print("PASS test_default_fallback_is_hydrogen_not_the_primary")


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


load_tests = own_home.function_tests(__name__)

if __name__ == "__main__":
    unittest.main()
