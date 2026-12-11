import gzip
import json
import zlib
from datetime import UTC, datetime
from email.utils import format_datetime

import httpx
import pytest

from app.inspection import Rejection, UsageObserver, detect, estimate


def test_exact_provider_502():
    body = json.dumps(
        {
            "type": "rate_limit_exceeded",
            "message": "Tokens per minute burst limit exceeded: 600000/600000 tokens active.  Please pace your requests",
            "param": None,
            "code": "tokens_per_minute_exceeded",
            "retry_after_seconds": 15,
        }
    ).encode()
    assert detect(502, httpx.Headers(), body) == Rejection(15)


def test_longest_delay_across_http_date_numeric_and_nested_fields():
    now = datetime(2026, 1, 1, tzinfo=UTC).timestamp()
    date = format_datetime(datetime.fromtimestamp(now + 19, tz=UTC), usegmt=True)
    headers = httpx.Headers(
        [
            ("Retry-After", "12"),
            ("Retry-After", date),
            ("Retry-After-Ms", "17000"),
        ]
    )
    body = b'{"error":{"type":"rate_limit_error","details":[{"retryAfterMs":18000},{"retryDelay":"17.5s"}]}}'
    assert detect(502, headers, body, now=now) == Rejection(19)
    body = b'{"error":{"code":"tokens_per_minute_exceeded","details":{"retryDelay":{"seconds":21,"nanos":500000000}}}}'
    assert detect(502, headers, body, now=now) == Rejection(21.5)


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (429, b"Too Many Requests", Rejection(1.5)),
        (429, b'{"error":{"type":"rate_limit_error","code":"insufficient_quota"}}', None),
        (429, b'{"message":"Check your plan and billing details"}', None),
        (401, b'{"type":"rate_limit_error"}', None),
        (400, b'{"type":"rate_limit_error"}', None),
        (502, b'{"message":"upstream glitch"}', None),
        (503, b'{"message":"upstream unavailable"}', None),
        (503, b'{"error":{"type":"overloaded_error"}}', Rejection(1.5, shared_quota=False)),
    ],
)
def test_retry_classification_does_not_infer_rejection_from_retry_after(status, body, expected):
    assert detect(status, httpx.Headers({"Retry-After": "1.5"}), body) == expected


def test_invalid_delays_are_ignored():
    headers = httpx.Headers(
        [("Retry-After", "-2"), ("Retry-After", "nan"), ("retry-after-ms", "inf")]
    )
    body = (
        b'{"error":{"retry_after":true,"retry_after_ms":-10,"details":[{"retryDelay":"whenever"}]}}'
    )
    assert detect(429, headers, body) == Rejection(None)


@pytest.mark.parametrize(
    ("headers", "body"),
    [
        ({"Content-Encoding": "br"}, b"opaque"),
        ({"Content-Encoding": "gzip"}, b"truncated"),
        ({"Content-Type": "application/json"}, b'{"retry_after_seconds":'),
        ({}, None),
    ],
)
def test_unreadable_429_is_not_replayed(headers, body):
    assert detect(429, httpx.Headers(headers), body) is None


@pytest.mark.parametrize(
    ("encoding", "compress"), [("gzip", gzip.compress), ("deflate", zlib.compress)]
)
def test_error_decompression_is_bounded_and_requires_complete_data(encoding, compress):
    headers = httpx.Headers({"Content-Encoding": encoding})
    body = (
        b'{"code":"tokens_per_minute_exceeded","retry_after_seconds":15,"message":"'
        + b"z" * 200
        + b'"}'
    )
    encoded = compress(body)
    assert detect(502, headers, encoded, limit=len(body)) == Rejection(15)
    assert detect(502, headers, encoded, limit=len(body) - 1) is None
    assert detect(502, headers, encoded[:-2]) is None


def test_output_estimate_reads_limits_without_modifying_body():
    body = b' {"messages":[], "n":2, "max_completion_tokens":100, "max_tokens":30 } '
    assert estimate(len(body), body, 2048) == (len(body) + 2) // 3 + 200
    assert estimate(len(body), body[:10], 2048) == (len(body) + 2) // 3 + 2048
    assert estimate(len(body), None, 2048) == (len(body) + 2) // 3 + 2048
    native = b'{"generationConfig":{"maxOutputTokens":11,"candidateCount":3}}'
    assert estimate(len(native), native, 2048) == (len(native) + 2) // 3 + 33


def test_usage_only_reconciles_supported_complete_payloads():
    body = b'{"usage":{"prompt_tokens":13,"completion_tokens":5}}'
    headers = httpx.Headers({"Content-Type": "Application/JSON; charset=utf-8"})
    observed = UsageObserver(headers, limit=len(body))
    observed.feed(body[:4])
    observed.feed(body[4:])
    assert observed.finish() == 18
    oversized = UsageObserver(headers, limit=len(body) - 1)
    oversized.feed(body)
    assert oversized.finish() is None
    encoded = UsageObserver(httpx.Headers({**dict(headers), "Content-Encoding": "gzip"}), limit=100)
    encoded.feed(gzip.compress(body))
    assert encoded.finish() is None


@pytest.mark.parametrize("newline", [b"\n", b"\r\n", b"\r"])
def test_usage_sse_fragmentation_and_multiline_data(newline):
    stream = newline.join(
        (
            b'\xef\xbb\xbfdata: {"ignored":"first event"}',
            b"",
            b":comment",
            b"event: response.completed",
            b'data: {"response":',
            b'data: {"usage":{"total_tokens":27}}}',
            b"",
            b"data: [DONE]",
            b"",
            b"",
        )
    )
    observer = UsageObserver(httpx.Headers({"Content-Type": "text/event-stream"}), limit=100)
    for byte in stream:
        observer.feed(bytes([byte]))
    assert observer.finish() == 27


def test_usage_observer_discards_oversized_event_until_blank_line():
    observer = UsageObserver(httpx.Headers({"Content-Type": "text/event-stream"}), limit=70)
    observer.feed(b"data: " + b"x" * 100 + b"\n:comment\n")
    observer.feed(b'data: {"usage":{"total_tokens":999}}\n\n')
    assert observer.finish() is None
    observer.feed(b'data: {"usage":{"total_tokens":3}}\n\n')
    assert observer.finish() == 3


def test_anthropic_input_and_output_usage_are_combined():
    observer = UsageObserver(httpx.Headers({"Content-Type": "text/event-stream"}), limit=500)
    observer.feed(
        b'data: {"type":"message_start","message":{"usage":{"input_tokens":5,"output_tokens":1,'
        b'"cache_creation_input_tokens":2,"cache_read_input_tokens":8}}}\n\n'
    )
    assert observer.finish() is None
    observer.feed(b'data: {"type":"message_delta","usage":{"output_tokens":9}}\n\n')
    assert observer.finish() == 24
