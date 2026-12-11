"""Bounded read-only inspection of provider errors, requests, and usage."""

import json
import math
import re
import time
import zlib
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime

import httpx


@dataclass(frozen=True, slots=True)
class Rejection:
    delay: float | None
    shared_quota: bool = True


_RATE_LIMIT_MARKERS = {
    "rate_limit_exceeded",
    "rate_limit_error",
    "ratelimitexceeded",
    "too_many_requests",
    "toomanyrequests",
    "tokens_per_minute_exceeded",
    "requests_per_minute_exceeded",
    "throttling_exception",
    "throttlingexception",
}
_OVERLOAD_MARKERS = {"overloaded_error", "server_overloaded", "overloaded"}
_PERMANENT_MARKERS = {
    "authentication_error",
    "authorization_error",
    "billing_error",
    "billing_hard_limit_reached",
    "credit_balance_too_low",
    "daily_quota_exceeded",
    "forbidden",
    "insufficient_credits",
    "insufficient_quota",
    "invalid_api_key",
    "invalid_argument",
    "invalid_request",
    "invalid_request_error",
    "monthly_quota_exceeded",
    "permission_denied",
    "permission_error",
    "quota_exhausted",
    "unauthenticated",
    "unauthorized",
    "validation_error",
}
_ERROR_WRAPPERS = {
    "error",
    "errors",
    "details",
    "errordetails",
    "error_details",
    "innererror",
    "inner_error",
    "cause",
    "metadata",
}
_SECOND_FIELDS = {
    "retry_after",
    "retry_after_seconds",
    "retryafter",
    "retryafterseconds",
    "retry_delay",
    "retrydelay",
    "retry_delay_seconds",
}
_MILLISECOND_FIELDS = {
    "retry_after_ms",
    "retryafterms",
    "retry_after_milliseconds",
    "retryaftermilliseconds",
    "retry_delay_ms",
    "retrydelayms",
}
_PERMANENT_MESSAGES = (
    "check your plan and billing",
    "credit balance is too low",
    "daily quota exceeded",
    "monthly quota exceeded",
)
_DURATION = re.compile(r"(\d+(?:\.\d+)?)(ms|s)", re.IGNORECASE)
_LINE_END = re.compile(rb"[\r\n]")
_MAX_TOKENS = (1 << 63) - 1


def _json_object(data: bytes | bytearray | None) -> dict | None:
    if data is None:
        return None
    try:
        value = json.loads(data)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _error_objects(root: dict) -> Iterator[dict]:
    pending = [root]
    while pending:
        item = pending.pop()
        if isinstance(item, list):
            pending.extend(item)
        elif isinstance(item, dict):
            yield item
            pending.extend(value for key, value in item.items() if key.lower() in _ERROR_WRAPPERS)


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if math.isfinite(number) and number >= 0 else None


def _duration(value: object) -> float | None:
    if isinstance(value, str) and (match := _DURATION.fullmatch(value.strip())):
        number = _number(match[1])
        if number is None:
            return None
        return number / 1000 if match[2].lower() == "ms" else number
    if isinstance(value, dict):
        seconds = _number(value.get("seconds", 0))
        nanos = _number(value.get("nanos", 0))
        if seconds is not None and nanos is not None and ({"seconds", "nanos"} & value.keys()):
            return _number(seconds + nanos / 1_000_000_000)
        return None
    return _number(value)


def _retry_after(value: str, now: float) -> float | None:
    number = _number(value)
    if number is not None:
        return number
    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0, when.timestamp() - now)
    except (ValueError, OverflowError, OSError):
        return None


def _decoded_error(headers: httpx.Headers, data: bytes, limit: int) -> bytes | None:
    if len(data) > limit:
        return None
    encoding = headers.get("content-encoding", "identity").strip().lower()
    if encoding in ("identity", ""):
        return data
    modes = {"gzip": (31,), "x-gzip": (31,), "deflate": (15, -15)}.get(encoding, ())
    for mode in modes:
        decoder = zlib.decompressobj(mode)
        try:
            decoded = decoder.decompress(data, limit + 1)
        except zlib.error:
            continue
        if decoder.eof and not decoder.unused_data and len(decoded) <= limit:
            return decoded
    return None


def detect(
    status: int,
    headers: httpx.Headers,
    body: bytes | None,
    *,
    limit: int = 65_536,
    now: float | None = None,
) -> Rejection | None:
    """Classify explicit rejections before replay; inspect complete raw error bodies only.

    Brotli and stacked encodings are not inspected. Generic 502/503 responses
    remain non-retryable even with Retry-After unless a known rejection marker
    is present. Recognized permanent errors override both status and markers.
    """
    if status not in (429, 502, 503):
        return None

    decoded = _decoded_error(headers, body, limit) if body is not None else None
    if decoded is None:
        return None
    rate_limited = status == 429
    overloaded = False
    delays = []
    parsed = _json_object(decoded)
    content_type = headers.get("content-type", "").partition(";")[0].strip().lower()
    if (
        parsed is None
        and decoded.strip()
        and (content_type.endswith(("/json", "+json")) or decoded.lstrip().startswith((b"{", b"[")))
    ):
        return None  # An unreadable structured error may contain a longer delay or permanent code.
    if parsed is not None:
        for error in _error_objects(parsed):
            markers = {
                value.strip().lower().replace("-", "_")
                for key in ("type", "code", "status", "reason")
                if isinstance(value := error.get(key), str)
            }
            message = error.get("message")
            if markers & _PERMANENT_MARKERS or (
                isinstance(message, str)
                and any(phrase in message.lower() for phrase in _PERMANENT_MESSAGES)
            ):
                return None
            if markers & _RATE_LIMIT_MARKERS:
                rate_limited = True
            if status == 503 and markers & _OVERLOAD_MARKERS:
                overloaded = True
            for key, value in error.items():
                field = key.lower()
                if field in _SECOND_FIELDS:
                    delay = _duration(value)
                elif field in _MILLISECOND_FIELDS:
                    delay_ms = _number(value)
                    delay = delay_ms / 1000 if delay_ms is not None else None
                else:
                    continue
                if delay is not None:
                    delays.append(delay)

    if not (rate_limited or overloaded):
        return None
    wall_time = time.time() if now is None else now
    for value in headers.get_list("retry-after"):
        if (delay := _retry_after(value, wall_time)) is not None:
            delays.append(delay)
    for name in ("retry-after-ms", "x-retry-after-ms"):
        for value in headers.get_list(name):
            if (milliseconds := _number(value)) is not None:
                delays.append(milliseconds / 1000)
    return Rejection(max(delays, default=None), shared_quota=rate_limited)


def _token_count(value: object) -> int | None:
    if type(value) is int and value >= 0:
        return min(value, _MAX_TOKENS)
    return None


def estimate(size: int, preview: bytes | None, output_reserve: int) -> int:
    """Estimate input from bytes; use common output limits only in a complete preview."""
    input_tokens = max(1, (size + 2) // 3)
    config = _json_object(preview) if preview is not None and len(preview) == size else None
    if config is None:
        return input_tokens + output_reserve
    generation = config.get("generationConfig") or config.get("generation_config")
    if not isinstance(generation, dict):
        generation = {}
    caps = [
        _token_count(config.get("max_tokens")),
        _token_count(config.get("max_completion_tokens")),
        _token_count(config.get("max_output_tokens")),
        _token_count(config.get("max_new_tokens")),
        _token_count(generation.get("maxOutputTokens")),
        _token_count(generation.get("max_output_tokens")),
    ]
    output_tokens = max(
        (cap for cap in caps if cap is not None and cap > 0), default=output_reserve
    )
    choices = max(
        _token_count(config.get("n")) or 1,
        _token_count(config.get("best_of")) or 1,
        _token_count(generation.get("candidateCount")) or 1,
    )
    return min(input_tokens + output_tokens * choices, _MAX_TOKENS)


class UsageObserver:
    """Read common usage objects from identity JSON and complete SSE events.

    OpenAI-style totals/components, Anthropic message usage, and Gemini total
    usage are supported. Unavailable or oversized data leaves the reservation
    unchanged. feed() never replaces the forwarded chunks.
    """

    def __init__(self, headers: httpx.Headers, limit: int):
        encoding = headers.get("content-encoding", "identity").strip().lower()
        media_type = headers.get("content-type", "").split(";", 1)[0].strip().lower()
        self._limit = limit
        self._sse = encoding in ("identity", "") and media_type == "text/event-stream"
        self._json = encoding in ("identity", "") and (
            media_type == "application/json" or media_type.endswith("+json")
        )
        self._data = bytearray()
        self._line = bytearray()
        self._lost_event = False
        self._after_cr = False
        self._first_line = True
        self._total: int | None = None
        self._input: int | None = None
        self._output: int | None = None

    def _observe(self, data: bytearray) -> None:
        event = _json_object(data)
        if event is None:
            return
        candidates = [event]
        for key in ("response", "message"):
            nested = event.get(key)
            if isinstance(nested, dict):
                candidates.append(nested)

        for candidate in candidates:
            gemini = candidate.get("usageMetadata")
            if (
                isinstance(gemini, dict)
                and (total := _token_count(gemini.get("totalTokenCount"))) is not None
            ):
                self._total = total
            usage = candidate.get("usage")
            if not isinstance(usage, dict):
                continue
            if (total := _token_count(usage.get("total_tokens"))) is not None:
                self._total = total

            input_tokens = usage.get("input_tokens", usage.get("prompt_tokens"))
            output_tokens = usage.get("output_tokens", usage.get("completion_tokens"))
            if (base := _token_count(input_tokens)) is not None:
                cached = (_token_count(usage.get("cache_creation_input_tokens")) or 0) + (
                    _token_count(usage.get("cache_read_input_tokens")) or 0
                )
                self._input = base + cached
            if (output := _token_count(output_tokens)) is not None and event.get(
                "type"
            ) != "message_start":
                self._output = output

    def _line_part(self, chunk: bytes, start: int, end: int) -> None:
        if start == end:
            return
        if self._lost_event:
            self._line[:] = b"!"
            return
        if len(self._line) + end - start > self._limit:
            self._lost_event = True
            # A nonempty sentinel lets the line ending be distinguished from a blank line.
            self._line[:] = b"!"
            self._data.clear()
            return
        self._line.extend(memoryview(chunk)[start:end])

    def _line_end(self) -> None:
        if self._first_line:
            self._line = self._line.removeprefix(b"\xef\xbb\xbf")
            self._first_line = False
        if not self._line:
            if not self._lost_event and (
                b'"usage"' in self._data or b'"usageMetadata"' in self._data
            ):
                self._observe(self._data)
            self._data.clear()
            self._lost_event = False
        elif not self._lost_event:
            field, _, value = self._line.partition(b":")
            if field == b"data":
                value = value.removeprefix(b" ")
                if len(self._data) + len(value) + 1 > self._limit:
                    self._lost_event = True
                    self._data.clear()
                else:
                    self._data.extend(value)
                    self._data.append(10)
        self._line.clear()

    def feed(self, raw_chunk: bytes) -> None:
        if self._sse:
            start = 0
            for match in _LINE_END.finditer(raw_chunk):
                end = match.start()
                if not (self._after_cr and start == end and raw_chunk[end] == 10):
                    self._line_part(raw_chunk, start, end)
                    self._line_end()
                self._after_cr = raw_chunk[end] == 13
                start = match.end()
            if start < len(raw_chunk):
                self._after_cr = False
                self._line_part(raw_chunk, start, len(raw_chunk))
        elif self._json:
            if len(self._data) + len(raw_chunk) <= self._limit:
                self._data.extend(raw_chunk)
            else:
                self._json = False
                self._data.clear()

    def finish(self) -> int | None:
        if self._json:
            self._observe(self._data)
        if self._total is not None:
            return self._total
        if self._input is not None and self._output is not None:
            return self._input + self._output
        return None
