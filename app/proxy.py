"""ASGI-to-HTTPX transport: replayable uploads, bounded error inspection, raw streams."""

import asyncio
import json
import logging
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass
from tempfile import SpooledTemporaryFile
from typing import BinaryIO
from urllib.parse import quote

import httpx
from starlette.types import Receive, Scope, Send

from .config import Settings
from .inspection import UsageObserver, detect, estimate
from .quota import Coordinator, QueueFull, QueueTimeout

LOG = logging.getLogger("gateway")
CHUNK_BYTES = 64 * 1024
ERROR_SEND_GRACE_SECONDS = 1.0
HOP_HEADERS = {
    b"connection",
    b"keep-alive",
    b"proxy-authenticate",
    b"proxy-authorization",
    b"proxy-connection",
    b"te",
    b"trailer",
    b"transfer-encoding",
    b"upgrade",
}
INSPECT_STATUSES = {429, 502, 503}

HeaderList = list[tuple[bytes, bytes]]


def end_to_end(headers: HeaderList) -> HeaderList:
    nominated = {
        part.strip().lower()
        for name, value in headers
        if name.lower() == b"connection"
        for part in value.split(b",")
    }
    if any(name.lower() == b"transfer-encoding" for name, _ in headers):
        # Incoming transfer coding took precedence; the outbound hop must reframe.
        nominated.add(b"content-length")
    return [
        (name.lower(), value)
        for name, value in headers
        if name.lower() not in HOP_HEADERS and name.lower() not in nominated
    ]


class ClientDisconnected(Exception):
    pass


class IncompleteStream(RuntimeError):
    """Terminate downstream framing without guessing whether it is safe to replay."""


class GatewayError(Exception):
    def __init__(self, status: int, code: str):
        self.status = status
        self.code = code
        super().__init__(code)


async def disk_io(function, *args):
    # A cancelled await must not close a spool while a thread is using it.
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await drain_tasks(task)
        raise


async def drain_tasks(*tasks: asyncio.Task) -> None:
    """Keep owned resources alive while cancelled children finish unwinding."""
    waiter = asyncio.gather(*tasks, return_exceptions=True)
    cancelled = False
    while not waiter.done():
        try:
            await asyncio.shield(waiter)
        except asyncio.CancelledError:
            cancelled = True
    if cancelled:
        raise asyncio.CancelledError


class Upload:
    def __init__(self, file: BinaryIO, memory_limit: int):
        self.file = file
        self.memory_limit = memory_limit
        self.size = 0

    async def append(self, chunk: bytes) -> None:
        self.size += len(chunk)
        if self.size > self.memory_limit:
            await disk_io(self.file.write, chunk)
        else:
            self.file.write(chunk)

    async def chunks(self) -> AsyncIterator[bytes]:
        if self.size > self.memory_limit:
            await disk_io(self.file.seek, 0)
            while chunk := await disk_io(self.file.read, CHUNK_BYTES):
                yield chunk
        else:
            self.file.seek(0)
            while chunk := self.file.read(CHUNK_BYTES):
                yield chunk


@dataclass(frozen=True)
class BufferedResponse:
    status: int
    headers: HeaderList
    data: bytes


class Downstream:
    def __init__(self, send: Send):
        self.send = send
        self.started = False
        self.pre_response_timeout: asyncio.Timeout | None = None
        self.saved_rejection: BufferedResponse | None = None

    async def start(self, status: int, headers: HeaderList) -> None:
        if self.pre_response_timeout is not None:
            self.pre_response_timeout.reschedule(None)
        self.started = True
        await self.send({"type": "http.response.start", "status": status, "headers": headers})

    async def chunk(self, data: bytes, *, more: bool) -> None:
        await self.send({"type": "http.response.body", "body": data, "more_body": more})

    async def complete(self, response: BufferedResponse) -> None:
        await self.start(response.status, response.headers)
        await self.chunk(response.data, more=False)

    async def terminal_error(self, response: BufferedResponse) -> None:
        # A deadline may already have expired, but allow a brief bounded flush
        # of the final failure rather than holding a slot on a stalled client.
        try:
            async with asyncio.timeout(ERROR_SEND_GRACE_SECONDS):
                await self.complete(response)
        except TimeoutError:
            raise IncompleteStream("gateway could not finish its terminal response") from None

    async def error(self, status: int, code: str) -> None:
        data = json.dumps({"error": {"type": code}}, separators=(",", ":")).encode()
        await self.terminal_error(
            BufferedResponse(
                status,
                [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(data)).encode("ascii")),
                ],
                data,
            )
        )


async def wait_for_disconnect(receive: Receive) -> None:
    while (await receive())["type"] != "http.disconnect":
        pass


async def peek_error(
    stream: AsyncIterator[bytes], limit: int, *, require_object: bool
) -> tuple[bytes, bytes | None]:
    """Stop reading once the limit or a definitely non-JSON 5xx body rules out replay."""
    prefix = bytearray()
    async for chunk in stream:
        if len(prefix) + len(chunk) > limit:
            return bytes(prefix), chunk
        if require_object:
            first = chunk.lstrip(b" \t\r\n")[:1]
            if first:
                # Retain potential UTF BOMs and UTF-16/32 JSON for the full decoder.
                if first not in (b"{", b"\xef", b"\xfe", b"\xff", b"\x00"):
                    return bytes(prefix), chunk
                require_object = False
        prefix.extend(chunk)
    return bytes(prefix), None


class OriginWithRawTarget(httpx.URL):
    """Keep HTTPX's fixed authority while bypassing its path normalization."""

    def __init__(self, origin: httpx.URL, target: bytes):
        super().__init__(origin)
        self.target = target

    @property
    def raw_path(self) -> bytes:
        return self.target


def request_target(scope: Scope) -> bytes:
    path = scope.get("raw_path")
    if path is None:
        path = quote(scope["path"], safe="/:@!$&'()*+,;=-._~").encode("ascii")
    if not path.startswith(b"/") and not (path == b"*" and scope["method"] == "OPTIONS"):
        raise GatewayError(400, "gateway_requires_origin_form")
    query = scope.get("query_string", b"")
    return path + b"?" + query if query else path


class Gateway:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.origin = httpx.URL(settings.upstream.base_url)
        queue = settings.queue
        self.coordinator = Coordinator(
            capacity=settings.rate_limit.capacity,
            concurrency=queue.max_concurrent_upstream_requests,
            pending=queue.max_pending_requests,
            spacing=queue.admission_spacing_seconds,
            fresh_priority_after=queue.fresh_priority_after_seconds,
            clock=lambda: asyncio.get_running_loop().time(),
        )
        self._intake_limit = queue.max_pending_requests + queue.max_concurrent_upstream_requests
        self.handling = 0
        self.backing_off = 0
        self.buffered = 0
        self.received = 0
        self.successful = 0
        self.rate_limit_rejections = 0
        self.recovered = 0
        self.retries = 0
        self.cancelled = 0
        self.unrecoverable = 0
        self.exposed_rate_limits = 0
        self.queue_wait_total = 0.0
        self.admissions = 0
        self.retry_wait_total = 0.0

    def metrics(self) -> dict:
        return {
            **self.coordinator.snapshot(),
            "received": self.received,
            "successful": self.successful,
            "handling": self.handling,
            "backing_off": self.backing_off,
            "buffered_request_bytes": self.buffered,
            "rate_limit_rejections": self.rate_limit_rejections,
            "recovered": self.recovered,
            "retries": self.retries,
            "cancelled": self.cancelled,
            "unrecoverable": self.unrecoverable,
            "exposed_rate_limits": self.exposed_rate_limits,
            "queue_wait_seconds_avg": self.queue_wait_total / max(1, self.admissions),
            "retry_wait_seconds_avg": self.retry_wait_total / max(1, self.retries),
        }

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1003})
            return
        self.received += 1
        downstream = Downstream(send)
        if scope["method"] == "CONNECT" or any(
            key.lower() == b"upgrade" for key, _ in scope["headers"]
        ):
            self.unrecoverable += 1
            await downstream.error(405, "unsupported_http_upgrade_or_tunnel")
            return
        settings = self.settings
        # Limit requests before body intake as well as in the admission scheduler.
        if self.handling - self.backing_off >= self._intake_limit:
            self.unrecoverable += 1
            await downstream.error(503, "gateway_queue_full")
            return

        self.handling += 1
        deadline = asyncio.get_running_loop().time() + settings.timeouts.overall_request_seconds
        try:
            memory_limit = settings.buffers.spool_memory_bytes
            with SpooledTemporaryFile(max_size=memory_limit, mode="w+b") as file:
                upload = Upload(file, memory_limit)
                try:
                    async with asyncio.timeout_at(deadline):
                        cost = await self.receive_upload(scope, receive, upload)
                except ClientDisconnected:
                    self.cancelled += 1
                except TimeoutError:
                    self.unrecoverable += 1
                    await downstream.error(504, "gateway_request_deadline")
                except (GatewayError, OSError) as exc:
                    self.unrecoverable += 1
                    if isinstance(exc, GatewayError):
                        await downstream.error(exc.status, exc.code)
                    else:
                        await downstream.error(503, "gateway_buffer_unavailable")
                else:
                    await self.serve_connected(scope, receive, downstream, upload, cost, deadline)
                finally:
                    self.buffered -= upload.size
        finally:
            self.handling -= 1

    async def receive_upload(self, scope: Scope, receive: Receive, upload: Upload) -> int:
        settings = self.settings
        headers = httpx.Headers(scope["headers"])
        preview: bytearray | None = None
        if (
            settings.rate_limit.capacity is not None
            and headers.get("content-encoding", "identity").lower() == "identity"
        ):
            preview = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                raise ClientDisconnected
            chunk = message.get("body", b"")
            if chunk:
                if upload.size + len(chunk) > settings.buffers.max_body_bytes:
                    raise GatewayError(413, "gateway_request_body_too_large")
                if self.buffered + len(chunk) > settings.buffers.max_buffered_bytes:
                    raise GatewayError(503, "gateway_buffer_full")
                self.buffered += len(chunk)
                await upload.append(chunk)
                if preview is not None:
                    if len(preview) + len(chunk) > settings.buffers.estimate_bytes:
                        preview = None
                    else:
                        preview.extend(chunk)
            if not message.get("more_body", False):
                break
        if settings.rate_limit.capacity is None or upload.size == 0:
            return 0
        return estimate(
            upload.size,
            bytes(preview) if preview is not None else None,
            settings.rate_limit.default_output_tokens,
        )

    async def serve_connected(
        self,
        scope: Scope,
        receive: Receive,
        downstream: Downstream,
        upload: Upload,
        cost: int,
        deadline: float,
    ) -> None:
        work = asyncio.create_task(self.forward(scope, downstream, upload, cost, deadline))
        disconnect = asyncio.create_task(wait_for_disconnect(receive))
        try:
            done, _ = await asyncio.wait({work, disconnect}, return_when=asyncio.FIRST_COMPLETED)
            if work in done:
                await work
            else:
                await disconnect
                self.cancelled += 1
        finally:
            for task in (work, disconnect):
                if not task.done():
                    task.cancel()
            await drain_tasks(work, disconnect)

    async def forward(
        self,
        scope: Scope,
        downstream: Downstream,
        upload: Upload,
        cost: int,
        deadline: float,
    ) -> None:
        try:
            async with asyncio.timeout_at(deadline) as timeout:
                downstream.pre_response_timeout = timeout
                try:
                    await self.attempts(scope, downstream, upload, cost, deadline)
                    return
                finally:
                    downstream.pre_response_timeout = None
        except QueueFull:
            status, code = 503, "gateway_queue_full"
        except QueueTimeout:
            status, code = 503, "gateway_queue_timeout"
        except GatewayError as exc:
            status, code = exc.status, exc.code
        except (TimeoutError, httpx.TimeoutException):
            status, code = 504, "gateway_request_deadline_or_upstream_timeout"
        except (httpx.HTTPError, httpx.InvalidURL):
            status, code = 502, "gateway_upstream_transport_error"
        except OSError:
            status, code = 503, "gateway_buffer_unavailable"

        self.unrecoverable += 1
        if downstream.started:
            LOG.warning("gateway_failure code=%s response_started=true", code)
            raise IncompleteStream("gateway could not finish upstream stream") from None
        if downstream.saved_rejection is not None:
            await downstream.terminal_error(downstream.saved_rejection)
            self.exposed_rate_limits += 1
        else:
            await downstream.error(status, code)

    async def attempts(
        self,
        scope: Scope,
        downstream: Downstream,
        upload: Upload,
        cost: int,
        deadline: float,
    ) -> None:
        settings = self.settings
        clock = self.coordinator.clock
        client: httpx.AsyncClient = scope["app"].state.upstream_client
        target = request_target(scope)
        headers = [(name, value) for name, value in end_to_end(scope["headers"]) if name != b"host"]
        not_before = 0.0
        rejected_at = 0.0
        shared_wait = False
        jitter = 0.0
        for attempt in range(1, settings.retry.max_attempts + 1):
            # A shared cooldown blocks everyone, but a retry's jitter must not.
            if (not shared_wait or jitter > 0) and (remaining := not_before - clock()) > 0:
                # Retain a separate, bounded pool of uploads for delayed retries.
                if self.backing_off >= self._intake_limit:
                    raise QueueFull
                self.backing_off += 1
                try:
                    # Event-loop timers can wake before the requested time.
                    while remaining > 0:
                        await asyncio.sleep(remaining)
                        remaining = not_before - clock()
                finally:
                    self.backing_off -= 1
            queued_at = clock()
            wait_started_at = rejected_at if shared_wait else queued_at
            permit = await self.coordinator.acquire(
                cost,
                deadline=min(deadline, wait_started_at + settings.queue.max_wait_seconds),
                not_before=not_before,
                priority=attempt - 1,
            )
            admitted = clock()
            self.admissions += 1
            self.queue_wait_total += admitted - queued_at
            if attempt > 1:
                self.retries += 1
                self.retry_wait_total += admitted - rejected_at
                LOG.info("upstream_retry attempt=%d", attempt)

            downstream.saved_rejection = None
            response: httpx.Response | None = None
            actual = None
            rejected = False
            try:
                request = httpx.Request(
                    scope["method"],
                    self.origin,
                    headers=headers,
                    content=upload.chunks() if upload.size else None,
                )
                request.url = OriginWithRawTarget(self.origin, target)
                request.method = scope["method"]
                try:
                    response = await client.send(request, stream=True, follow_redirects=False)
                except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
                    actual = 0  # No inference request was transmitted. Do not replay it.
                    raise
                raw_headers = end_to_end(response.headers.raw)
                status = response.status_code
                stream = response.aiter_raw()

                media_type = response.headers.get("content-type", "").partition(";")[0]
                if status in INSPECT_STATUSES and media_type.strip().lower() != "text/event-stream":
                    body, passthrough_chunk = await peek_error(
                        stream,
                        settings.buffers.error_bytes,
                        require_object=status != 429
                        and response.headers.get("content-encoding", "identity").strip().lower()
                        in ("", "identity"),
                    )
                    rejection = (
                        detect(status, response.headers, body, limit=settings.buffers.error_bytes)
                        if passthrough_chunk is None
                        else None
                    )
                    if rejection is None:
                        await downstream.start(status, raw_headers)
                        if body:
                            await downstream.chunk(body, more=True)
                        if passthrough_chunk is not None:
                            await downstream.chunk(passthrough_chunk, more=True)
                            async for chunk in stream:
                                await downstream.chunk(chunk, more=True)
                        await downstream.chunk(b"", more=False)
                        self.unrecoverable += 1
                        return

                    rejected = True
                    self.rate_limit_rejections += 1
                    rejected_at = clock()
                    delay = rejection.delay
                    if delay is None:
                        delay = min(
                            settings.retry.initial_backoff_seconds * (2 ** (attempt - 1)),
                            settings.retry.max_fallback_backoff_seconds,
                        )
                    jitter = settings.retry.jitter_seconds * (1.0 - random.random())
                    not_before = rejected_at + delay + jitter
                    shared_wait = (
                        settings.rate_limit.enabled
                        and settings.rate_limit.shared_cooldown
                        and rejection.shared_quota
                    )
                    if shared_wait:
                        self.coordinator.cooldown(rejected_at + delay)
                    LOG.warning(
                        "upstream_rate_limit status=%d attempt=%d delay_seconds=%.3f queued=%d",
                        status,
                        attempt,
                        delay,
                        self.coordinator.snapshot()["queued"],
                    )
                    stored = BufferedResponse(status, raw_headers, body)
                    retry_deadline = deadline
                    if shared_wait:
                        retry_deadline = min(
                            deadline, rejected_at + settings.queue.max_wait_seconds
                        )
                    if (
                        not settings.retry.enabled
                        or attempt >= settings.retry.max_attempts
                        or not_before >= retry_deadline
                    ):
                        await downstream.complete(stored)
                        self.exposed_rate_limits += 1
                        self.unrecoverable += 1
                        return
                    downstream.saved_rejection = stored
                    continue

                successful = 200 <= status < 300
                observer = (
                    UsageObserver(response.headers, settings.buffers.usage_bytes)
                    if successful and settings.rate_limit.capacity is not None
                    else None
                )
                await downstream.start(status, raw_headers)
                async for chunk in stream:
                    await downstream.chunk(chunk, more=True)
                    if observer is not None:
                        observer.feed(chunk)
                if observer is not None:
                    actual = observer.finish()
                await downstream.chunk(b"", more=False)
                if successful:
                    self.successful += 1
                    if attempt > 1:
                        self.recovered += 1
                        LOG.info("upstream_rate_limit_recovered attempts=%d", attempt)
                elif status >= 400:
                    self.unrecoverable += 1
                return
            finally:
                try:
                    if response is not None:
                        await response.aclose()
                finally:
                    permit.release(actual, rejected=rejected)
