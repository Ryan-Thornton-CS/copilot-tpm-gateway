import asyncio
from io import BytesIO
from threading import Event
from types import SimpleNamespace

import httpx
import pytest

from app import proxy
from app.config import Settings


@pytest.mark.parametrize(
    ("error", "charged"),
    [
        (httpx.ConnectError, 0),
        (httpx.PoolTimeout, 0),
        (httpx.ConnectTimeout, 0),
        (httpx.ReadTimeout, 540_000),
    ],
)
async def test_charge_only_if_provider_may_have_received_request(error, charged):
    calls = 0

    async def fail(request):
        nonlocal calls
        calls += 1
        raise error("fixture failure", request=request)

    async def send(message):
        pass

    gateway = proxy.Gateway(
        Settings.model_validate(
            {
                "upstream": {"base_url": "https://example.invalid"},
                "rate_limit": {"proactive_throttling": True},
            }
        )
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(fail)) as client:
        scope = {
            "app": SimpleNamespace(state=SimpleNamespace(upstream_client=client)),
            "headers": [],
            "method": "POST",
            "raw_path": b"/model",
        }
        upload = proxy.Upload(BytesIO(), 1024)
        await upload.append(b"{}")
        await gateway.forward(
            scope, proxy.Downstream(send), upload, 540_000, gateway.coordinator.clock() + 2
        )
    assert calls == 1
    assert gateway.metrics()["estimated_tokens"] == charged


async def test_early_backoff_wakeup_does_not_drop_retry_when_queue_is_full(monkeypatch):
    gateway = proxy.Gateway(
        Settings.model_validate(
            {
                "upstream": {"base_url": "https://example.invalid"},
                "rate_limit": {
                    "proactive_throttling": True,
                    "tokens_per_minute": 10,
                    "safety_headroom_percent": 0,
                },
                "queue": {"max_concurrent_upstream_requests": 2, "max_pending_requests": 1},
            }
        )
    )
    coordinator = gateway.coordinator
    now = coordinator.clock()
    deadline = now + 10
    coordinator.clock = lambda: now
    active = await coordinator.acquire(6, deadline=deadline)
    fresh = None
    real_sleep = asyncio.sleep
    sleeps = []
    statuses = []

    async def upstream(request):
        nonlocal fresh
        if fresh is None:
            fresh = asyncio.create_task(coordinator.acquire(6, deadline=deadline))
            await real_sleep(0)
            return httpx.Response(
                502,
                stream=httpx.ByteStream(
                    b'{"code":"tokens_per_minute_exceeded","retry_after_seconds":2}'
                ),
            )
        return httpx.Response(200, stream=httpx.ByteStream(b"ok"))

    async def sleep_at_most_one_second(seconds):
        nonlocal now
        assert gateway.backing_off == 1
        assert coordinator.snapshot()["queued"] == 1
        sleeps.append(seconds)
        now += min(1, seconds)

    async def send(message):
        if message["type"] == "http.response.start":
            statuses.append(message["status"])

    monkeypatch.setattr(proxy.asyncio, "sleep", sleep_at_most_one_second)
    try:
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            scope = {
                "app": SimpleNamespace(state=SimpleNamespace(upstream_client=client)),
                "headers": [],
                "method": "POST",
                "raw_path": b"/model",
            }
            await gateway.forward(
                scope, proxy.Downstream(send), proxy.Upload(BytesIO(), 1024), 4, deadline
            )
    finally:
        if fresh is not None:
            fresh.cancel()
            await asyncio.gather(fresh, return_exceptions=True)
        active.release()

    assert statuses == [200]
    assert sleeps == [2, 1]
    assert gateway.backing_off == 0


def test_transfer_coding_does_not_forward_stale_content_length():
    assert proxy.end_to_end(
        [
            (b"Transfer-Encoding", b"chunked"),
            (b"Content-Length", b"500"),
            (b"Content-Encoding", b"gzip"),
        ]
    ) == [(b"content-encoding", b"gzip")]


async def test_repeated_cancellation_waits_for_disk_worker_to_release_spool():
    entered = Event()
    release = Event()

    def disk_write():
        entered.set()
        release.wait(timeout=3)

    writer = asyncio.create_task(proxy.disk_io(disk_write))
    try:
        assert await asyncio.to_thread(entered.wait, 2)
        writer.cancel()
        await asyncio.sleep(0)
        writer.cancel()
        await asyncio.sleep(0)
        assert not writer.done()
    finally:
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(writer, 2)


async def test_terminal_error_does_not_wait_indefinitely_for_downstream(monkeypatch):
    messages = []

    async def stalled_send(message):
        messages.append(message)
        if message["type"] == "http.response.body":
            await asyncio.Future()

    monkeypatch.setattr(proxy, "ERROR_SEND_GRACE_SECONDS", 0.01)
    downstream = proxy.Downstream(stalled_send)
    with pytest.raises(proxy.IncompleteStream):
        await downstream.error(504, "gateway_request_deadline")
    assert messages[0]["status"] == 504
    assert downstream.started
