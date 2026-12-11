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
