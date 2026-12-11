import asyncio
from threading import Event

import pytest

from app import proxy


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
