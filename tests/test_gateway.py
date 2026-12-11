import asyncio
import gzip
import json
import socket
from collections import Counter
from contextlib import asynccontextmanager, nullcontext
from itertools import pairwise
from random import Random
from time import monotonic

import httpx
import pytest
import uvicorn

from app.config import Settings
from app.main import create_app

pytestmark = pytest.mark.asyncio

TPM_ERROR = {
    "type": "rate_limit_exceeded",
    "message": "Tokens per minute burst limit exceeded: 600000/600000 tokens active.  Please pace your requests",
    "param": None,
    "code": "tokens_per_minute_exceeded",
    "retry_after_seconds": 15,
}


class TestServer(uvicorn.Server):
    __test__ = False

    def capture_signals(self):
        return nullcontext()

    def install_signal_handlers(self):
        pass  # Uvicorn versions predating capture_signals still support this hook.


@asynccontextmanager
async def serve_http(app):
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{listener.getsockname()[1]}"
        server = TestServer(
            uvicorn.Config(
                app,
                interface="asgi3",
                http="h11",
                lifespan="auto",
                access_log=False,
                date_header=False,
                server_header=False,
                timeout_graceful_shutdown=1,
            )
        )
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        await task
                        raise RuntimeError("Test HTTP server exited before startup")
                    await asyncio.sleep(0.005)
            yield url
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, 5)


@asynccontextmanager
async def gateway(upstream, **overrides):
    async with serve_http(upstream) as url:
        settings = {
            "upstream": {"base_url": url},
            "retry": {"initial_backoff_seconds": 0.05},
            "queue": {"max_wait_seconds": 2},
            "timeouts": {"overall_request_seconds": 4},
        }
        for section, values in overrides.items():
            settings.setdefault(section, {}).update(values)
        async with (
            serve_http(create_app(Settings.model_validate(settings))) as gateway_url,
            httpx.AsyncClient(
                base_url=gateway_url,
                trust_env=False,
                timeout=25,
                limits=httpx.Limits(max_connections=128),
            ) as client,
        ):
            yield client


async def request_body(receive):
    chunks = []
    while True:
        message = await receive()
        assert message["type"] == "http.request"
        chunks.append(message.get("body", b""))
        if not message.get("more_body"):
            return b"".join(chunks)


async def respond(send, status=200, body=b"ok", headers=()):
    await send({"type": "http.response.start", "status": status, "headers": list(headers)})
    await send({"type": "http.response.body", "body": body})


async def json_response(send, status, body, headers=()):
    await respond(
        send, status, json.dumps(body).encode(), ((b"content-type", b"application/json"), *headers)
    )


async def metrics_when(client, **expected):
    async with asyncio.timeout(3):
        while True:
            response = await client.get("/_gateway/metrics")
            assert response.status_code == 200
            metrics = response.json()
            if all(metrics.get(key) == value for key, value in expected.items()):
                return metrics
            await asyncio.sleep(0.005)


async def test_pass_through_preserves_method_target_payload_and_end_to_end_headers():
    original = b'{  "model": "exact-model", "n": 1, "messages": [] }\n'
    compressed = gzip.compress(b'{  "answer": "unmodified" }\n')
    observed = []

    async def upstream(scope, receive, send):
        body = await request_body(receive)
        observed.append((scope, body))
        await respond(
            send,
            201,
            compressed,
            (
                (b"content-type", b"application/json"),
                (b"content-encoding", b"gzip"),
                (b"content-length", str(len(compressed)).encode()),
                (b"set-cookie", b"demo-a=1; Path=/"),
                (b"set-cookie", b"demo-b=2; Path=/"),
                (b"server", b"fixture-server"),
                (b"x-provider-header", b"unchanged"),
                (b"connection", b"x-provider-hop"),
                (b"x-provider-hop", b"remove-me"),
            ),
        )

    async with gateway(upstream) as client:
        async with client.stream(
            "PATCH",
            "/v1/models/family%2fitem/%41?tag=a%2b&tag=a+b&blank=&flag",
            content=original,
            headers={
                "Host": "caller.invalid",
                "Authorization": "Bearer fake-client-key",
                "Api-Key": "second-fake-client-key",
                "Content-Type": "application/json",
                "Connection": "x-client-hop",
                "X-Client-Hop": "remove-me",
                "X-Client-End-To-End": "unchanged",
            },
        ) as response:
            wire_payload = b"".join([chunk async for chunk in response.aiter_raw()])
        assert response.status_code == 201
        assert wire_payload == compressed
        assert response.headers["content-encoding"] == "gzip"
        assert response.headers["content-length"] == str(len(compressed))
        assert response.headers.get_list("set-cookie") == ["demo-a=1; Path=/", "demo-b=2; Path=/"]
        assert response.headers.get_list("server") == ["fixture-server"]
        assert response.headers["x-provider-header"] == "unchanged"
        assert "x-provider-hop" not in response.headers
        assert (await client.get("/_gateway/health")).status_code == 200

    [(scope, body)] = observed
    headers = dict(scope["headers"])
    assert scope["method"] == "PATCH"
    assert scope["raw_path"] == b"/v1/models/family%2fitem/%41"
    assert scope["query_string"] == b"tag=a%2b&tag=a+b&blank=&flag"
    assert body == original
    assert headers[b"authorization"] == b"Bearer fake-client-key"
    assert headers[b"api-key"] == b"second-fake-client-key"
    assert headers[b"x-client-end-to-end"] == b"unchanged"
    assert headers[b"host"].startswith(b"127.0.0.1:")
    assert b"x-client-hop" not in headers


async def test_raw_http_preserves_dot_segments_and_case_sensitive_extension_method():
    observed = []

    async def upstream(scope, receive, send):
        observed.append((scope["method"], scope["raw_path"], scope["query_string"]))
        assert await request_body(receive) == b""
        await respond(send)

    async with gateway(upstream) as client:
        reader, writer = await asyncio.open_connection(client.base_url.host, client.base_url.port)
        try:
            writer.write(
                b"CoPiLoT-Ping /a/../b/%2f?foo=%2B&foo= HTTP/1.1\r\n"
                b"Host: localhost\r\nConnection: close\r\n\r\n"
            )
            await writer.drain()
            assert (await asyncio.wait_for(reader.read(), 2)).startswith(b"HTTP/1.1 200 ")
        finally:
            writer.close()
            await writer.wait_closed()
    assert observed == [("CoPiLoT-Ping", b"/a/../b/%2f", b"foo=%2B&foo=")]


async def test_pooled_connection_does_not_inject_cookies_from_another_client():
    incoming_cookies = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        incoming_cookies.append(dict(scope["headers"]).get(b"cookie"))
        await respond(send, headers=((b"set-cookie", b"fixture_session=random; Path=/"),))

    async with gateway(upstream) as client:
        first = await client.request("POST", "/first", headers={"Cookie": "caller=first"})
        second = await client.send(httpx.Request("POST", client.base_url.join("/second")))
        assert first.status_code == second.status_code == 200
    assert incoming_cookies == [b"caller=first", None]


async def test_malformed_redirect_is_forwarded_without_gateway_interpretation():
    async def upstream(scope, receive, send):
        await request_body(receive)
        await respond(
            send,
            302,
            b"provider redirect",
            ((b"location", b"https://gateway.test:NaN/redirected"),),
        )

    async with gateway(upstream) as client:
        reader, writer = await asyncio.open_connection(client.base_url.host, client.base_url.port)
        try:
            writer.write(b"GET /model HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            await writer.drain()
            raw = await asyncio.wait_for(reader.read(), 2)
        finally:
            writer.close()
            await writer.wait_closed()
    assert raw.startswith(b"HTTP/1.1 302 ")
    assert b"location: https://gateway.test:NaN/redirected\r\n" in raw
    assert b"provider redirect" in raw


async def test_operational_routes_reserve_only_the_exact_raw_paths():
    async def upstream(scope, receive, send):
        await request_body(receive)
        await respond(send, body=scope["raw_path"])

    async with gateway(upstream) as client:
        assert (await client.get("/_gateway/health")).json() == {"status": "ok"}
        for path in ("/%5fgateway/health", "/_gateway/health/"):
            response = await client.get(path)
            assert response.status_code == 200
            assert response.content == path.encode()


async def test_spooled_chunked_compressed_request_replays_original_bytes():
    compressed = gzip.compress(Random(17).randbytes(128 * 1024))
    observed = []

    async def chunks():
        for start in range(0, len(compressed), 8192):
            yield compressed[start : start + 8192]

    async def upstream(scope, receive, send):
        observed.append((await request_body(receive), dict(scope["headers"])[b"content-encoding"]))
        if len(observed) == 1:
            await json_response(send, 429, {"retry_after_seconds": 0.02})
        else:
            await respond(send)

    async with gateway(upstream, buffers={"spool_memory_bytes": 64}) as client:
        response = await client.post(
            "/v1/inference", content=chunks(), headers={"Content-Encoding": "gzip"}
        )
        assert response.status_code == 200
    assert observed == [(compressed, b"gzip"), (compressed, b"gzip")]


async def test_error_above_inspection_limit_preserves_every_byte_without_replay():
    payload = b'{"message":"' + b"z" * (128 * 1024) + b'"}\n'
    paths = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        paths.append(scope["path"])
        await respond(send, 502, payload, ((b"content-type", b"application/json"),))

    async with gateway(upstream, buffers={"error_bytes": 128}) as client:
        response = await client.post("/v1/inference")
        assert response.status_code == 502
        assert response.content == payload
    assert paths == ["/v1/inference"]


async def test_exact_502_tpm_rejection_waits_at_least_15_seconds_then_replays_original():
    original = b'{"model": "unmodified", "messages": [{"content": "test fixture"}]}\n'
    auth_headers = {
        b"authorization": b"Bearer fixture-only",
        b"api-key": b"fixture-azure-key",
        b"x-api-key": b"fixture-custom-key",
    }
    observed = []
    observed_auth = []
    rejected_at = None

    async def upstream(scope, receive, send):
        nonlocal rejected_at
        body = await request_body(receive)
        observed.append((scope["raw_path"], scope["query_string"], body, monotonic()))
        observed_auth.append(
            {name: value for name, value in scope["headers"] if name in auth_headers}
        )
        if len(observed) == 1:
            rejected_at = monotonic()
            await json_response(send, 502, TPM_ERROR)
        else:
            await respond(send, body=b'{"result":"successful inference"}\n')

    async with gateway(
        upstream, queue={"max_wait_seconds": 20}, timeouts={"overall_request_seconds": 22}
    ) as client:
        response = await client.post(
            "/v1/chat/completions?opaque=1", content=original, headers=auth_headers
        )
        assert response.status_code == 200
        assert response.content == b'{"result":"successful inference"}\n'
        metrics = await metrics_when(
            client,
            received=1,
            successful=1,
            rate_limit_rejections=1,
            recovered=1,
            retries=1,
            exposed_rate_limits=0,
        )
        assert metrics["retry_wait_seconds_avg"] >= 15

    assert len(observed) == 2
    assert observed_auth == [auth_headers, auth_headers]
    first, second = observed
    assert first[:3] == second[:3] == (b"/v1/chat/completions", b"opaque=1", original)
    assert rejected_at is not None
    assert second[3] - rejected_at >= 15


async def test_nested_dynamic_delays_and_consecutive_429_502_rejections():
    attempts = []
    delays = (0.06, 0.16)

    async def upstream(scope, receive, send):
        await request_body(receive)
        attempts.append(monotonic())
        if len(attempts) <= 2:
            rejection_index = len(attempts) - 1
            await json_response(
                send,
                (429, 502)[rejection_index],
                {
                    "error": {
                        "code": "tokens_per_minute_exceeded",
                        "retry_after_seconds": delays[rejection_index],
                    },
                },
            )
        else:
            await respond(send)

    async with gateway(upstream) as client:
        response = await client.post("/v1/responses", content=b"original")
        assert response.status_code == 200
        await metrics_when(client, rate_limit_rejections=2, recovered=1, retries=2)

    first, second, third = attempts
    assert second - first >= delays[0]
    assert third - second >= delays[1]


@pytest.mark.parametrize(
    "status,error", [(429, b""), (503, b'{"error":{"type":"overloaded_error"}}')]
)
async def test_confirmed_rejection_without_provider_delay_uses_fallback(status, error):
    attempts = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        attempts.append(monotonic())
        if len(attempts) == 1:
            await respond(send, status, error, ((b"content-type", b"application/json"),))
        else:
            await respond(send)

    async with gateway(upstream) as client:
        assert (await client.post("/v1/messages")).status_code == 200
    first, second = attempts
    assert second - first >= 0.05


async def test_provider_cooldown_shared_by_new_clients_and_retry_admissions_are_paced():
    calls = []
    rejected_at = None

    async def upstream(scope, receive, send):
        nonlocal rejected_at
        await request_body(receive)
        calls.append((scope["path"], monotonic()))
        if len(calls) == 1:
            rejected_at = monotonic()
            await json_response(send, 502, {**TPM_ERROR, "retry_after_seconds": 0.35})
        else:
            await respond(send)

    async with gateway(
        upstream,
        rate_limit={"shared_cooldown": True},
        queue={"admission_spacing_seconds": 0.04},
    ) as client:
        retrying = asyncio.create_task(client.post("/original"))
        try:
            await metrics_when(client, rate_limit_rejections=1)
            others = await asyncio.gather(*(client.post(f"/client/{i}") for i in range(5)))
            assert all(response.status_code == 200 for response in [await retrying, *others])
        finally:
            if not retrying.done():
                retrying.cancel()
                await asyncio.gather(retrying, return_exceptions=True)

    assert Counter(path for path, _ in calls) == {
        "/original": 2,
        **{f"/client/{i}": 1 for i in range(5)},
    }
    assert rejected_at is not None
    re_admissions = [when for _, when in calls[1:]]
    assert min(re_admissions) - rejected_at >= 0.35
    assert min(right - left for left, right in pairwise(re_admissions)) >= 0.025


async def test_eligible_tpm_retries_pass_new_requests_and_keep_fifo_within_priority():
    calls = []
    started = {name: asyncio.Event() for name in ("a", "b", "c", "d")}
    release = {name: asyncio.Event() for name in started}
    delays = {"a": 1.5, "b": 0.25}
    rejected_at = {}
    retried_at = {}

    async def upstream(scope, receive, send):
        await request_body(receive)
        name = scope["path"].removeprefix("/")
        first = name not in calls
        calls.append(name)
        if first and name in started:
            started[name].set()
            await release[name].wait()
        if first and name in delays:
            rejected_at[name] = monotonic()
            await json_response(
                send,
                502 if name == "a" else 429,
                {**TPM_ERROR, "retry_after_seconds": delays[name]},
            )
        else:
            if name in delays:
                retried_at[name] = monotonic()
            await respond(send)

    async with gateway(
        upstream,
        queue={"max_concurrent_upstream_requests": 2, "max_wait_seconds": 4},
        timeouts={"overall_request_seconds": 8},
    ) as client:
        tasks = {}
        try:
            for name in ("a", "b"):
                tasks[name] = asyncio.create_task(client.post(f"/{name}"))
                await asyncio.wait_for(started[name].wait(), 2)
            for queued, name in enumerate(("c", "d", "e"), start=1):
                tasks[name] = asyncio.create_task(client.post(f"/{name}"))
                await metrics_when(client, queued=queued)

            # Each rejection frees a slot immediately for work already queued.
            for rejected, next_up in (("a", "c"), ("b", "d")):
                release[rejected].set()
                await asyncio.wait_for(started[next_up].wait(), 2)

            # E was already queued, but both ready retries take priority over it.
            # B's shorter delay lets it queue before A within the retry tier.
            await metrics_when(client, queued=3, rate_limit_rejections=2, cooldown_seconds=0)
            release["c"].set()
            responses = await asyncio.gather(*(tasks[name] for name in ("a", "b", "c", "e")))
            assert all(response.status_code == 200 for response in responses)
            release["d"].set()
            assert (await tasks["d"]).status_code == 200
        finally:
            for gate in release.values():
                gate.set()
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)

    assert calls == ["a", "b", "c", "d", "b", "a", "e"]
    for name, delay in delays.items():
        assert retried_at[name] - rejected_at[name] >= delay


async def test_immediate_retry_has_priority_even_when_the_pending_queue_is_full():
    send_rejection = asyncio.Event()
    calls = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        calls.append(scope["path"])
        if len(calls) == 1:
            await send_rejection.wait()
            await json_response(send, 502, {**TPM_ERROR, "retry_after_seconds": 0})
        else:
            await respond(send)

    async with gateway(
        upstream, queue={"max_concurrent_upstream_requests": 1, "max_pending_requests": 1}
    ) as client:
        original = asyncio.create_task(client.post("/original"))
        await metrics_when(client, active=1)
        fresh = asyncio.create_task(client.post("/fresh"))
        try:
            await metrics_when(client, queued=1)
            send_rejection.set()
            assert [response.status_code for response in await asyncio.gather(original, fresh)] == [
                200,
                200,
            ]
        finally:
            send_rejection.set()
            original.cancel()
            fresh.cancel()
            await asyncio.gather(original, fresh, return_exceptions=True)
    assert calls == ["/original", "/original", "/fresh"]


async def test_local_backoff_has_a_separate_bounded_capacity():
    rejection = {**TPM_ERROR, "retry_after_seconds": 10}
    headers = ((b"x-provider-rejection", b"true"),)

    async def upstream(scope, receive, send):
        await request_body(receive)
        if scope["path"].startswith("/reject"):
            await json_response(send, 502, rejection, headers)
        else:
            await respond(send)

    async with gateway(
        upstream,
        queue={"max_pending_requests": 1, "max_concurrent_upstream_requests": 1},
        timeouts={"overall_request_seconds": 15},
    ) as client:
        sleepers = []
        try:
            for count in (1, 2):
                sleepers.append(asyncio.create_task(client.post(f"/reject/{count}")))
                await metrics_when(client, backing_off=count, active=0, queued=0)

            assert (await client.post("/fresh")).status_code == 200
            overflow = await client.post("/reject/overflow")
            assert overflow.status_code == 502
            assert overflow.content == json.dumps(rejection).encode()
            assert overflow.headers["x-provider-rejection"] == "true"
            await metrics_when(client, backing_off=2, exposed_rate_limits=1, retries=0)
        finally:
            for request in sleepers:
                request.cancel()
            await asyncio.gather(*sleepers, return_exceptions=True)
        await metrics_when(client, backing_off=0, handling=0, cancelled=2)


async def test_shared_cooldown_does_not_block_fresh_requests_through_retry_jitter(monkeypatch):
    monkeypatch.setattr("app.proxy.random.random", lambda: 0.0)
    cooldown = 0.1
    jitter = 0.5
    send_rejection = asyncio.Event()
    calls = []
    rejected_at = 0.0

    async def upstream(scope, receive, send):
        nonlocal rejected_at
        await request_body(receive)
        calls.append((scope["path"], monotonic()))
        if len(calls) == 1:
            await send_rejection.wait()
            rejected_at = monotonic()
            await json_response(send, 502, {**TPM_ERROR, "retry_after_seconds": cooldown})
        else:
            await respond(send)

    async with gateway(
        upstream,
        rate_limit={"shared_cooldown": True},
        retry={"jitter_seconds": jitter},
        queue={"max_concurrent_upstream_requests": 1},
    ) as client:
        tasks = [asyncio.create_task(client.post("/original"))]
        try:
            await metrics_when(client, active=1)
            tasks.append(asyncio.create_task(client.post("/fresh")))
            await metrics_when(client, queued=1)
            send_rejection.set()
            assert [response.status_code for response in await asyncio.gather(*tasks)] == [200, 200]
        finally:
            send_rejection.set()
            for request in tasks:
                request.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    assert [path for path, _ in calls] == ["/original", "/fresh", "/original"]
    assert calls[1][1] - rejected_at >= cooldown
    assert calls[2][1] - rejected_at >= cooldown + jitter


async def test_overloaded_503_waits_outside_admission_queue():
    calls = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        calls.append((scope["path"], monotonic()))
        if len(calls) == 1:
            await json_response(send, 503, {"type": "overloaded_error", "retry_after_seconds": 0.5})
        else:
            await respond(send)

    async with gateway(upstream, queue={"max_wait_seconds": 0.2}) as client:
        original = asyncio.create_task(client.post("/original"))
        try:
            metrics = await metrics_when(client, rate_limit_rejections=1)
            assert metrics["cooldown_seconds"] == 0
            assert metrics["queued"] == 0
            assert (await client.post("/other")).status_code == 200
            assert (await original).status_code == 200
        finally:
            original.cancel()
            await asyncio.gather(original, return_exceptions=True)
    assert [path for path, _ in calls] == ["/original", "/other", "/original"]
    assert calls[-1][1] - calls[0][1] >= 0.5


@pytest.mark.parametrize("incremental", [False, True])
async def test_sse_429_is_forwarded_without_replay(incremental):
    finish = asyncio.Event()
    if not incremental:
        finish.set()
    first = b'event: error\r\ndata: {"error":{"code":"insufficient_quota"}}\r\n\r\n'
    last = b": end\r\n\r\n"
    content_type = b"Text/Event-Stream; charset=utf-8"
    attempts = 0

    async def upstream(scope, receive, send):
        nonlocal attempts
        await request_body(receive)
        attempts += 1
        await send(
            {
                "type": "http.response.start",
                "status": 429,
                "headers": [(b"content-type", content_type), (b"retry-after", b"0")],
            }
        )
        await send({"type": "http.response.body", "body": first, "more_body": True})
        await finish.wait()
        await send({"type": "http.response.body", "body": last})

    async with gateway(upstream) as client:
        try:
            async with asyncio.timeout(2), client.stream("POST", "/model") as response:
                assert response.status_code == 429
                assert response.headers["content-type"].encode() == content_type
                assert response.headers["retry-after"] == "0"
                seen = bytearray()
                async for chunk in response.aiter_raw():
                    seen.extend(chunk)
                    if len(seen) >= len(first):
                        finish.set()
                assert seen == first + last
        finally:
            finish.set()
        await metrics_when(client, active=0, retries=0, rate_limit_rejections=0)
    assert attempts == 1


async def test_non_json_502_is_forwarded_before_upstream_finishes():
    finish = asyncio.Event()
    first = b"ordinary upstream failure"

    async def upstream(scope, receive, send):
        await request_body(receive)
        await send({"type": "http.response.start", "status": 502, "headers": []})
        await send({"type": "http.response.body", "body": first, "more_body": True})
        await finish.wait()
        await send({"type": "http.response.body", "body": b" (details)"})

    async with gateway(upstream) as client:
        try:
            async with asyncio.timeout(2), client.stream("POST", "/model") as response:
                assert response.status_code == 502
                chunks = response.aiter_raw()
                received = bytearray()
                while len(received) < len(first):
                    received.extend(await anext(chunks))
                assert received == first
                finish.set()
                assert b"".join([chunk async for chunk in chunks]) == b" (details)"
        finally:
            finish.set()


async def test_proactive_reservation_blocks_then_usage_reconciliation_releases_capacity():
    first_started = asyncio.Event()
    complete_first = asyncio.Event()
    attempts = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        attempts.append(scope["path"])
        if len(attempts) == 1:
            first_started.set()
            await complete_first.wait()
        await json_response(send, 200, {"usage": {"total_tokens": 3}})

    rate_limit = {
        "proactive_throttling": True,
        "tokens_per_minute": 550,
        "safety_headroom_percent": 0,
    }
    request = {"model": "mock", "messages": [], "max_tokens": 400}
    async with gateway(upstream, rate_limit=rate_limit) as client:
        first = asyncio.create_task(client.post("/first", json=request))
        second = None
        try:
            await asyncio.wait_for(first_started.wait(), 2)
            second = asyncio.create_task(client.post("/second", json=request))
            await metrics_when(client, active=1, queued=1)
            assert attempts == ["/first"]
        finally:
            complete_first.set()
            results = await asyncio.gather(*(task for task in (first, second) if task is not None))
        assert [response.status_code for response in results] == [200, 200]
        await metrics_when(client, active=0, queued=0)


async def test_default_mode_does_not_queue_based_on_local_token_estimate():
    calls = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        calls.append(scope["path"])
        await json_response(send, 200, {"usage": {"total_tokens": 600_000}})

    async with gateway(upstream, rate_limit={"tokens_per_minute": 1}) as client:
        assert (await client.post("/first", json={"max_tokens": 400})).status_code == 200
        assert (await client.post("/second", json={"max_tokens": 400})).status_code == 200
        metrics = await metrics_when(client, successful=2)
        assert metrics["capacity"] is None
        assert metrics["estimated_tokens"] == 0
    assert calls == ["/first", "/second"]


async def test_concurrent_sse_is_forwarded_incrementally_and_byte_identically():
    first = b'event: inference\r\ndata: { "reasoning": "thinking" }\r\n\r\n'
    rest = (
        b'data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}\n\n'
        b'data: {"usage":{"total_tokens":43}}\n\n'
        b"data: [DONE]\n\n"
    )
    finish = asyncio.Event()
    both_seen = asyncio.Event()
    received_ids = set()

    async def upstream(scope, receive, send):
        await request_body(receive)
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [
                    (b"content-type", b"text/event-stream"),
                ],
            }
        )
        await send({"type": "http.response.body", "body": first, "more_body": True})
        await finish.wait()
        await send({"type": "http.response.body", "body": rest})

    async def consume(client, identifier):
        async with client.stream("POST", f"/v1/streams/{identifier}") as response:
            assert response.status_code == 200
            assert response.headers["content-type"] == "text/event-stream"
            chunks = response.aiter_raw()
            prefix = bytearray()
            while len(prefix) < len(first):
                prefix.extend(await anext(chunks))
            assert prefix == first
            received_ids.add(identifier)
            if len(received_ids) == 2:
                both_seen.set()
            return bytes(prefix) + b"".join([chunk async for chunk in chunks])

    async with gateway(upstream) as client:
        tasks = [asyncio.create_task(consume(client, i)) for i in range(2)]
        try:
            await asyncio.wait_for(both_seen.wait(), 2)
        finally:
            finish.set()
            results = await asyncio.gather(*tasks)
        assert results == [first + rest, first + rest]


@pytest.mark.parametrize("shared_cooldown", [False, True])
async def test_disconnect_during_cooldown_cancels_retry_and_cleans_queue(shared_cooldown):
    calls = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        calls.append(scope["path"])
        if len(calls) == 1:
            await json_response(send, 502, {**TPM_ERROR, "retry_after_seconds": 0.35})
        else:
            await respond(send)

    async with gateway(upstream, rate_limit={"shared_cooldown": shared_cooldown}) as client:
        request = asyncio.create_task(client.post("/disconnect-me"))
        try:
            await metrics_when(client, rate_limit_rejections=1, queued=int(shared_cooldown))
        finally:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)
        await metrics_when(client, active=0, queued=0, cancelled=1)
        assert (await client.post("/after-cooldown")).status_code == 200
        await metrics_when(client, retries=0)
    assert calls == ["/disconnect-me", "/after-cooldown"]


async def test_disconnect_during_stream_closes_upstream_and_releases_its_only_permit():
    upstream_disconnected = asyncio.Event()

    async def upstream(scope, receive, send):
        await request_body(receive)
        if scope["path"] != "/disconnect-me":
            await respond(send)
            return
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"first", "more_body": True})
        assert (await receive())["type"] == "http.disconnect"
        upstream_disconnected.set()

    async with gateway(upstream, queue={"max_concurrent_upstream_requests": 1}) as client:
        async with client.stream("POST", "/disconnect-me") as response:
            assert await anext(response.aiter_raw()) == b"first"
        await asyncio.wait_for(upstream_disconnected.wait(), 2)
        await metrics_when(client, active=0, queued=0, cancelled=1)
        assert (await client.post("/after-disconnect")).status_code == 200


@pytest.mark.parametrize("status", [400, 401, 403, 422, 429, 502, 503])
async def test_unrelated_or_permanent_errors_are_forwarded_without_replay(status):
    attempts = 0
    body = (
        b'{ "error": {"code":"insufficient_quota"} }\n'
        if status == 429
        else b'{ "error": "not a confirmed, safe rejection" }\n'
    )

    async def upstream(scope, receive, send):
        nonlocal attempts
        await request_body(receive)
        attempts += 1
        await respond(send, status, body, ((b"retry-after", b"1"), (b"x-original", b"yes")))

    async with gateway(upstream) as client:
        response = await client.post("/v1/inference")
        assert response.status_code == status
        assert response.content == body
        assert response.headers["retry-after"] == "1"
        assert response.headers["x-original"] == "yes"
    assert attempts == 1


@pytest.mark.parametrize("stop_reason", ["deadline", "queue_wait", "max_attempts"])
async def test_retry_exhaustion_exposes_the_original_rejection_unchanged(stop_reason):
    attempts = 0
    body = json.dumps({**TPM_ERROR, "retry_after_seconds": 1}).encode()

    async def upstream(scope, receive, send):
        nonlocal attempts
        await request_body(receive)
        attempts += 1
        await respond(
            send, 502, body, ((b"content-type", b"application/json"), (b"x-original", b"yes"))
        )

    limits = {
        "deadline": {"timeouts": {"overall_request_seconds": 0.25}},
        "queue_wait": {
            "queue": {"max_wait_seconds": 0.25},
            "rate_limit": {"shared_cooldown": True},
        },
        "max_attempts": {"retry": {"max_attempts": 1}},
    }
    async with gateway(upstream, **limits[stop_reason]) as client:
        response = await client.post("/v1/inference")
        assert response.status_code == 502
        assert response.content == body
        assert response.headers["x-original"] == "yes"
        await metrics_when(client, exposed_rate_limits=1, retries=0, active=0, queued=0)
    assert attempts == 1


async def test_queue_backpressure_then_resource_cleanup():
    started = asyncio.Event()
    release = asyncio.Event()
    calls = []

    async def upstream(scope, receive, send):
        await request_body(receive)
        calls.append(scope["path"])
        if scope["path"] == "/first":
            started.set()
            await release.wait()
        await respond(send)

    async with gateway(
        upstream, queue={"max_pending_requests": 1, "max_concurrent_upstream_requests": 1}
    ) as client:
        tasks = [asyncio.create_task(client.post("/first"))]
        try:
            await asyncio.wait_for(started.wait(), 2)
            tasks.append(asyncio.create_task(client.post("/queued")))
            await metrics_when(client, queued=1)
            rejected = await client.post("/over-capacity")
            assert rejected.status_code == 503
            assert "/over-capacity" not in calls
        finally:
            release.set()
            assert all(response.status_code == 200 for response in await asyncio.gather(*tasks))
        await metrics_when(client, active=0, queued=0)
        assert (await client.post("/room-again")).status_code == 200
    assert calls == ["/first", "/queued", "/room-again"]


async def test_started_stream_can_outlive_pre_response_deadline():
    finish = asyncio.Event()
    first = b"data: first\n\n"
    last = b"data: last\n\n"

    async def upstream(scope, receive, send):
        await request_body(receive)
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"text/event-stream")],
            }
        )
        await send({"type": "http.response.body", "body": first, "more_body": True})
        await finish.wait()
        await send({"type": "http.response.body", "body": last})

    async with gateway(upstream, timeouts={"overall_request_seconds": 0.5}) as client:
        try:
            async with client.stream("POST", "/model") as response:
                assert response.status_code == 200
                chunks = response.aiter_raw()
                received = bytearray()
                while len(received) < len(first):
                    received.extend(await anext(chunks))
                assert received == first
                await asyncio.sleep(0.6)
                finish.set()
                assert b"".join([chunk async for chunk in chunks]) == last
        finally:
            finish.set()
        await metrics_when(client, successful=1, retries=0)


async def test_gateway_does_not_replay_inference_after_downstream_stream_starts():
    attempts = 0

    async def upstream(scope, receive, send):
        nonlocal attempts
        await request_body(receive)
        attempts += 1
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"partial", "more_body": True})
        await asyncio.sleep(0.05)
        # Returning without a final ASGI message closes the upstream HTTP stream mid-body.

    async with gateway(upstream) as client:
        async with client.stream("POST", "/v1/inference") as response:
            assert response.status_code == 200
            seen = bytearray()
            with pytest.raises(httpx.RemoteProtocolError):
                async for chunk in response.aiter_raw():
                    seen.extend(chunk)
            assert seen == b"partial"
        await metrics_when(client, active=0, queued=0, retries=0)
    assert attempts == 1


@pytest.mark.parametrize("clients", [10, 25, 50, 100])
async def test_stress_concurrent_clients_and_connection_permit_cleanup(clients):
    in_flight = peak = 0
    counts = Counter()
    first_batch_admitted = asyncio.Event()

    async def upstream(scope, receive, send):
        nonlocal in_flight, peak
        body = await request_body(receive)
        counts[body] += 1
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            if in_flight == 8:
                first_batch_admitted.set()
            await asyncio.wait_for(first_batch_admitted.wait(), 2)
            await asyncio.sleep(0.025)
            await respond(send, body=body)
        finally:
            in_flight -= 1

    requests = [f"request-{index}".encode() for index in range(clients)]
    async with gateway(upstream, queue={"max_concurrent_upstream_requests": 8}) as client:
        responses = await asyncio.gather(
            *(client.post("/v1/stress", content=body) for body in requests)
        )
        assert [response.status_code for response in responses] == [200] * clients
        assert [response.content for response in responses] == requests
        await metrics_when(client, active=0, queued=0, received=clients, successful=clients)
    assert peak == 8
    assert counts == Counter(requests)
