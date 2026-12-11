"""FastAPI application and supported one-worker launch entry point."""

import logging
import ssl
from contextlib import asynccontextmanager
from http.cookiejar import CookieJar, DefaultCookiePolicy

import httpx
import uvicorn
from fastapi import FastAPI
from starlette.types import ASGIApp, Receive, Scope, Send

from .config import Settings, load_settings
from .proxy import Gateway


class DiscardUpstreamCookies(DefaultCookiePolicy):
    """The pool never stores another client's cookie state."""

    def set_ok(self, cookie, request):
        return False


class ForwardedRedirect(httpx.Response):
    @property
    def has_redirect_location(self) -> bool:
        # Even follow_redirects=False makes HTTPX parse Location to prepare a
        # next request. The gateway must return that header without interpreting it.
        return False


class ProxyTransport(httpx.AsyncHTTPTransport):
    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        response = await super().handle_async_request(request)
        if response.has_redirect_location:
            return ForwardedRedirect(
                response.status_code,
                headers=response.headers,
                stream=response.stream,
                extensions=response.extensions,
            )
        return response


class ProxyDispatch:
    """Reserve exact operational paths; proxy all other HTTP without routing rewrites."""

    def __init__(self, app: ASGIApp, gateway: Gateway):
        self.app = app
        self.gateway = gateway

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        path = scope.get("raw_path") or scope.get("path", "").encode()
        if scope["type"] in {"http", "websocket"} and path not in {
            b"/_gateway/health",
            b"/_gateway/metrics",
        }:
            await self.gateway(scope, receive, send)
        else:
            await self.app(scope, receive, send)


def create_app(settings: Settings) -> FastAPI:
    gateway = Gateway(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        verify: bool | ssl.SSLContext = True
        if settings.upstream.ca_file is not None:
            verify = ssl.create_default_context()
            verify.load_verify_locations(cafile=str(settings.upstream.ca_file))
        maximum = settings.queue.max_concurrent_upstream_requests
        timeouts = settings.timeouts
        async with httpx.AsyncClient(
            transport=ProxyTransport(
                verify=verify,
                http2=settings.upstream.http2,
                limits=httpx.Limits(max_connections=maximum, max_keepalive_connections=maximum),
                trust_env=False,
            ),
            timeout=httpx.Timeout(
                timeouts.upstream_read_seconds,
                connect=timeouts.connect_seconds,
                pool=timeouts.connect_seconds,
            ),
            cookies=CookieJar(policy=DiscardUpstreamCookies()),
            follow_redirects=False,
            trust_env=False,
        ) as client:
            app.state.upstream_client = client
            yield

    app = FastAPI(
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
        redirect_slashes=False,
    )

    @app.get("/_gateway/health", include_in_schema=False)
    async def health():
        return {"status": "ok"}

    @app.get("/_gateway/metrics", include_in_schema=False)
    async def metrics():
        return gateway.metrics()

    app.add_middleware(ProxyDispatch, gateway=gateway)
    return app


def run() -> None:
    settings = load_settings()
    logging.basicConfig(level=logging.WARNING, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("gateway").setLevel(settings.logging.level)
    for name in (
        "httpx",
        "httpcore",
        "httpcore.connection",
        "httpcore.http11",
        "httpcore.http2",
        "hpack.hpack",
        "hpack.table",
    ):
        logging.getLogger(name).setLevel(logging.CRITICAL + 1)
    uvicorn.run(
        create_app(settings),
        host=settings.server.host,
        port=settings.server.port,
        workers=1,
        access_log=False,
        date_header=False,
        server_header=False,
        proxy_headers=False,
        http="h11",
        ws="none",
        timeout_graceful_shutdown=10,
    )


if __name__ == "__main__":
    run()
