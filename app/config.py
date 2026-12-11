"""Validated settings loaded from YAML and environment variables."""

import ipaddress
import os
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import yaml
from dotenv import load_dotenv
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator


class Section(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, hide_input_in_errors=True)


class Server(Section):
    host: str = "127.0.0.1"
    port: int = Field(default=8000, ge=1, le=65535)


class Upstream(Section):
    base_url: str
    http2: bool = False
    ca_file: Path | None = None

    @model_validator(mode="after")
    def validate_origin(self):
        try:
            url = httpx.URL(self.base_url)
            raw_path = urlsplit(self.base_url).path
        except (httpx.InvalidURL, UnicodeError, ValueError):
            raise ValueError("invalid upstream URL") from None
        if (
            url.scheme not in {"http", "https"}
            or not url.host
            or url.userinfo
            or raw_path not in ("", "/")
            or "?" in self.base_url
            or "#" in self.base_url
        ):
            raise ValueError("upstream URL must be a bare HTTP(S) origin, without credentials")
        if url.scheme == "http" and not is_loopback(url.host):
            raise ValueError("plaintext upstream HTTP is only supported on loopback")
        return self


class RateLimit(Section):
    enabled: bool = True
    tokens_per_minute: int = Field(default=600_000, gt=0)
    safety_headroom_percent: float = Field(default=10, ge=0, lt=100)
    proactive_throttling: bool = False
    shared_cooldown: bool = False
    default_output_tokens: int = Field(default=4096, ge=0)

    @property
    def capacity(self) -> int | None:
        if not (self.enabled and self.proactive_throttling):
            return None
        return max(1, int(self.tokens_per_minute * (1 - self.safety_headroom_percent / 100)))


class Retry(Section):
    enabled: bool = True
    max_attempts: int = Field(default=20, ge=1, le=100)
    initial_backoff_seconds: float = Field(default=2, gt=0)
    max_fallback_backoff_seconds: float = Field(default=60, gt=0)
    jitter_seconds: float = Field(default=0, ge=0)


class Queue(Section):
    max_pending_requests: int = Field(default=1000, ge=1)
    max_concurrent_upstream_requests: int = Field(default=20, ge=1)
    max_wait_seconds: float = Field(default=300, gt=0)
    admission_spacing_seconds: float = Field(default=0, ge=0)
    fresh_priority_after_seconds: float = Field(default=30, ge=0)


class Timeouts(Section):
    connect_seconds: float = Field(default=30, gt=0)
    upstream_read_seconds: float | None = Field(default=None, gt=0)
    overall_request_seconds: float = Field(default=600, gt=0)


class Buffers(Section):
    max_body_bytes: int = Field(default=32 * 1024**2, ge=1)
    spool_memory_bytes: int = Field(default=256 * 1024, ge=1)
    max_buffered_bytes: int = Field(default=512 * 1024**2, ge=1)
    error_bytes: int = Field(default=64 * 1024, ge=1)
    usage_bytes: int = Field(default=256 * 1024, ge=1)
    estimate_bytes: int = Field(default=256 * 1024, ge=1)


class Logging(Section):
    level: str = Field(default="INFO", pattern=r"^(DEBUG|INFO|WARNING|ERROR|CRITICAL)$")


class Settings(Section):
    server: Server = Field(default_factory=Server)
    upstream: Upstream
    rate_limit: RateLimit = Field(default_factory=RateLimit)
    retry: Retry = Field(default_factory=Retry)
    queue: Queue = Field(default_factory=Queue)
    timeouts: Timeouts = Field(default_factory=Timeouts)
    buffers: Buffers = Field(default_factory=Buffers)
    logging: Logging = Field(default_factory=Logging)

    @model_validator(mode="after")
    def validate_binding(self):
        if not is_loopback(self.server.host):
            raise ValueError(
                "gateway must bind to loopback; use an authenticated reverse proxy for remote access"
            )
        return self


def is_loopback(host: str) -> bool:
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def load_settings() -> Settings:
    load_dotenv(Path.cwd() / ".env", interpolate=False)
    path = Path(os.environ.get("GATEWAY_CONFIG", "config.yaml"))
    try:
        with path.open(encoding="utf-8") as config:
            values = yaml.safe_load(config)
        if not isinstance(values, dict):
            raise TypeError("config must contain a mapping")
        upstream = values.get("upstream")
        if isinstance(upstream, dict) and upstream.get("base_url") == "${UPSTREAM_BASE_URL}":
            upstream["base_url"] = os.environ.get("UPSTREAM_BASE_URL", "")
        return Settings.model_validate(values)
    except ValidationError as exc:
        raise SystemExit(f"Invalid gateway configuration ({path}): {exc}") from None
    except (OSError, TypeError, ValueError, yaml.YAMLError):
        raise SystemExit(f"Could not load gateway configuration: {path}") from None
