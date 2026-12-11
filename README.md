# Copilot TPM Gateway

A local, asynchronous FastAPI reverse proxy for VS Code Copilot BYOK. It shares an admission queue across requests, paces upstream calls, and retries explicit pre-response rate-limit rejections. Copilot uses its existing model protocol and retains the API key. The gateway does not run agents, translate APIs, inject stream events, or change prompts, settings, outputs, or context.

## Run locally

Python 3.11 or newer is required. Set the upstream **origin** in your environment or local `.env`. For an existing endpoint like `https://provider.example/v1/chat/completions`, set `UPSTREAM_BASE_URL=https://provider.example` and retain the full API path in the VS Code URL.

**Windows PowerShell**, from the checkout:

```powershell
py -3 -m venv .venv
& ./.venv/Scripts/python.exe -m pip install -e .
Copy-Item config.example.yaml config.yaml
$env:UPSTREAM_BASE_URL = 'https://provider.example'
& ./.venv/Scripts/copilot-tpm-gateway.exe
```

**WSL / Linux**:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e .
cp config.example.yaml config.yaml
export UPSTREAM_BASE_URL=https://provider.example
.venv/bin/copilot-tpm-gateway
```

Run the gateway where the VS Code extension can reach its listener. If Windows VS Code cannot reach a WSL listener at `127.0.0.1`, use the native Windows command or VS Code Remote – WSL with the gateway and Copilot extension in the same environment.

The Docker image uses Debian Linux. Use Docker Engine on Linux, or Docker Desktop 4.34 or newer in Linux-container mode with [host networking enabled](https://docs.docker.com/engine/network/drivers/host/#docker-desktop). For a manual launch, set the same environment value, copy the example config as above, and run `docker compose up --build`. The container uses loopback on the host network; it does not publish a port on all interfaces.

### Start Docker when VS Code opens the repository

With the Docker engine running, open the repository folder in VS Code and [allow automatic tasks](https://code.visualstudio.com/docs/debugtest/tasks#_control-automatic-task-execution) for this trusted workspace. The **Gateway: Start Docker** task creates local `config.yaml` and `.env` from the examples if needed and never replaces existing ones.

On first setup, fill in `UPSTREAM_BASE_URL` in the local `.env` with the provider's HTTPS origin (no API path or key). Then run **Tasks: Run Task → Gateway: Start Docker**, or reopen the folder. After that, opening the folder starts or reuses the Linux Compose service in the background and waits for its local health check. Closing VS Code leaves it running; use `docker compose stop` to stop it.

## Point VS Code BYOK at the gateway

1. In the Command Palette, open **Chat: Manage Language Models** → **Add Models** → **Custom Endpoint**. If you already use a Custom Endpoint, edit that provider/model instead. Organization policy can restrict BYOK.
2. Keep the same model ID, API type, capabilities, and provider key. Change only the model URL's scheme and authority to `http://127.0.0.1:8000`. Use the complete path (for example `/v1/chat/completions`, `/v1/responses`, or `/v1/messages` if that is the real provider path) to avoid VS Code resolving a different API URL. If you use model discovery, change its base URL's authority too.
3. If the provider needs a specific authentication header, keep it configured explicitly in VS Code. For example, moving an Azure OpenAI endpoint to localhost may change VS Code's inferred header: set `requestHeaders` to use `"api-key": "${apiKey}"` for an Azure API-key endpoint. Do not place the literal key in the gateway config or repository. Verify the selected model in a chat and check the gateway's metrics.

Keep the model's `apiKey` in your local VS Code `chatLanguageModels.json` configuration (or use a VS Code secret input reference there). Copilot sends the key in the outbound HTTP header it selects or that you configure: for example, `Authorization: Bearer …`, `api-key`, or `x-api-key`. The gateway forwards that header unchanged on every attempt to the configured HTTPS upstream. It does not extract or store the key separately, add it to logs, or require a Docker secret or environment variable for it. The default VS Code-to-gateway connection is HTTP on loopback; the gateway makes a separate, certificate-verified HTTPS connection upstream.

See [VS Code's Custom Endpoint and authentication documentation](https://code.visualstudio.com/docs/agent-customization/model-providers).

## Recovery and local budgeting

- By default, the gateway does not pace traffic against a locally estimated token budget. It waits when the upstream rejects a request with a recognized transient error. The separate concurrency and queue limits still apply.
- Upgrading an existing install does not change its local `config.yaml`. To adopt the current defaults, edit these values in place and restart the gateway: `rate_limit.proactive_throttling: false`, `rate_limit.shared_cooldown: false`, `retry.jitter_seconds: 0`, `queue.admission_spacing_seconds: 0`, and `timeouts.upstream_read_seconds: null`. Keep your other settings.
- The provider's explicit HTTP 502 `tokens_per_minute_exceeded` and ordinary transient 429s are recoverable. A 503 must contain an explicit rate-limit or provider rejection marker; `Retry-After` alone on an ambiguous 502/503 is not enough. Known permanent quota/billing failures and non-rate-limit errors are passed through. An oversized or unreadable error that cannot be classified safely is not replayed.
- Retry timing uses the longest recognized delay from the response, including seconds and HTTP dates in `Retry-After` and recognized nested timing fields. If the provider gives no usable delay, the gateway uses exponential backoff. By default, only the rejected request backs off. It releases its upstream slot and rejoins the admission queue when its delay expires. New requests have priority 0; every retry increases that request's priority by one. The highest priority goes first, and requests at the same priority go in the order they joined the queue. A retry can move ahead of queued requests, but it never preempts work already sent upstream. For a known shared quota, opt in with `rate_limit.shared_cooldown: true`; a 503 marked only as server overload still delays only its own retry. Extra jitter and spacing after cooldown are both opt-in. Once a response starts, the gateway does not slow down its chunks.
- To opt in to a local budget, set `rate_limit.proactive_throttling: true`. Its default capacity when enabled is 600,000 TPM minus 10% headroom (540,000 estimated tokens). The read-only heuristic estimates input from request bytes and reserves output using recognized limits or `default_output_tokens`. It is not a tokenizer; encoded, multimodal, or provider-specific requests can be poorly estimated. Active estimates count against the budget. Completed attempts settle for the next rolling 60 seconds using known usage when available; explicitly rejected attempts release their reservation. A request too large to fit the local estimate can start only when the token budget is otherwise empty and is charged its full estimated or actual usage. This is a pacing approximation, not a replica of the provider's burst accounting.
- To prevent starvation, the oldest fresh request moves ahead of retries after 30 seconds in the admission queue (`queue.fresh_priority_after_seconds`). Fresh requests still time out if their deadline comes first. Aging does not interrupt active responses, bypass a shared cooldown, or skip admission limits. `oldest_fresh_queue_wait_seconds` on the metrics endpoint reports the current longest fresh wait, or zero when no fresh request is queued.
- Connection establishment and connection-pool failures before transmission release the estimate without retrying. Ambiguous failures after transmission retain the estimate because inference may already have run.
- When the local budget is enabled, usage reconciliation recognizes bounded identity-encoded usage in supported JSON responses and SSE events (OpenAI-style usage, Anthropic Messages, and Gemini usage metadata when present). If no reliable report arrives, the estimate stands. For one quota, point all clients at the **same single gateway process**; do not start multiple workers or replicas for it.
- The overall deadline covers body upload, queueing, and retries until the gateway starts forwarding response headers. The queue wait limit includes time spent waiting for a shared cooldown, even when extra jitter delays a retry from entering the queue. A request-local retry waits for the provider's delay before joining the admission queue. Extra jitter delays only that retry, not other requests after a shared cooldown expires. The gateway will not retry earlier to fit a deadline: when it cannot re-admit a known rejection within its limits and no later attempt has started, it returns the last complete rejection; otherwise a pre-response timeout can return a gateway error. A final failure gets at most one second to flush if the deadline has already elapsed. Once headers are forwarded, there is no response duration limit or upstream read inactivity timeout by default. `upstream_read_seconds` can opt in to an inactivity timeout. VS Code or the upstream can still cancel or terminate a response. There is no synthetic heartbeat or early SSE header to keep VS Code waiting during retries.

## Transport and operations

- No request or inference response is rewritten. HTTP connection/framing headers are filtered; outbound `Host` is derived from the configured upstream. Paths (including encoded segments) and query bytes are forwarded as presented by ASGI. The downstream and upstream HTTP/TLS connections are distinct; HTTP chunk boundaries may differ. A bare trailing `?` is indistinguishable from no query in the ASGI request metadata. WebSockets, CONNECT tunnels, HTTP trailers, and upgrades are not supported.
- Responses labeled `text/event-stream` are forwarded as raw bytes, incrementally, regardless of status. The gateway never inspects them for retries. Successful compressed responses also stream as raw bytes. Network failures, incomplete replies, and errors after response headers commit are **never** automatically replayed. An interrupted stream is left incomplete, not replaced with a successful-looking terminator. Clients can cancel queued, cooling, or streaming requests.
- For an unencoded 502/503, once the received bytes rule out a JSON error object the gateway forwards them immediately. A potential rate-limit object still requires bounded inspection before headers can be committed; a timeout before classification may produce a gateway error.
- Request bodies are retained for replay, with large ones spooled to the local temporary directory. Per-request and aggregate bounds prevent unbounded buffering; reserve disk space for the configured aggregate limit. Retries sleeping outside the admission queue do not count against fresh intake; their separate limit is the sum of `max_pending_requests` and `max_concurrent_upstream_requests`. If that limit is reached, the gateway passes through the original provider rejection instead of retaining another sleeping retry. The `backing_off` metric counts these sleepers.
- Use the provided single-worker launcher. It binds to loopback, uses a single trusted upstream, verifies upstream TLS, does not use ambient proxy settings, and does not follow upstream redirects. HTTPS is required for non-loopback upstreams. For remote access put an independently authenticated, TLS-enabled reverse proxy in front of the loopback listener. Do not expose the listener unauthenticated.
- `GET /_gateway/health` is a liveness check, not a provider probe. `GET /_gateway/metrics` returns process-local JSON metrics including request outcomes, in-flight and queued work, local utilization, retry/recovery and cancellation counters, and wait averages. Wait averages include successful admissions/retries only; values restart with the process. Logs use named events and counters and never include URLs, prompts, responses, or authorization values. There is no external telemetry.

The default configuration file is `config.yaml` in the working directory. Override its location with `GATEWAY_CONFIG`. The example lists supported options. Setting a custom trusted CA is optional; certificate validation is never disabled.

## Develop and test

```text
python -m pip install -e ".[dev]"
python -m pytest
python -m ruff check app tests
python -m ruff format --check app tests
```

The mock-provider suite uses local HTTP sockets. It includes a real 15-second exact 502 acceptance test, request and response byte comparisons, compressed payloads, stream interruption and disconnects, cooldown and budget enforcement, and runs from 10 through 100 concurrent callers. It needs no real provider keys or Copilot account.

Implementation references: [FastAPI raw responses and streaming](https://fastapi.tiangolo.com/advanced/custom-response/), [HTTPX asynchronous streaming](https://www.python-httpx.org/async/), and [asyncio deadlines and cancellation](https://docs.python.org/3/library/asyncio-task.html).
