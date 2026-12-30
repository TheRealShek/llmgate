# Architecture

`llmgate` is an OpenAI-compatible Go gateway for `llama.cpp`. Phase 1 and the
core routing, queueing, circuit-breaker, and failover mechanisms of Phase 2 are
implemented. Open-loop load testing, `rate_limit` / backend-health metrics, and
Phases 3 through 6 (prefix caching and routing experiments) are planned in
[SPEC.md](SPEC.md).

See [README.md](../README.md) for the quick start, known limitations,
and commands; [CONTEXT.md](CONTEXT.md) for glossary terms;
[BENCHMARKS.md](BENCHMARKS.md) for current baselines; and
[EXPERIMENTS.md](EXPERIMENTS.md) for historical runs.

## 1. High-level overview

Everything runs inside one Go gateway process talking to shared Postgres, shared
Redis, and one to 16 named `llama.cpp` inference servers:

- **Public listener (`:8080`)** handles chat completions, model listing,
  liveness, readiness, and Prometheus scrapes.
- **Background workers** probe backend `/health` endpoints.

```mermaid
flowchart TD
    Client["Client (API key)"] --> Pub["Public listener (:8080)"]
    Scraper["Prometheus scraper"] --> Metrics["GET /v1/metrics"]

    subgraph Gateway["llmgate (single Go process)"]
        Pub --> Ingress["Logging, metrics"]
        Ingress --> Routes["Mux, auth + cache, Redis rate limit"]
        Routes --> Routing["Router, circuits, per-backend FIFO queues"]
        Routing --> Prep["Prompt count, daily quota (Redis)"]
        Prep --> Proxy["JSON / SSE reverse proxy + usage observer"]
        Metrics

        HealthWorker["Health monitor (1 worker/backend)"]
    end

    subgraph Storage["Shared storage"]
        Redis["Redis (rate limits, daily quotas)"]
        Postgres["Postgres (keys, usage logs)"]
    end

    subgraph Backends["llama.cpp backends (1 to 16 named targets)"]
        B1["backend-gpu (or primary)"]
        B2["backend-cpu (or replica)"]
    end

    Routes -.->|"cache miss"| Postgres
    Routes -->|"token bucket"| Redis
    Prep -->|"apply-template / tokenize"| Backends
    Prep -->|"reserve"| Redis
    Proxy -->|"generate (JSON / SSE)"| Backends
    Proxy -.->|"best-effort insert"| Postgres
    Proxy -.->|"settle"| Redis

    HealthWorker -.->|"GET /health"| Backends
    HealthWorker -.->|"health snapshots"| Routing
```

*Solid arrows follow a client request; dashed arrows show background or miss
paths.*

**Design rules across the whole system:**

- **Fail closed on admission dependencies:** unavailable Redis rate limits,
  daily quota, or auth misses during a Postgres outage stop new chat with
  `503` before generation.
- **Best-effort usage logging:** Postgres usage inserts happen after the
  response ends or aborts with a unique `request_id` (`:attempt-2` on retry).
  Write failures are logged and never trigger replay, leases, or recovery.
- **Keep backend work local:** queues, slot limits, assignment counts, and
  circuit state live in each gateway process. Adding a second gateway
  multiplies local slot allowances.
- **Never replay after commitment:** once headers (even informational), body
  bytes, or a flush go out toward the client, failover stops.
- **Never store secrets or bodies in telemetry:** API keys are stored as SHA-256
  hashes; prompts, answers, credentials, and raw errors stay out of logs,
  metrics, and usage rows.

## 2. Package layout

`cmd/gateway` wires dependencies and owns server lifecycle. Each `internal/`
package owns one concern; no internal package keeps old phase-specific
constructors.

```mermaid
flowchart LR
    Cmd["cmd/gateway"] --> ReqLog["requestlog"]
    Cmd --> Metrics["metrics"]
    Cmd --> Backend["backend"]
    Cmd --> GW["gateway"]

    GW --> Auth["auth"]
    GW --> RL["ratelimit"]
    GW --> Router["router"]
    GW --> Quota["quota"]
    GW --> Usage["usage"]
    GW --> Proxy["proxy"]
    GW --> API["api"]

    Router --> Queue["queue"]
    Usage --> Store["store"]
    Auth --> Store
    RL --> Redis["Redis"]
    Quota --> Redis
    Store --> PG["Postgres"]
```

| Package | Owns | Boundary |
| --- | --- | --- |
| [`cmd/gateway`](../cmd/gateway/run.go) | Configuration, component assembly, shared resources, listener, shutdown, and local `key-create` command. | Connects packages into a running service; handlers own request behavior. |
| [`internal/gateway`](../internal/gateway/handler.go) | Public routes, validation, chat attempts, response commitment, and finalization. | Backend validates generation-specific fields. |
| [`internal/auth`](../internal/auth/handler.go) | Caller identity and bounded FIFO identity cache. | `store` persists keys; no runtime revocation cancellation. |
| [`internal/ratelimit`](../internal/ratelimit/handler.go) | Redis-backed atomic request admission and its deadline. | Request credits count HTTP requests, not generated tokens. |
| [`internal/quota`](../internal/quota/limiter.go) | Exact backend prompt counting, atomic daily reservations, output caps, and settlement. | Backend enforces generation limits; Redis owns shared budget state. |
| [`internal/proxy`](../internal/proxy/forward.go) | Upstream HTTP forwarding, credential removal, JSON deadlines, and streaming flushes and idle cancellation. | `gateway` selects response mode; backend generates tokens. |
| [`internal/router`](../internal/router/router.go) | Healthy least-loaded selection, circuit breakers, and local assignment lifetimes. | Does not retry or own health probes; caller releases inference assignments. |
| [`internal/queue`](../internal/queue/queue.go) | Local FIFO inference capacity and bounded waiting. | Chat owns slot release; no quota or usage state. |
| [`internal/backend`](../internal/backend/registry.go) | Periodic health monitoring and snapshot-based readiness. | Publishes snapshots shared by readiness and routing. |
| [`internal/usage`](../internal/usage/recorder.go) | Bounded JSON/SSE observation and best-effort final usage writes. | Returns the observed outcome; `gateway` owns metrics and quota finalization. |
| [`internal/store`](../internal/store/usage.go) | Postgres pool setup, key lifecycle, and unique `request_id` usage inserts. | Callers own pool lifetime and operation deadlines. |
| [`internal/metrics`](../internal/metrics/metrics.go) | Private Prometheus registry, bounded key labels, request observations, TTFT, active streams, and scraping. | Authentication tags identity; the usage observer supplies streaming events. Scraping reads no external dependencies. |
| [`internal/requestlog`](../internal/requestlog/handler.go) | Request IDs and start/finish logs around handlers. | Normal handler return does not establish successful inference or delivery. |
| [`internal/api`](../internal/api/error.go) | Shared JSON error envelope and writing it to HTTP responses. | Callers choose the status and error details. |
| [`cmd/eval`](../cmd/eval/main.go) | CLI for `project`, `run`, and `score` subcommands over frozen eval schedules. | Independent tool; not included in the gateway container image. |
| [`internal/eval`](../internal/eval/runner/runner.go) | Versioned schedule/projection/manifest/JSONL schemas, strict JSON/SSE parser, open-loop monotonic runner, and offline 3-verdict scorer. | Pure Go stdlib; imports no gateway packages so measurements stay independent. |

## 3. State and trust boundaries

| Store | Location | Contents | Scope and failure rule |
| --- | --- | --- | --- |
| Postgres | Shared database | Key SHA-256 hashes, identities, configured limits, revocation timestamps, and best-effort usage rows | Authoritative for keys. Misses fail `503` when down; failed usage writes are logged and continue. |
| Redis | Shared instance | Request buckets (`llmgate:requests:v1:<key_id>`) and daily token state (`llmgate:tokens:v1:<key_id>`) | Shared across gateways using the same DB. Fails closed with `503` before generation when unavailable. |
| Process memory | Each gateway | Bounded FIFO auth cache, backend health snapshots, assignment counts, FIFO queues, circuit state, and Prometheus registry | Local to one process. Resets on restart. |
| Request context | Per HTTP request | Request ID, logger, authenticated key identity, metrics state, and cancellation chain | Child deadlines for auth, rate limit, counting, and Redis do not limit stream lifetime. |

## 4. Request flow and component deep dives

### 4.1 One chat request end-to-end

For `POST /v1/chat/completions`, middleware runs in this exact order. Public
probes (`/v1/healthz`, `/v1/readyz`) and scrapes (`/v1/metrics`) bypass
authentication, rate limiting, and inference queues. GET and HEAD on
`/v1/models` authenticate and spend a request credit, then select a healthy
backend without queueing or reserving token quota.

```mermaid
flowchart TD
    Req["POST /v1/chat/completions"] --> Log["1. requestlog (assign X-Request-ID, start timer)"]
    Log --> Met["2. metrics.Observe (wrap writer, record duration on exit)"]
    Met --> Auth["3. auth (cache or Postgres lookup)"]
    Auth --> RL["4. ratelimit (Redis token bucket; spend 1 credit)"]
    RL --> Val["5. Validate content-type, size, JSON, stream, max_tokens"]

    Val --> Loop["6. Attempt loop (max 1 or 2 selections)"]
    Loop --> Acq["router.Acquire + queue.Acquire (bounded FIFO wait)"]
    Acq --> Count["quota.Admit (apply-template + tokenize + Redis reserve)"]
    Count --> Obs["usage.Observe (create observer + unique request_id)"]
    Obs --> Prox["proxy (strip Authorization, forward JSON or SSE)"]
    Prox --> Done["Classify outcome + update circuit breaker"]
    Done --> Rel["Stop active gauge + release slot & assignment"]
    Rel --> Fin["usage.Write (best-effort Postgres insert)"]
    Fin --> Settle["Permit.Finish (refund unused output on completed usage)"]
    Settle -.->|"pre-commit 502/503/504 or transport err"| Loop
    Acq -.->|"health lost or circuit opened"| Loop
    Count -.->|"counting transport/read/5xx err"| Loop
```

#### Read the code

For `POST /v1/chat/completions` with `stream: true`, follow these entry points:

1. [`run`](../cmd/gateway/run.go) constructs dependencies and assembles handlers.
2. [`requestlog.NewHandler`](../internal/requestlog/handler.go) surrounds
   [`metrics.Metrics.Observe`](../internal/metrics/metrics.go), then
   [`gateway.NewHandler`](../internal/gateway/handler.go), which matches the route.
3. [`auth.handler.ServeHTTP`](../internal/auth/handler.go) authenticates via the
   FIFO cache or Postgres lookup.
4. [`ratelimit.handler.ServeHTTP`](../internal/ratelimit/handler.go) checks admission
   through [`RedisStore.Take`](../internal/ratelimit/store.go) and
   [`bucket.lua`](../internal/ratelimit/bucket.lua).
5. [`chatHandler.ServeHTTP`](../internal/gateway/chat.go) validates the body.
   [`forward` and `attempt`](../internal/gateway/attempt.go) own the retry loop and
   call [`Router.Acquire`](../internal/router/router.go) to select a healthy backend
   and wait through [`Queue.Acquire`](../internal/queue/queue.go), then select its
   response mode. [`Limiter.Admit`](../internal/quota/limiter.go) counts
   input and reserves output. [`Recorder.Observe`](../internal/usage/recorder.go)
   builds the response observer with a unique `request_id` (`:attempt-2` on retry).
6. [`streamHandler.ServeHTTP`](../internal/proxy/stream.go) adds idle cancellation;
   [`newForwarder`](../internal/proxy/forward.go) rewrites the upstream request.
   Go's reverse proxy copies the response through the
   [observer](../internal/usage/observe.go). JSON delivery instead uses
   [`NewNonStreamingHandler`](../internal/proxy/nonstream.go) and a total deadline.
7. On normal return or panic unwinding, the chat handler releases the active-stream
   gauge and inference slot, gets the outcome from [`Observation.Finish`](../internal/usage/recorder.go),
   writes best-effort usage via [`Recorder.Write`](../internal/usage/recorder.go),
   and settles the permit through [`Permit.Finish`](../internal/quota/limiter.go).
   JSON and undeliverable SSE aborts continue after cleanup; a delivered terminal
   SSE error lets the response finish.

### 4.2 Authentication and caching

`Authenticator` checks the bearer token against its bounded FIFO cache (keyed
by SHA-256 hash) before querying Postgres with a bounded lookup deadline. Cache
hits do not renew expiry. During a Postgres outage, unexpired cached identities
can still authenticate while cache misses fail closed with `503`.

API keys are created via the `llmgate key-create` CLI. There is no admin HTTP
listener or instant in-flight revocation; revoking a key in Postgres takes
effect after its cache entry expires.

### 4.3 Backend health, routing, queues, and circuit breakers

Each configured backend gets its own queue, prompt counter, JSON/SSE proxies,
and usage recorder identity. The mixed GPU/CPU Compose deployment runs one CUDA
process and one CPU process behind this same router, with shared model alias,
context, and parallel-slot settings. Routing counts assigned requests rather
than device speed, so the CPU backend stays occupied longer while the GPU
repeatedly becomes free.

```mermaid
flowchart TD
    Probe["Health monitor (GET /health, 1 worker/backend)"] --> Reg["Registry (healthy/unhealthy streaks + epoch signal)"]
    Reg --> Ready["GET /v1/readyz (any healthy? 200 : 503)"]
    Reg --> Select["Router.Acquire (under mutex)"]

    subgraph Choice["Selection and wait"]
        Select --> Filter["Skip excluded, unhealthy, open circuit, full queue"]
        Filter --> Least["Pick fewest assigned (rotate ties) & assigned++"]
        Least --> Wait["Queue.Acquire (FIFO tail, shared QueueWaitBudget)"]
    end

    Wait -->|"slot granted"| Recheck{"Healthy & circuit generation unchanged?"}
    Recheck -->|Yes| Prep["quota.Admit (count & reserve on same backend)"]
    Recheck -->|No| Interr["Release assignment & exclude backend"]
    Reg -.->|"health lost (close channel)"| Wait
    Circuit["Circuit breaker (closed / open / half-open trial)"] -.->|"circuit opened (close channel)"| Wait
    Wait -.->|"interrupted"| Interr
    Prep -.->|"transport / read / HTTP 5xx"| Interr
    Interr -->|"attempts below max (2) and uncommitted"| Select
```

#### Queued-request failover

A request captures its backend's healthy-epoch signal and circuit-generation
signal while selecting. The registry returns health and its signal together
under its mutex; opening a circuit closes its generation signal under the router
mutex. Recovery creates fresh signals, so an old waiter cannot miss an outage
because the backend recovered before it resumed. The queue waits on these signals
alongside its existing slot grant, deadline, and client cancellation without
adding polling workers or per-waiter goroutines.

One request-owned queue-wait budget starts from the first selected backend's
configured wait limit. Each acquisition consumes elapsed time; rerouting gets
only the remainder and joins the alternate's FIFO tail. Token counting,
generation, and final accounting do not consume this budget. Cancellation and
deadline expiry take priority over health/circuit interruption and racing slot
grants. Queue-wait metrics include both acquisitions; a successful move is not
counted as a rejection.

#### Circuit breakers

Each backend has circuit state inside the router, protected by the same mutex as
selection. Closed circuits count consecutive eligible generation failures:
transport errors, upstream HTTP 5xx responses, body-read errors, malformed
bounded JSON responses, JSON or SSE errors, and SSE EOF without a terminal
marker. A completed 2xx response resets the streak. Client
cancellation, failed client writes or flushes, HTTP 4xx responses, token-counting
errors, quota failures, and usage logging failures are neutral. An explicit backend
error still counts if client delivery also fails.

At the failure threshold, the circuit opens and new selections exclude it.
After cooldown, selection may reserve one chat recovery trial (half-open);
concurrent requests and model listing still skip it. A successful trial closes
the circuit; a failed or neutral trial starts another cooldown. Health probes
cannot close a circuit, so `/v1/readyz` can return `200` while all circuits are
open and chat returns `503`.

Assignments carry the circuit generation selected before queue waiting.
Opening or completing a trial advances that generation, so late outcomes from
older requests cannot change recovery state. Opening a circuit interrupts
waiters but does not cancel active work. Each generation reports its outcome
before releasing capacity and before final accounting.

#### Retry attempts and response commitment

Chat allows at most two backend selections total, each on a different backend,
shared by queue rerouting and generation retries. The gateway captures
transport failures and backend `502`, `503`, or `504` responses before response
commitment without buffering successful JSON or SSE bodies. A final header,
backend informational response, body write, or flush blocks retry. The last
attempt passes backend HTTP errors through normally. Model listing, malformed
counting responses, and shared quota errors are not retried.

Each generated attempt releases its inference assignment and writes best-effort
final usage before the next can start. Unknown consumption keeps its quota
charge. A retry recounts on its new backend and obtains a fresh reservation; it
may receive `429` if the first attempt left insufficient budget. If no alternate
can enter its bounded queue, the client receives the original upstream failure.

The public request ID stays unchanged. Selection one uses that `request_id` if
it reaches inference; selection two appends `:attempt-2`. After a queued reroute,
the only inference row therefore has the suffix, with no row for queued-only
work. Selection one's usage interval starts at client arrival; selection two
starts before its own queue wait, even when it is the only inference row.
Captured failures have HTTP status zero in their usage row. Public HTTP status
and full request duration still appear once in request metrics.

### 4.4 Quota settlement and usage observation

`quota.Limiter` coordinates daily token reservations in Redis (`reserve.lua`
and `settle.lua`). Final usage rows are inserted best-effort into Postgres with
a unique `request_id` per attempt (`:attempt-2` on retry).

#### Token allowance ownership

`quota.Limiter` reserves the exact rendered prompt count plus the smaller of
requested output and remaining available budget against the key's UTC day in
Redis. A prompt leaving no room for one output token is rejected with `429`.
Alternative generation-limit aliases are normalized into one capped
`max_tokens`, and streams request final usage.

Token IDs must be integers from 0 through 2,147,483,647. Only an empty
rendered prompt can have an empty token list. Malformed counts fail without retry.

A confirmed reservation that races cancellation triggers a zero-charge refund
under an independent Redis deadline. Completed responses with valid usage
refund unused output. Uncertain outcomes retain the full allowance. Late
settlement cannot refund a new day's account. Quota grace percentage
(`GATEWAY_QUOTA_GRACE_PERCENT`, `0`-`100`) is shared across keys.

#### Usage records and missing information

`total_ms` measures an attempt through proxy completion or abort, excluding
token settlement and final write. The initial attempt includes arrival-time
work; a retry starts at its own queue selection. Streaming `ttft_ms` measures
that attempt interval through the first complete, nonterminal SSE data event
accepted by the response writer (which can be role-only, not a GPU timestamp or
proof of client receipt). Comments and `[DONE]` do not count. JSON requests have
no observed TTFT. The separate request-finish log includes finalization time.

`observed_sse_chunks` counts complete data events other than `[DONE]`,
including role-only, error, and usage-only events. It is not a token count.
Token counts come only from a valid backend `usage` object with both
nonnegative counts; missing, partial, malformed, or oversized metadata leaves
both counts NULL. Gateway-generated terminal errors bypass the backend observer.
The requested model is NULL when absent or unsuitable for bounded text storage.

The gateway requests identity encoding for chat. If a backend compresses a
2xx response anyway, the gateway returns 502 without replaying the request.
Final HTTP errors retain their status and encoded body without added SSE events.
SSE framing reserves space for `[DONE]` and `event: error` even at small
metadata limits. The last `event` field sets the event type.

A 2xx JSON response within the capture limit counts as `completed` only if the
body is an object with an absent or null `error`. Larger bodies pass through
without validation or token counts.
A completed 2xx SSE stream ends in `[DONE]`. HTTP errors, invalid JSON responses
and backend error payloads are `failed`. Client cancellation is `canceled`.
Aborts, write or flush failures and premature SSE EOF are `interrupted`.

Each attempt records its upstream HTTP status, including a 502, 503 or 504
withheld for retry. Transport failures without a response have status zero.
Final usage writes use `context.WithoutCancel` with `GATEWAY_USAGE_WRITE_TIMEOUT`
so client cancellation does not skip best-effort logging. Failed writes are
logged and never trigger replay, leases, or recovery.

### 4.5 Response lifetime, cancellation, startup, and metrics

#### Response lifetime and cleanup

JSON forwarding uses a total upstream deadline, including body reads.
Streaming uses connection, response-header, and idle-body-read limits, with no
total stream deadline. An idle limit bounds each wait for backend bytes, not
time between model tokens. The same idle budget starts fresh on each proxied
downstream write and flush, including JSON and models. A delivery failure
cancels the upstream request. The circuit still counts backend errors observed
before delivery failed. The proxy flushes immediately, and oversized metadata
stops observation without stopping inference.

Before commitment, a transport timeout retries or returns `504`; other
transport failures return `502`. After commitment, JSON copy failures abort;
SSE copy failures or EOF without `[DONE]` attempt one terminal `event: error`
under a write deadline equal to the stream-idle budget, without appending
`[DONE]` or restarting generation. If deadline setup or delivery fails, the
connection aborts. Disconnects and forced connection closure stop work without
sending an error. Backend decoding stop must be verified separately.

#### Prometheus measurement boundaries

Each gateway process owns a private registry with no default process or Go
runtime collectors. Public request counters and duration histograms finish after
handler exit or panic unwinding, including quota settlement and usage writes.
Scrapes (`/v1/metrics`) are excluded. Status is the observed HTTP status, or
`none` when cancellation or panic ends before headers.

Authentication records the verified key ID; overflow past
`GATEWAY_METRICS_KEY_CAPACITY` (default `0`) shares `key="other"`, and
unauthenticated calls use `key="none"`. Configured backend names label selected
work; unselected rejections use `none`. `gateway_queue_depth` reads the local
queue's waiting count at scrape time. `gateway_queue_wait_seconds` records each
completed acquisition on a selected backend (immediate grants, timeouts,
cancellations, and unavailable admission). `gateway_rejected_total` counts
`queue_full`, `queue_timeout`, and `no_backend` (`rate_limit` is planned).

`gateway_active_streams` increments before proxying (including prefill) and
decrements before accounting begins. `gateway_ttft_seconds` always starts at
client arrival (including failed attempts and retries), unlike `:attempt-2`
usage `ttft_ms`. The metrics writer wraps `ResponseWriter` with atomic status
updates and preserves flushes via `Unwrap`.

#### Startup and shutdown ownership

```mermaid
flowchart LR
    Cfg["Load config"] --> Pools["Open Postgres + Redis"]
    Pools --> Health["Start health monitors"]
    Health --> Bind["Bind public listener"]
    Bind --> Serve["Serve traffic"]
    Serve --> Drain["Close admission & drain"]
    Drain --> Force["Force-close & cancel ctxs"]
    Force --> Wait["Bounded cleanup wait (settlement + usage)"]
    Wait --> Stop["Stop health workers"]
    Stop --> Close["Close transport, Redis, Postgres"]
```

[`run`](../cmd/gateway/run.go) validates [subsystem config](../cmd/gateway/config.go)
once, opens Postgres and Redis, starts `backend.Registry.Run` on an independent
context, and binds the public listener. On signal or unexpected listener exit,
[`runServers`](../cmd/gateway/server.go) closes admission atomically, drains
within `shutdownTimeout`, force-closes overdue connections, and waits up to
`shutdownCleanupTimeout` for active handlers to finish settlement and usage
writes before stopping health workers and closing pools.

#### Container boundaries

Compose starts Postgres and Redis with named volumes, runs migrations to
completion, and waits for healthy backend(s) before starting the gateway. The
model is mounted read-only. The gateway runs as a non-root user with a
read-only root filesystem. Only the gateway, Postgres, and Redis publish host
ports, all on loopback; backends stay on the container network. Docker's stop
grace covers drain, cleanup, and the pinned `pgx` driver's failed-connection
teardown.

## 5. Key design decisions

Active non-obvious choices that shape the system:

- **Single construction path:** One gateway builder wires explicit dependencies
  and limits so startup reads like the request flow; callers and tests update
  together instead of keeping obsolete constructors.
- **Best-effort usage logging + in-Redis reserve/settle:** Removed durable
  Redis AOF admission guards, ownership leases, recovery loops, and retention
  sweeps to keep the codebase focused on core LLM inference engineering. Usage
  rows keep a unique `request_id` per attempt (`:attempt-2` on retry). See
  [README.md](../README.md#known-limitations).
- **Local routing, queues, and circuit breakers:** Slot limits, FIFO queues,
  assigned-request counts, and generation-driven circuit breakers stay in the
  gateway process. Health probes (`/health`) cannot close an open circuit; only
  a real cooldown chat trial can.
- **Bounded failover (`GATEWAY_MAX_ATTEMPTS`, `1` or `2`):** Prompt-counting
  transport/5xx failures and pre-commitment failures can move once to another
  backend within the shared queue-timeout budget. Once headers or stream bytes
  are committed to the client, failures terminate without replay.
- **Separate pure-stdlib eval harness (`cmd/eval`, `internal/eval`):** Split
  into `project`, `run`, and `score` over versioned JSON/JSONL files with zero
  imports from gateway packages, so measurements stay independent and the
  production `Dockerfile` builds only `./cmd/gateway`. Legacy Python scripts
  under `bench/` remain frozen for historical reproduction.

## 6. Configuration

Defaults are validated by subsystem in `cmd/gateway/config*.go`. Durations accept Go values (`500ms`, `30s`) and must be positive.

`key-create` reads only the Postgres settings and `GATEWAY_AUTH_LOOKUP_TIMEOUT`.
Request limits, daily tokens and the output cap must each be between 1 and
9,007,199,254,740,991 so Redis Lua can represent them exactly. At request time
the gateway also checks that daily tokens plus the current grace fit this range.

| Environment variable | Default | Controls |
| --- | --- | --- |
| `GATEWAY_DATABASE_URL` | Required | PostgreSQL connection URL |
| `GATEWAY_DATABASE_MAX_CONNS` | `10` | Max shared Postgres connections |
| `GATEWAY_DATABASE_CONNECT_TIMEOUT` | `5s` | Postgres pool/connection deadline |
| `GATEWAY_AUTH_LOOKUP_TIMEOUT` | `2s` | Auth lookup and local key insert deadline |
| `GATEWAY_AUTH_CACHE_TTL` | `30s` | Cached identity lifetime |
| `GATEWAY_AUTH_CACHE_CAPACITY` | `1024` | Max cached identities |
| `GATEWAY_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis URL (`redis://` or `rediss://`) |
| `GATEWAY_REDIS_MAX_CONNS` | `10` | Max shared Redis connections |
| `GATEWAY_REDIS_CONNECT_TIMEOUT` | `2s` | Redis startup/connection deadline |
| `GATEWAY_RATE_LIMIT_TIMEOUT` | `500ms` | Request-credit decision deadline |
| `GATEWAY_QUOTA_GRACE_PERCENT` | `0` | Shared daily overrun percentage (`0`–`100`) |
| `GATEWAY_QUOTA_COUNT_TIMEOUT` | `2s` | Template render + tokenize deadline |
| `GATEWAY_QUOTA_REDIS_TIMEOUT` | `500ms` | Token reserve/settle deadline |
| `GATEWAY_QUOTA_COUNT_MAX_BYTES` | `8388608` | Max counting response body bytes |
| `GATEWAY_METRICS_KEY_CAPACITY` | `0` | Max distinct key labels (`0` groups all as `other`) |
| `GATEWAY_METRICS_MAX_SCRAPES` | `2` | Max simultaneous `/v1/metrics` scrapes |
| `GATEWAY_METRICS_SCRAPE_TIMEOUT` | `2s` | Scrape response deadline |
| `GATEWAY_USAGE_WRITE_TIMEOUT` | `2s` | Best-effort Postgres usage insert deadline |
| `GATEWAY_USAGE_MAX_BYTES` | `65536` | JSON capture and SSE event observation bound |
| `GATEWAY_ADDR` | `:8080` | Public listener address |
| `GATEWAY_UPSTREAM_URL` | Unset | Single backend URL (`primary`); exclusive with `GATEWAY_BACKENDS` |
| `GATEWAY_BACKENDS` | Unset | JSON array of 1–16 backends with unique names and normalized URLs (scheme, host, port and escaped base path, ignoring one trailing slash) |
| `GATEWAY_UPSTREAM_TIMEOUT` | `30s` | Total upstream deadline per model-list/JSON-chat attempt |
| `GATEWAY_UPSTREAM_CONNECT_TIMEOUT` | `5s` | TCP connect + TLS handshake deadline |
| `GATEWAY_UPSTREAM_HEADER_TIMEOUT` | `30s` | Upstream response-header wait |
| `GATEWAY_STREAM_IDLE_TIMEOUT` | `30s` | Upstream stream read gap, each downstream write or flush, and terminal SSE delivery |
| `GATEWAY_READINESS_TIMEOUT` | `2s` | Health probe deadline |
| `GATEWAY_BACKEND_SLOTS` | `1` | Local active slots per backend (match `--parallel`) |
| `GATEWAY_BACKEND_QUEUE_CAPACITY` | `4` | Max waiting chat requests per backend |
| `GATEWAY_BACKEND_QUEUE_TIMEOUT` | `5s` | Cumulative queue wait budget (returns `503`) |
| `GATEWAY_BACKEND_HEALTH_INTERVAL` | `5s` | Probe interval per backend |
| `GATEWAY_BACKEND_HEALTH_FAILURES` | `3` | Consecutive failures to mark unhealthy |
| `GATEWAY_BACKEND_HEALTH_SUCCESSES` | `2` | Consecutive successes to mark healthy |
| `GATEWAY_BACKEND_CIRCUIT_FAILURES` | `3` | Consecutive eligible generation failures to open circuit |
| `GATEWAY_BACKEND_CIRCUIT_COOLDOWN` | `10s` | Delay before one recovery chat trial |
| `GATEWAY_MAX_BODY_BYTES` | `1048576` | Chat body limit (`413` oversized, `400` bad JSON, `415` bad type) |
| `GATEWAY_MAX_TOKENS` | `1024` | Output-token cap and omitted default |
| `GATEWAY_MAX_ATTEMPTS` | `2` | Backend selections per chat (`1` disables failover/retry) |
| `GATEWAY_READ_TIMEOUT` | `10s` | Incoming header + body read deadline |
| `GATEWAY_READ_HEADER_TIMEOUT` | `5s` | Incoming header read deadline |
| `GATEWAY_IDLE_TIMEOUT` | `60s` | Idle client connection wait |
| `GATEWAY_SHUTDOWN_TIMEOUT` | `10s` | Graceful drain deadline |
| `GATEWAY_SHUTDOWN_CLEANUP_TIMEOUT` | `3s` | Extra accounting wait after forced cancel |

## 7. Planned architecture (Phases 2-6)

These components are specified in [SPEC.md](SPEC.md) and not yet implemented:

- **Phase 2 (remaining):** `gateway_rejected_total{reason="rate_limit"}`,
  `gateway_backend_healthy{backend}`, and deployed overload/hang/recovery runs via `cmd/eval`.
- **Phase 3:** verified prefix caching behavior on one pinned `llama.cpp`
  backend, including cache-hit `usage.prompt_tokens` checks.
- **Phase 4:** pre-selection rendering and rendezvous-hash prefix affinity
  routing with queue-depth fallback (`gateway_prefix_route_total`).
- **Phase 5:** engine cache signals or bounded expiring prefix prediction index
  with wait-plus-prefill cost estimation.
- **Phase 6:** reproducible three-policy comparison on matching replicas (or
  documented local hardware limitation) with published raw results.
