# Architecture

`llmgate` is an OpenAI-compatible Go gateway for `llama.cpp`. Phases 1 and the
core routing, queueing, circuit-breaker, and failover mechanisms of Phase 2 are
implemented. Open-loop load testing, `rate_limit` / backend-health metrics, a
Grafana dashboard, and Phases 3 through 6 (prefix caching and routing
experiments) are planned in [SPEC.md](SPEC.md).

See [README.md](../README.md) for the quick start, configuration defaults,
and commands; [CONTEXT.md](CONTEXT.md) for glossary terms;
[BENCHMARKS.md](BENCHMARKS.md) for current baselines; and
[EXPERIMENTS.md](EXPERIMENTS.md) for historical runs.

## 1. High-level overview

Everything runs inside one Go gateway process talking to shared Postgres, shared
Redis, and one to 16 named `llama.cpp` inference servers:

- **Public listener (`:8080`)** handles chat completions, model listing,
  liveness, readiness, and Prometheus scrapes.
- **Admin listener (`127.0.0.1:8082`, optional)** handles API-key creation and
  revocation on loopback with a separate operator token.
- **Background workers** probe backend `/health` endpoints, flush durable Redis
  accounting records to Postgres in batches, recover expired request owners,
  monitor Redis AOF space, and prune old accounting rows.

```mermaid
flowchart TD
    Client["Client (API key)"] --> Pub["Public listener (:8080)"]
    Scraper["Prometheus scraper"] --> Metrics["GET /v1/metrics"]
    Op["Operator (admin token)"] -.->|"loopback only (optional)"| Admin["Admin listener (:8082)"]

    subgraph Gateway["llmgate (single Go process)"]
        Pub --> Ingress["Logging, metrics, AOF storage guard"]
        Ingress --> Routes["Mux, auth + cache, Redis rate limit"]
        Routes --> Routing["Router, circuits, per-backend FIFO queues"]
        Routing --> Prep["Prompt count, daily quota, durable admission"]
        Prep --> Proxy["JSON / SSE reverse proxy + usage observer"]
        Metrics
        Admin

        HealthWorker["Health monitor (1 worker/backend)"]
        AcctWorker["Accounting writer, heartbeat, retention"]
    end

    subgraph Storage["Shared storage"]
        Redis["Redis (AOF always, noeviction, WAITAOF)"]
        Postgres["Postgres (keys, admissions, usage)"]
    end

    subgraph Backends["llama.cpp backends (1 to 16 named targets)"]
        B1["backend-gpu (or primary)"]
        B2["backend-cpu (or replica)"]
    end

    Routes -.->|"cache miss"| Postgres
    Routes -->|"token bucket"| Redis
    Prep -->|"apply-template / tokenize"| Backends
    Prep -->|"reserve + admit (WAITAOF)"| Redis
    Proxy -->|"generate (JSON / SSE)"| Backends
    Proxy -.->|"finalize (WAITAOF) + settle"| Redis

    Admin -.-> Postgres
    Admin -.->|"cancel active requests"| Routes
    HealthWorker -.->|"GET /health"| Backends
    HealthWorker -.->|"health snapshots"| Routing
    AcctWorker <-->|"leases + ready records"| Redis
    AcctWorker -.->|"RecordBatch + prune"| Postgres
```

*Solid arrows follow a client request; dashed arrows show background, miss,
recovery, or operator paths.*

**Design rules across the whole system:**

- **Fail closed before inference:** unsafe Redis AOF storage, failed Redis
  admission, unavailable Postgres health markers, or auth misses during a
  database outage stop new chat with `503` before generation.
- **Keep backend work local:** queues, slot limits, assignment counts, circuit
  state, and active-request cancellation live in each gateway process. Adding a
  second gateway multiplies local slot allowances.
- **Never replay after commitment:** once headers (even informational), body
  bytes, or a flush go out toward the client, failover stops.
- **Never store secrets or bodies in telemetry:** API keys are stored as SHA-256
  hashes; prompts, answers, credentials, and raw errors stay out of logs,
  metrics, and accounting rows.

## 2. Package layout

`cmd/gateway` wires dependencies and owns server lifecycle. Each `internal/`
package owns one concern; no internal package keeps old phase-specific
constructors.

```mermaid
flowchart LR
    Cmd["cmd/gateway"] --> ReqLog["requestlog"]
    Cmd --> Metrics["metrics"]
    Cmd --> Acct["accounting"]
    Cmd --> Backend["backend"]
    Cmd --> Admin["admin"]
    Cmd --> GW["gateway"]

    GW --> Auth["auth"]
    GW --> RL["ratelimit"]
    GW --> Router["router"]
    GW --> Quota["quota"]
    GW --> Usage["usage"]
    GW --> Proxy["proxy"]
    GW --> API["api"]

    Router --> Queue["queue"]
    Usage --> Acct
    Auth --> Store["store"]
    Admin --> Store
    Admin --> Auth
    Acct --> Store
    Acct --> Quota
    RL --> Redis["Redis"]
    Quota --> Redis
    Acct --> Redis
    Store --> PG["Postgres"]
```

| Package | Owns | Boundary |
| --- | --- | --- |
| [`cmd/gateway`](../cmd/gateway/run.go) | Configuration, component assembly, shared resources, listeners, shutdown, and local key-creation command. | Connects packages into a running service; handlers own request behavior. |
| [`internal/gateway`](../internal/gateway/handler.go) | Public routes, validation, chat attempts, response commitment, and finalization. | Backend validates generation-specific fields. |
| [`internal/auth`](../internal/auth/handler.go) | Caller identity, bounded identity cache, active-request tracking, and revocation coordination. | `store` persists keys; cancellation tracking belongs to this process. |
| [`internal/ratelimit`](../internal/ratelimit/handler.go) | Redis-backed atomic request admission and its deadline. | Request credits count HTTP requests, not generated tokens. |
| [`internal/quota`](../internal/quota/limiter.go) | Exact backend prompt counting, atomic daily reservations, output caps, and settlement. | Backend enforces generation limits; Redis owns shared budget state. |
| [`internal/proxy`](../internal/proxy/forward.go) | Upstream HTTP forwarding, credential removal, JSON deadlines, and streaming flushes and idle cancellation. | `gateway` selects response mode; backend generates tokens. |
| [`internal/router`](../internal/router/router.go) | Healthy least-loaded selection, circuit breakers, and local assignment lifetimes. | Does not retry or own health probes; caller releases inference assignments. |
| [`internal/queue`](../internal/queue/queue.go) | Local FIFO inference capacity and bounded waiting. | Chat owns slot release; no quota or durable accounting state. |
| [`internal/backend`](../internal/backend/registry.go) | Periodic health monitoring and snapshot-based readiness. | Publishes snapshots shared by readiness and routing. |
| [`internal/usage`](../internal/usage/recorder.go) | Bounded JSON/SSE observation and durable admission/final handoffs. | Returns the observed outcome and writes usage when called; `gateway` owns metrics and quota finalization. |
| [`internal/accounting`](../internal/accounting/queue.go) | Shared durable Redis slots, owner fencing, recovery, settlement replay, and retention. | Postgres and quota settlement finish before Redis acknowledgment; no inference body is retained. |
| [`internal/store`](../internal/store/usage.go) | Postgres pool setup, key lifecycle, and atomic accounting batches. | Callers own pool lifetime and operation deadlines. |
| [`internal/admin`](../internal/admin/handler.go) | Operator-token authentication and private key-management routes. | Creation calls `store`; revocation calls the shared authenticator. |
| [`internal/metrics`](../internal/metrics/metrics.go) | Private Prometheus registry, bounded key labels, request observations, TTFT, active streams, and scraping. | Authentication tags identity; the usage observer supplies streaming events. Scraping reads no external dependencies. |
| [`internal/requestlog`](../internal/requestlog/handler.go) | Request IDs and start/finish logs around handlers. | Normal handler return does not establish successful inference or delivery. |
| [`internal/api`](../internal/api/error.go) | Shared JSON error envelope and writing it to HTTP responses. | Callers choose the status and error details. |
| [`cmd/eval`](../cmd/eval/main.go) | CLI for `project`, `run`, and `score` subcommands over frozen eval schedules. | Independent tool; not included in the gateway container image. |
| [`internal/eval`](../internal/eval/runner.go) | Versioned schedule/projection/manifest/JSONL schemas, strict JSON/SSE parser, open-loop monotonic runner, and offline 3-verdict scorer. | Pure Go stdlib; imports no gateway packages so measurements stay independent. |

## 3. State and trust boundaries

| Store | Location | Contents | Scope and failure rule |
| --- | --- | --- | --- |
| Postgres | Shared database | Key SHA-256 hashes, identities, configured limits, revocation timestamps, delivered admissions, and final usage | Authoritative for keys and delivered records. Misses fail `503` when down; detected delivery failure pauses chat even for cached keys. |
| Redis | Shared instance (AOF `always`, `noeviction`) | Request buckets (`llmgate:requests:v1:<key_id>`), daily token state (`llmgate:tokens:v1:<key_id>`), durable 8 KiB accounting slots (`llmgate:accounting:v1:records`), ready set, writer/owner leases, and Postgres-health marker | Shared across gateways using the same DB. Disk sync via `WAITAOF` before inference; no local disk-loss protection. |
| Process memory | Each gateway | Bounded FIFO auth cache, active-request cancellation registry, backend health snapshots, assignment counts, FIFO queues, circuit state, and Prometheus registry | Local to one process. Resets on restart. |
| Request context | Per HTTP request | Request ID, logger, authenticated key identity, metrics state, and cancellation chain | Child deadlines for auth, rate limit, counting, and Redis do not limit stream lifetime. |

## 4. Request flow and component deep dives

### 4.1 One chat request end-to-end

For `POST /v1/chat/completions`, middleware runs in this exact order. Public
probes (`/v1/healthz`, `/v1/readyz`) and scrapes (`/v1/metrics`) bypass storage
guards, authentication, rate limiting, and inference queues. GET and HEAD on
`/v1/models` pass the storage guard, authenticate and spend a request credit,
then select a healthy backend without queueing or reserving token quota.

```mermaid
flowchart TD
    Req["POST /v1/chat/completions"] --> Log["1. requestlog (assign X-Request-ID, start timer)"]
    Log --> Met["2. metrics.Observe (wrap writer, record duration on exit)"]
    Met --> Guard["3. accounting.Protect (reject 503 if AOF unsafe/full)"]
    Guard --> Auth["4. auth (cache or Postgres lookup + active registry)"]
    Auth --> RL["5. ratelimit (Redis token bucket; spend 1 credit)"]
    RL --> Val["6. Validate content-type, size, JSON, stream, max_tokens"]

    Val --> Loop["7. Attempt loop (max 1 or 2 selections)"]
    Loop --> Acq["router.Acquire + queue.Acquire (bounded FIFO wait)"]
    Acq --> Count["quota.Admit (apply-template + tokenize + Redis reserve)"]
    Count --> Admit["usage.Observe (Redis WAITAOF admission slot)"]
    Admit --> Prox["proxy (strip Authorization, forward JSON or SSE)"]
    Prox --> Done["Classify outcome + update circuit breaker"]
    Done --> Rel["Stop active gauge + release slot & assignment"]
    Rel --> Fin["usage.Write (Redis WAITAOF final slot)"]
    Fin --> Settle["Permit.Finish (refund unused output on completed usage)"]
    Fin -.->|"pre-commit 502/503/504 or transport err"| Loop
    Acq -.->|"health lost or circuit opened"| Loop
    Count -.->|"counting transport/read/5xx err"| Loop
```

#### Read the code

For `POST /v1/chat/completions` with `stream: true`, follow these entry points:

1. [`run`](../cmd/gateway/run.go) constructs dependencies and assembles handlers.
2. [`requestlog.NewHandler`](../internal/requestlog/handler.go) surrounds
   [`metrics.Metrics.Observe`](../internal/metrics/metrics.go) and
   [`accounting.Queue.Protect`](../internal/accounting/storage.go), then
   [`gateway.NewHandler`](../internal/gateway/handler.go), which matches the route.
3. [`auth.handler.ServeHTTP`](../internal/auth/handler.go) authenticates and
   registers the request through [`lookupAndRegister`](../internal/auth/active.go).
4. [`ratelimit.handler.ServeHTTP`](../internal/ratelimit/handler.go) checks admission
   through [`RedisStore.Take`](../internal/ratelimit/store.go) and
   [`bucket.lua`](../internal/ratelimit/bucket.lua).
5. [`chatHandler.ServeHTTP`](../internal/gateway/chat.go) validates the body.
   [`forward` and `attempt`](../internal/gateway/attempt.go) own the retry loop and
   call [`Router.Acquire`](../internal/router/router.go) to select a healthy backend
   and wait through [`Queue.Acquire`](../internal/queue/queue.go), then select its
   response mode. [`Limiter.Admit`](../internal/quota/limiter.go) counts
   input and reserves output. [`Recorder.Observe`](../internal/usage/recorder.go)
   hands admission to [`accounting.Queue`](../internal/accounting/queue.go)
   before preparing the response observer. The handler supplies the first-data
   notification for metrics, and starts proxy metrics.
6. [`streamHandler.ServeHTTP`](../internal/proxy/stream.go) adds idle cancellation;
   [`newForwarder`](../internal/proxy/forward.go) rewrites the upstream request.
   Go's reverse proxy copies the response through the
   [observer](../internal/usage/observe.go). JSON delivery instead uses
   [`NewNonStreamingHandler`](../internal/proxy/nonstream.go) and a total deadline.
7. On normal return or panic unwinding, the chat handler releases the active-stream
   gauge and inference slot, then gets the outcome from [`Observation.Finish`](../internal/usage/recorder.go).
   It calls [`Recorder.Write`](../internal/usage/recorder.go) for the bounded
   durable final handoff, then settles the permit through
   [`Permit.Finish`](../internal/quota/limiter.go) only when handoff succeeds.
   JSON and undeliverable SSE aborts continue after cleanup; a delivered terminal
   SSE error lets the response finish.

### 4.2 Authentication, caching, and active revocation

Both listeners share one `Authenticator`. Admin revocation updates Postgres
first, then bumps a generation counter, clears every cached identity for that
key, and cancels active requests after releasing the mutex. In-flight lookups
crossing a revocation retry within their lookup deadline so stale reads cannot
bypass revocation or repopulate the cache.

```mermaid
flowchart TD
    In["Protected request (Bearer key)"] --> Hash["SHA-256 hash presented key"]
    Hash --> Cache{"Unexpired FIFO cache hit?"}
    Cache -->|Yes| Reg["Under mutex: check generation & register cancel func"]
    Cache -->|No| PG["LookupKey in Postgres (bounded deadline)"]
    PG -->|Found| Gen{"Generation unchanged?"}
    Gen -->|Yes| Fill["Store in cache (if not expired) & register cancel"]
    Gen -->|No| Retry["Retry within lookup deadline"]
    PG -->|"Missing / revoked"| R401["401 Unauthorized"]
    PG -->|"DB error / timeout"| R503["503 Service Unavailable"]
    Reg --> Next["Enter rate limiter (child deadline ended)"]
    Fill --> Next

    Op["DELETE /v1/admin/keys/{id} (loopback)"] --> OpAuth["Constant-time operator token check"]
    OpAuth --> RevDB["RevokeKey in Postgres"]
    RevDB -->|"committed"| Inval["Under mutex: bump generation, evict key, snapshot cancels"]
    Inval -.->|"after unlock: cancel active ctx"| Next
```

Cache hits do not renew expiry. During a Postgres outage, unexpired cached
identities can still authenticate (models continue; chat still requires a healthy
Postgres writer marker in Redis), while cache misses fail closed with `503`.
Direct SQL revocation bypasses this process's cache and cancellation registry;
other gateway processes receive no local revocation signal.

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
marker. A completed 2xx response resets the streak. Client or ownership
cancellation, failed client writes or flushes, HTTP 4xx responses, token-counting
errors, quota failures, and accounting failures are neutral. An explicit backend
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
counting responses, shared quota errors, and durable-admission failures are not
retried.

Each generated attempt releases its inference assignment and saves final usage
before the next can start. Failed final handoff stops retry. Unknown
consumption keeps its quota charge. A retry recounts on its new backend,
obtains a fresh reservation, and records a separate durable admission; it may
receive `429` if the first attempt left insufficient budget. If no alternate
can enter its bounded queue, the client receives the original upstream failure.

The public request ID stays unchanged. Selection one uses that durable ID if it
reaches inference; selection two appends `:attempt-2`. After a queued reroute,
the only inference row therefore has the suffix, with no row for queued-only
work. Selection one's usage interval starts at client arrival; selection two
starts before its own queue wait, even when it is the only inference row.
Captured failures have HTTP status zero in their usage row. Public HTTP status
and full request duration still appear once in request metrics.

### 4.4 Durable accounting, recovery, and quota settlement

`accounting.Queue` decouples disk-acknowledged inference admission from batched
Postgres writes. Each request reserves two fixed 8 KiB payload slots in Redis
(`a:<id>` and `f:<id>`) before generation so finalization can always replace its
reserved slot, even under Redis memory pressure.

```mermaid
flowchart TD
    Admit["quota.Admit + usage.Observe"] -->|"Lua admit + WAITAOF"| RSlots["Redis: llmgate:accounting:v1:records (2 x 8 KiB/req)"]
    RSlots -->|"owner lost / expired"| Rec["recover.lua (interrupted, NULL tokens, recovered=true)"]
    Fin["usage.Write (proxy end/abort)"] -->|"Lua finalize + WAITAOF"| RSlots

    HB["Owner heartbeat (every lease/3)"] -.->|"renew owner or cancel local active"| RSlots
    Guard["Storage check (AOF enabled, ok, below threshold)"] -.->|"false: cancel active, Protect returns 503"| Admit

    subgraph Writer["Leased background writer (Queue.Run)"]
        Poll["Poll FlushInterval (drain up to 8 full batches)"] --> Batch["store.RecordBatch (1 Postgres tx)"]
        Batch --> Settle["Idempotent quota.Settle (original UTC day)"]
        Settle --> Ack["Lua ack (free final slots if unchanged)"]
    end

    RSlots --> Poll
    Rec --> Poll
    Batch --> PG["Postgres (admissions + immutable usage)"]
    Ack -.->|"delete acked final / update health marker"| RSlots
    Prune["Retention sweep (30d default, bounded tx)"] -.-> PG
```

#### Token allowance ownership

`quota.Limiter` reserves the exact rendered prompt count plus the smaller of
requested output and remaining available budget against the key's UTC day in
Redis. A prompt leaving no room for one output token is rejected with `429`.
Alternative generation-limit aliases are normalized into one capped
`max_tokens`, and streams request final usage.

Token IDs must be integers from 0 through 2,147,483,647. Only an empty
rendered prompt can have an empty token list. Malformed counts fail without retry.

A confirmed reservation that races cancellation or a failed durable admission
triggers a zero-charge refund under an independent Redis deadline. An ambiguous
reserve error cannot authorize a refund. If the store confirms admission after
cancellation or timeout, the recorder uses a fresh write deadline to close it
as canceled.
The queued outcome marks generation as skipped so delivery and permit release
both settle at zero, whichever reaches Redis first.

Completed responses with valid usage refund unused output. Uncertain outcomes
retain the full allowance while releasing the pending marker. Failed final handoff leaves the marker pending. Late settlement
cannot refund a new day's account. Quota grace percentage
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
and backend error payloads are `failed`. Cancellation or revocation is `canceled`.
Aborts, write or flush failures and premature SSE EOF are `interrupted`.

Each attempt records its upstream HTTP status, including a 502, 503 or 504
withheld for retry. Transport failures without a response have status zero.
Final handoff uses `context.WithoutCancel` with its own timeout so client
cancellation cannot skip accounting.

The owner keeps failed final writes in its bounded active set and retries up to
one batch per poll before checking shared health. Redis checks the owner,
admission bytes and existing final on every retry. A gateway attempt that exits
without handing off a final becomes eligible for interrupted recovery only
after its cleanup finishes. Canceling the admission context alone leaves live
work untouched. If the owner dies, lease expiry still recovers blank slots.

When no records or expired owners need attention, fresh shared health skips
redundant writer leases and Postgres probes. Once half the health lifetime has
elapsed, an empty batch probes Postgres. A failed delivery clears shared
admission health; a stalled or dead writer loses health after
`2 * write timeout + 2 * flush interval`. Recovered rows use `recovered = true`
and measure admission-to-recovery time rather than observed inference duration.

A storage guard runs before protected routes can write rate-limit state. When
AOF writes fail or the AOF admission threshold is reached, it rejects models
(GET and HEAD) and chat with `503` and cancels active generation. While Redis
still accepts durable writes, the gateway renews the existing lease and retries
reserved finals even at the admission threshold. Delivery resumes when storage is healthy. Local
Redis AOF does not protect against disk loss or stale-replica failover.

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
connection aborts. Before final headers, local revocation returns `401` even
during rate limiting, queueing or model forwarding. Lost accounting ownership
returns `503`. Both abort an already committed response. Disconnects and forced
connection closure stop work without sending an error. Backend decoding stop
must be verified separately.

#### Prometheus measurement boundaries

Each gateway process owns a private registry with no default process or Go
runtime collectors. Public request counters and duration histograms finish after
handler exit or panic unwinding, including quota settlement and usage writes.
Scrapes (`/v1/metrics`) and the admin listener are excluded. Status is the
observed HTTP status, or `none` when cancellation or panic ends before headers.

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
    Pools --> Acct["Start accounting loop"]
    Acct --> Health["Start health monitors"]
    Health --> Bind["Bind public (+ admin) listeners"]
    Bind --> Serve["Serve traffic"]
    Serve --> Drain["Close admission & drain"]
    Drain --> Force["Force-close & cancel ctxs"]
    Force --> Wait["Bounded cleanup wait (settlement + usage)"]
    Wait --> Stop["Stop health & accounting workers"]
    Stop --> Close["Close transport, Redis, Postgres"]
```

[`run`](../cmd/gateway/run.go) validates [subsystem config](../cmd/gateway/config.go)
once, opens Postgres and Redis, verifies Redis persistence (`appendonly yes`,
`appendfsync always`, `noeviction`), starts `accounting.Queue.Run` and
`backend.Registry.Run` on independent contexts, and binds both enabled
listeners before either serves. On signal or unexpected listener exit,
[`runServers`](../cmd/gateway/server.go) closes admission atomically, drains
within `shutdownTimeout`, force-closes overdue connections, and waits up to
`shutdownCleanupTimeout` for active handlers to finish accounting before
stopping background workers and closing pools.

#### Container boundaries

Compose starts Postgres and Redis with named volumes, runs migrations to
completion, and waits for healthy backend(s) before starting the gateway. The
model is mounted read-only. The gateway runs as a non-root user with a
read-only root filesystem. Only the gateway, Postgres, and Redis publish host
ports, all on loopback; backends stay on the container network and admin HTTP
stays on container loopback (disabled by default). Docker's stop grace covers
drain, cleanup, and the pinned `pgx` driver's failed-connection teardown.

## 5. Key design decisions

Active non-obvious choices that shape the system:

- **Single construction path:** One gateway builder wires explicit dependencies
  and limits so startup reads like the request flow; callers and tests update
  together instead of keeping obsolete constructors.
- **Durable accounting via Redis AOF (`always`, `noeviction`, `WAITAOF`):**
  Every admitted request records ownership before inference starts and flushes
  finals to Postgres in batches, so process crashes recover interrupted work
  with unknown counts instead of silently dropping usage.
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
| `GATEWAY_USAGE_WRITE_TIMEOUT` | `2s` | Redis handoff and Postgres batch deadline |
| `GATEWAY_USAGE_MAX_BYTES` | `65536` | JSON capture and SSE event observation bound |
| `GATEWAY_ACCOUNTING_MAX_PENDING` | `1024` | Shared active + undelivered capacity |
| `GATEWAY_ACCOUNTING_BATCH_SIZE` | `64` | Max requests per Postgres flush tx |
| `GATEWAY_ACCOUNTING_FLUSH_INTERVAL` | `250ms` | Idle background flush poll interval |
| `GATEWAY_ACCOUNTING_LEASE_TIMEOUT` | `30s` | Request-owner lease (`> 3 × (write + poll)`) |
| `GATEWAY_ACCOUNTING_MAX_AOF_BYTES` | `268435456` | AOF admission budget |
| `GATEWAY_ACCOUNTING_RETENTION` | `720h` | Age before final accounting rows can prune |
| `GATEWAY_ACCOUNTING_PRUNE_INTERVAL` | `1h` | Retention sweep interval |
| `GATEWAY_ADMIN_ENABLED` | `false` | Enable loopback admin HTTP |
| `GATEWAY_ADMIN_ADDR` | `127.0.0.1:8082` | Literal loopback IP and port |
| `GATEWAY_ADMIN_TOKEN` | Unset | Required when enabled (32–256 URL-safe ASCII) |
| `GATEWAY_ADMIN_MAX_BODY_BYTES` | `4096` | Admin create body limit |
| `GATEWAY_ADMIN_CREATE_TIMEOUT` | `2s` | Admin insert deadline |
| `GATEWAY_ADMIN_REVOKE_TIMEOUT` | `2s` | Admin revoke deadline |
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
  `gateway_backend_healthy{backend}`, Prometheus scraping, one Grafana dashboard
  under `deploy/grafana/`, and deployed overload/hang/recovery runs via `cmd/eval`.
- **Phase 3:** verified prefix caching behavior on one pinned `llama.cpp`
  backend, including cache-hit `usage.prompt_tokens` checks.
- **Phase 4:** pre-selection rendering and rendezvous-hash prefix affinity
  routing with queue-depth fallback (`gateway_prefix_route_total`).
- **Phase 5:** engine cache signals or bounded expiring prefix prediction index
  with wait-plus-prefill cost estimation.
- **Phase 6:** reproducible three-policy comparison on matching replicas (or
  documented local hardware limitation) with published raw results.
