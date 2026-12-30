# Architecture

`llmgate` is an OpenAI-compatible Go gateway for `llama.cpp`. Phases 1 and the
core routing, queueing, circuit-breaker, and failover mechanisms of Phase 2 are
implemented. Open-loop load testing, `rate_limit` / backend-health metrics, a
Grafana dashboard, and Phases 3 through 6 (prefix caching and routing
experiments) are planned in [SPEC.md](SPEC.md).

See [README.md](../README.md) for the quick start and commands,
[Configuration](#6-configuration) for defaults, [CONTEXT.md](CONTEXT.md) for glossary terms;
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
    Client["OpenAI client"] --> Public["Public API · 8080"]
    Scraper["Prometheus"] -.->|Scrape metrics| Public
    Operator["Operator"] -.-> Admin["Optional loopback API · 8082"]
    subgraph Gateway["llmgate"]
        Public --> Chat["Chat handler"]
        Admin
        Workers["Health and accounting workers"]
    end
    Chat -->|Count and generate| Servers["llama.cpp backends"]
    Chat -->|Rate limits, quota and accounting| Redis["Redis"]
    Public -.->|Key cache miss| DB["Postgres"]
    Admin -.->|Manage keys| DB
    Workers -.->|Probe health| Servers
    Workers -.->|Read pending records| Redis
    Workers -.->|Write usage| DB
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

The gateway and evaluator build as separate binaries. Follow each entry point
to the packages it wires together, including dependencies passed through
interfaces. Short package names are relative to `internal/`.

```mermaid
flowchart LR
    Main["cmd/gateway/main.go"] --> Run["run.go"]
    Run --> Keys["key_create.go"]
    Run --> Setup["config.go / backends.go / server.go"]
    Run --> HTTP["requestlog / metrics"]
    Run --> Admin["admin"]
    Admin --> Access["auth / store"]
    Run --> Gateway["internal/gateway"]
    Gateway --> Checks["api / auth / ratelimit"]
    Gateway --> Route["router"]
    Route --> Capacity["queue"]
    Run --> Health["backend"]
    Gateway --> Forward["quota / proxy"]
    Gateway --> Usage["usage"]
    Usage --> Accounting["accounting"]
    Accounting --> Persist["quota / store"]

    Eval["cmd/eval/main.go"] --> Modules["internal/eval"]
    Modules --> Inputs["schema / generate / evidence"]
    Modules --> Execution["runner / parse / score"]
```

| Layer | Responsibility | Key files |
| --- | --- | --- |
| Gateway entry point | Load configuration, wire handlers and manage server lifetime. | [`cmd/gateway/main.go`](../cmd/gateway/main.go), [`cmd/gateway/run.go`](../cmd/gateway/run.go), [`cmd/gateway/server.go`](../cmd/gateway/server.go) |
| Public HTTP | Log requests, collect metrics, validate chat requests and format errors. | [`requestlog/handler.go`](../internal/requestlog/handler.go), [`metrics/metrics.go`](../internal/metrics/metrics.go), [`gateway/handler.go`](../internal/gateway/handler.go), [`gateway/chat.go`](../internal/gateway/chat.go), [`api/error.go`](../internal/api/error.go) |
| Access control | Manage keys, authenticate callers and enforce request limits. | [`cmd/gateway/key_create.go`](../cmd/gateway/key_create.go), [`admin/handler.go`](../internal/admin/handler.go), [`auth/handler.go`](../internal/auth/handler.go), [`store/keys.go`](../internal/store/keys.go), [`ratelimit/handler.go`](../internal/ratelimit/handler.go) |
| Backend selection | Track health, choose a backend and bound each FIFO queue. | [`backend/registry.go`](../internal/backend/registry.go), [`backend/readiness.go`](../internal/backend/readiness.go), [`router/router.go`](../internal/router/router.go), [`router/circuit.go`](../internal/router/circuit.go), [`queue/queue.go`](../internal/queue/queue.go) |
| Generation | Coordinate retries, reserve tokens and forward JSON or SSE. | [`gateway/attempt.go`](../internal/gateway/attempt.go), [`quota/limiter.go`](../internal/quota/limiter.go), [`proxy/forward.go`](../internal/proxy/forward.go) |
| Accounting | Observe usage, recover interrupted attempts and persist batches. | [`usage/recorder.go`](../internal/usage/recorder.go), [`usage/observe.go`](../internal/usage/observe.go), [`accounting/queue.go`](../internal/accounting/queue.go), [`store/usage.go`](../internal/store/usage.go) |
| Evaluation | Generate schedules, run workloads and score recorded results independently of the gateway. | [`cmd/eval/main.go`](../cmd/eval/main.go), [`eval/schema/`](../internal/eval/schema/), [`eval/generate/`](../internal/eval/generate/), [`eval/evidence/`](../internal/eval/evidence/), [`eval/parse/`](../internal/eval/parse/), [`eval/runner/runner.go`](../internal/eval/runner/runner.go), [`eval/score/`](../internal/eval/score/) |

## 3. State and trust boundaries

| Store | Location | Contents | Scope and failure rule |
| --- | --- | --- | --- |
| Postgres | Shared database | Key SHA-256 hashes, identities, configured limits, revocation timestamps, delivered admissions, and final usage | Authoritative for keys and delivered records. Misses fail `503` when down; detected delivery failure pauses chat even for cached keys. |
| Redis | Shared instance (AOF `always`, `noeviction`) | Request buckets (`llmgate:requests:v1:<key_id>`), daily token state (`llmgate:tokens:v1:<key_id>`), durable 8 KiB accounting slots (`llmgate:accounting:v1:records`), ready set, writer/owner leases, and Postgres-health marker | Shared across gateways using the same DB. Disk sync via `WAITAOF` before inference; no local disk-loss protection. |
| Process memory | Each gateway | Bounded FIFO auth cache, active-request cancellation registry, backend health snapshots, assignment counts, FIFO queues, circuit state, and Prometheus registry | Local to one process. Resets on restart. |
| Request context | Per HTTP request | Request ID, logger, authenticated key identity, metrics state, and cancellation chain | Child deadlines for auth, rate limit, counting, and Redis do not limit stream lifetime. |

## 4. How the gateway handles requests

### 4.1 How chat works

An admitted chat request spends one rate-limit credit. Each generation needs its own
token reservation and durable usage record, even when the client sees one reply.

```mermaid
flowchart TD
    Guard{"Redis AOF safe?"} -->|Yes| Check["Check key, rate and request body"]
    Guard -->|No| Reject["503 · Storage unavailable"]
    Check --> Route["Acquire a backend slot"]
    Route --> Count["Count prompt tokens on that backend"]
    Count --> Budget{"Room for output?"}
    Budget -->|No| Limit["429 · Quota exhausted"]
    Budget -->|Yes| Reserve["Reserve quota and log admission in Redis"]
    Reserve --> Proxy["Return JSON or stream SSE"]
    Proxy --> Final["Release slot and record usage"]
```

For `POST /v1/chat/completions`, the gateway caps output to fit the remaining
budget. Inference starts only after Redis confirms admission on disk.

GET and HEAD on `/v1/models` pass the storage guard, authenticate and spend a
request credit, then select a healthy backend without queueing or reserving
token quota. Health checks and metrics bypass these guards.

### 4.2 Authentication, caching, and active revocation

#### Issue and revoke keys

The local CLI and optional loopback admin API can issue keys. The API requires
a separate operator token. The [key store](../internal/store/keys.go) generates
32 random bytes and returns the `lg_` secret once. Postgres stores its SHA-256
hash alongside the key's limits.

```mermaid
flowchart TD
Admin["Loopback admin API"] --> DB["Commit revocation in Postgres"]
    DB --> Cache["Evict key and advance counter"]
    Cache -.-> Cancel["Cancel active local requests for that key"]
```

#### Authenticate a request

```mermaid
flowchart TD
    Key["Hash the bearer key"] --> Cache{"Unexpired cache entry?"}
    Cache -->|Yes| Register["Track the active request"]
    Cache -.->|Miss| DB["Look up the hash in Postgres"]
    DB -->|Active key| Save{"Counter unchanged?"}
    Save -->|Yes, cache identity| Register
    Save -.->|No, retry within deadline| DB
    DB -->|Unknown or revoked| Deny["401 Unauthorized"]
    DB -->|Unavailable| Fail["503 Service Unavailable"]
```

Each lookup snapshots the revocation counter. Checking it
and registering the request under the same lock prevents an old lookup from
restoring a revoked key. Cache hits never extend expiry. Direct SQL changes
and revocations on another gateway bypass local cancellation.

During a Postgres outage, cached keys can still list models. Chat also needs
recent confirmation that the accounting writer can reach Postgres.

### 4.3 Backend health, routing, queues, and circuit breakers

Each backend has a bounded FIFO queue. The router counts waiting and running
requests and rotates ties. A faster GPU can take more traffic than a slower
CPU simply by freeing slots sooner.

```mermaid
flowchart TD
    Pick["Exclude unhealthy, open, full or tried backends"] --> Choose["Choose the least loaded backend"]
    Choose --> Wait["Join the backend queue"]
    Wait -->|Slot granted| Check{"Health and circuit still valid?"}
    Check -->|Yes| Run["Count tokens on this backend"]
    Check -->|No| Release["Release assignment and exclude backend"]
    Wait -.->|Health lost or circuit opened| Release
    Release -.->|Retry with remaining budget| Pick
```

On failover, the request joins the new queue at the tail. Only time spent waiting consumes
the shared budget. Cancellation and expiry take priority over a simultaneous
slot grant. Waiters track both the health epoch and circuit generation, so a quick
recovery cannot hide an outage.

#### Circuit breakers

A health probe checks reachability. The circuit breaker tracks generation
failures, so `/v1/readyz` can return `200` while all circuits are open and
chat returns `503`.

```mermaid
flowchart TD
    Closed["Closed · Accept traffic"] -->|Consecutive failures reach threshold| Open["Open · Skip backend and wake waiters"]
    Open -->|Cooldown ends| Trial["Half-open · Allow one chat trial"]
    Trial -->|Completed successfully| Closed
    Trial -->|Failed or inconclusive| Open
```

Transport errors, HTTP 5xx, malformed bounded JSON, JSON or SSE errors and
incomplete upstream responses count as failures. A completed 2xx resets the
streak. Client or ownership cancellation, delivery failures, HTTP 4xx,
counting, quota and accounting errors are neutral. An explicit backend error
still counts if client delivery also fails. Opening the circuit lets active work finish but advances a generation
counter so late results cannot undo a newer recovery decision.

#### Retry attempts and response commitment

Queue failover, retryable prompt-counting failures and generation retries
share a limit of **two backend selections**. A retry always changes backends.

```mermaid
flowchart TD
    Failure["Transport error or HTTP 502, 503, 504"] --> Sent{"Response committed?"}
    Sent -->|Yes| Stop["Never replay a started reply"]
    Sent -->|No| Saved{"Outcome saved and retry allowed?"}
    Saved -->|No| Fail["Stop retrying"]
    Saved -->|Yes| Next["Try another backend with a fresh token reservation"]
```

Any header (even informational), body write or flush commits the response. Unknown usage keeps the
first reservation charged, so a retry can hit `429`. Both attempts share
the public request ID. The second selection adds `:attempt-2` to its usage
record even if the first only waited in a queue.

### 4.4 Durable accounting, recovery, and quota settlement

Redis reserves two 8 KiB slots per attempt, one for admission and one for the
outcome. Reserving both up front leaves space to finish even under memory
pressure. Both writes wait for local disk confirmation with `WAITAOF`.

```mermaid
flowchart TD
    Admit["Persist admission in Redis"] --> Run["Generate under a renewable owner lease"]
    Run -->|Reply ends or aborts| Final["Persist outcome and settle quota"]
    Run -.->|Lease expires without an outcome| Recover["Mark interrupted with unknown token counts"]
    Final -.-> Batch["Writer commits a batch to Postgres"]
    Recover -.-> Batch
    Batch -.->|Commit fails| Keep["Keep records in Redis for retry"]
    Batch -.->|Commit succeeds| Settle["Replay settlement idempotently"]
    Settle -.-> Ack["Remove only unchanged records from Redis"]
```

The writer can finish settlement if the gateway crashes after saving the
outcome. Settlement always uses the original UTC day and cannot charge twice.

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
client arrival (including failed attempts and retries), while the second
attempt's usage record measures from its own queue wait.

#### Startup and shutdown ownership

```mermaid
flowchart TD
    Start["Verify Redis persistence and start workers"] --> Serve["Accept requests"]
    Serve -->|Signal or listener failure| Drain["Stop admission and drain requests"]
    Drain -->|Requests drained| Stop
    Drain -.->|Deadline expires| Cleanup["Close connections and allow cleanup"]
    Cleanup --> Stop["Stop workers and close storage connections"]
```

All enabled listeners bind before either serves. Workers and storage stay
available for a bounded cleanup window so requests can record their outcomes.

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
