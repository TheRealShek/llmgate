# Architecture

## 1. High-level overview

One Go process handles OpenAI requests. Each chat goes to one `llama.cpp`
server at a time. The same server counts the prompt and generates the answer.

```mermaid
flowchart TD
    Client["OpenAI client"] --> API["HTTP gateway"]
    subgraph Gateway["One gateway process"]
        API --> Access["Authenticate and check limits"]
        Access --> Router["Select a backend"]
        Router --> A["Queue A"]
        Router --> B["Queue B"]
        Health["Health probes"] -.-> Router
    end
    A --> GPU["llama.cpp A"]
    B --> CPU["llama.cpp B"]
    Access --> Redis["Redis · request credits and daily tokens"]
    Access -.->|Key cache miss| PG["Postgres · keys and usage"]
    API -->|Log each attempt| PG
```

A single backend uses the same path with one queue. The [two-backend deployment](../deploy/docker-compose.two-backends.yml)
runs a GPU and a CPU server. Both advertise the same model.

## 2. Package layout

Start at [gateway startup](../cmd/gateway/run.go) or [eval commands](../cmd/eval/main.go).
The Docker image builds only the gateway.

| Follow a request | Packages under `internal/` |
| --- | --- |
| HTTP routes, errors and telemetry | [gateway](../internal/gateway/handler.go), [api](../internal/api/), [requestlog](../internal/requestlog/), [metrics](../internal/metrics/) |
| Identity and request credits | [auth](../internal/auth/handler.go), [ratelimit](../internal/ratelimit/), [store](../internal/store/) |
| Health, selection and slots | [backend](../internal/backend/registry.go), [router](../internal/router/router.go), [queue](../internal/queue/queue.go) |
| Token budget, forwarding and observation | [quota](../internal/quota/limiter.go), [proxy](../internal/proxy/forward.go), [usage](../internal/usage/recorder.go) |
| Independent load testing and scoring | [eval](../internal/eval/) |

## 3. State and trust boundaries

| Owner | State | What that means |
| --- | --- | --- |
| Gateway process | Key cache, queues, assignments, health and circuits | Another gateway adds another set of slots. Match slots to each server’s `--parallel`. |
| Redis | Request credits and daily token reservations | Gateways share limits. Failed limit checks stop inference. |
| Postgres | Key hashes and best-effort usage rows | Cached keys work until expiry. A lost usage write has no replay. |
| Inference server | Model, active decoding and KV cache | Canceling HTTP does not prove the GPU stopped decoding. |

Deploy on a trusted network. Compose publishes the gateway and databases on
loopback. Only the gateway needs access to the inference servers. Keep secrets,
prompts and replies out of logs and usage rows.

## 4. Follow a request

### 4.1 Entry and authentication

[Routes](../internal/gateway/handler.go) run inside request logging and metrics.
Each protected request spends one rate-limit credit before chat validation.

```mermaid
flowchart TD
    HTTP["Incoming request"] --> Route{"Which route?"}
    Route -->|GET| Public["/v1/healthz · /v1/readyz · /v1/metrics"]
    Route -->|Models or chat| Key["Check bearer key"]
    Key -.->|Cache miss| DB["Look up active key in Postgres"]
    DB --> Credit["Spend one Redis credit"]
    Key -->|Cache hit| Credit
    Credit -->|GET or HEAD /v1/models| Models["Select and forward without a chat slot"]
    Credit -->|POST /v1/chat/completions| Chat["Validate JSON, size, stream and output cap"]
```

Use `key-create` to issue keys. [Authentication](../internal/auth/handler.go)
caches successful lookups only. Revocation in Postgres takes effect when the
cache entry expires. Requests already running continue.

### 4.2 Choose a backend

By default, the [router](../internal/router/router.go) prefers a free slot, then
the shortest FIFO queue. It breaks ties by fewest total assignments, then
rotates equal choices. It counts assignments under the selection lock, including
requests that have yet to enter the queue. Model listing skips slot admission.

#### Phase 4. What counts as the same prefix?

Set `GATEWAY_ROUTING_POLICY=prefix_affinity` to enable the following path.
[Chat validation](../internal/gateway/chat.go) decodes an optional initial
system message and the first user message. Both must have text content.
The routing key is SHA-256 of the system text (empty if absent) followed by
exactly the first 512 **bytes** of decoded user text. This fixed byte boundary
can split a word or UTF-8 character. It never changes what the model receives.

```mermaid
flowchart TD
    A["Warehouse manual + bin 12?"] --> K["Same system text and first 512 user bytes"]
    B["Warehouse manual + bin 35?"] --> K
    K --> D["Same SHA-256 digest"]
    D --> RA["Hash digest + name a"]
    D --> RB["Hash digest + name b"]
    RA --> W["Highest score wins preference"]
    RB --> W
```

The example assumes the manual fills at least 512 bytes before the questions
differ. A changed byte inside the opening changes the digest, but two different
digests can still prefer the same backend. The engine compares tokens from the
full rendered prompt and can reuse more or less than the gateway hashed.

The decoder reads at most 64 KiB from the start of `messages`. If the opening
messages do not fit, the first user text is short, the format is unsupported,
or the result arrives after 5 ms, the gateway uses least-loaded routing.
The deadline is checked around local decoding, without a worker or network call.
A retry reuses the digest and excludes the failed backend.

#### Phase 4. What if the preferred backend is busy?

```mermaid
flowchart TD
    Start["Filter unhealthy, excluded, open or full targets"] --> Has{"Digest available?"}
    Has -->|Yes| Rank["Score eligible names"]
    Rank --> Fit{"Free slot or first in line?"}
    Fit -->|Yes| Pick["Use preferred backend"]
    Fit -->|No| Load["Use least-loaded backend"]
    Has -->|No| Load
    Pick --> Wait["Acquire a slot in FIFO order"]
    Load --> Wait
    Wait -->|Granted| Count["Count tokens and run the full prompt"]
    Wait -->|Deadline| Timeout["503 queue timeout"]
    Wait -->|Health lost| Retry["Exclude failed backend"]
    Retry -.->|Attempt left| Start
```

The router estimates queue position from assignments, including requests
still entering the queue. With one slot on A, one running and none waiting,
the next matching request waits on A. If one is already waiting, the next
request uses least-loaded routing and goes to B if B is idle. A long-running
request can still make A slower. The Phase 5 estimate below only measures that risk.

`gateway_prefix_route_total{result}` counts each backend selection under
affinity, including retries and selections that later time out. `preferred`
means the highest-scoring eligible backend passed the position check.
`fallback` means the load rule chose, even if it selected the same backend.
Neither label measures cache hits. With no eligible backend, normal overload
or availability errors apply and no selection is counted.

The second queue inherits only the remaining wait time. Cancellation or expiry
wins a race with a slot grant. A backend that fails and recovers while a
request waits still invalidates that assignment.

#### Phase 5. Predict the first wait without changing selection

After selection, if a single-slot backend has exactly one assignment,
the [router](../internal/router/work.go) estimates how long that assignment
will keep the slot. The estimate cannot change routing or the wait budget.

Each backend keeps the last 32 successful slot holds in process memory.
A hold starts at grant and includes preparation, inference and delivery
through slot release. This measures the time that blocks the next request,
which can exceed the engine durations. Ignore samples older than a minute
or from a previous health or circuit generation. Keep overlapping and solo
holds separate. Overlap means another single-slot backend in this process
held a slot at some point during this hold. It does not prove shared GPU use.

Average the remaining time across matching holds longer than the current
elapsed time. With past holds of 200 and 800 ms, only the second could
still be running after 300 ms. The estimate is 500 ms. A 400 ms actual
wait contributes 100 ms absolute error.

Only successful grants enter calibration. Missing history, a pending grant
or an active request that outlasts all comparable holds counts as unavailable.
Use changes in histogram sums divided by changes in counts for mean errors.
Canceled and timed-out waits are absent, so this sample can understate
overload. Multiple slots and deeper queues are outside this estimate.

#### Phase 5. Check prefix predictions against completed requests

With affinity enabled, each single-slot backend remembers one 32-byte
digest for one minute after a successful release. It covers the API key ID,
requested model (up to 256 JSON bytes), presence of a system message and
the placement digest. The model and template must stay fixed per backend.
Tools, template overrides, unknown options and missing models skip prediction.
An unsupported or unsuccessful slot occupant clears the previous entry.
A queue timeout before grant leaves it alone.

At selection, an idle backend with valid history gets `match` or `miss`.
Busy slots, expired entries, health interruptions, circuit changes and a
fresh gateway give `unknown`. A queued request keeps that prediction even
if the slot changes while it waits. Retries consult the newly selected backend.
None of these predictions change placement.

`gateway_prefix_prediction_total{backend,prediction,reuse}` counts completed
eligible attempts. Reuse is `high` when at least half the reported input
tokens were cached, `low` otherwise, and `unavailable` for missing timings
or zero input. This threshold separates substantial reuse from small template
overlap in the [Qwen example](EXPERIMENTS.md#jan-1-2027-prefix-predictions).
It cannot identify which bytes were cached. Direct traffic, restarts between
probes and changes to a running engine can invalidate the prediction silently.

#### Phase 5. When is a first wait worthwhile?

The comparison runs in shadow mode under prefix affinity. Live admission still
uses the rule above. Compare the busy favorite A with the idle server B that
least-loaded routing would have picked from the same eligible set. Both must
have one slot. Skip the comparison for deeper queues or no idle alternative.

```mermaid
flowchart TD
    Start["First waiter on A, B idle"] --> Ready{"Wait and both prefill estimates available?"}
    Ready -->|No| Idle["Recommend idle B"]
    Ready -->|Yes| Budget{"Wait below remaining queue budget?"}
    Budget -->|No| Idle
    Budget -->|Yes| Ratio{"Wait + prefill on A ≤ 80% of B prefill?"}
    Ratio -->|No| Idle
    Ratio -->|Yes| Wait["Recommend waiting on A"]
```

The 20% saving is an experimental margin. For an idle estimate of 100 ms,
the busy path must take at most 80 ms. A 95 ms estimate favors spreading
work. A 75 ms estimate favors waiting. No second inference or token count
runs to measure the alternative.

Use the last 32 successful holds per backend, subject to the same one-minute
expiry and health and circuit boundaries as wait estimation. Only a text
user turn with an optional system message fully inside the scan limit can
supply a size. Before tokenization, compare decoded text byte lengths within
25% of the incoming length for the same key and model on a fixed template.
Take the upper median of at least three positive engine prefill times below
one hour. Match forecasts use samples with at least half the input cached.
Miss forecasts use the rest. An idle slot needs a known last prefix. For
a busy slot, estimate what would happen if the running prefix survives
until grant. Its KV prediction stays unknown. Failed or unsupported holds
supply no sample. Text length, partial matches and GPU contention can all
cause large errors.

`gateway_shadow_choice_total{backend,decision}` counts admitted comparisons
on the actual server. Only `wait` recommends A. The other outcomes favor B
because of insufficient savings (`idle`), wait budget (`budget`) or missing
history (`unknown`). `gateway_prefill_estimate_seconds{backend,kind}` compares
predicted, observed and absolute error seconds on completed requests with
both measurements. The trace records durations in microseconds. Zero means
unavailable for prefill estimates and reports.

### 4.3 Reserve tokens and forward

[Chat validation](../internal/gateway/chat.go) supplies a missing `max_tokens`.
[Quota admission](../internal/quota/limiter.go) caps output again to fit the
remaining UTC-day allowance, including any configured grace.

```mermaid
flowchart TD
    Prompt["Count the rendered prompt"] --> Budget{"At least one output token left?"}
    Budget -->|No| Reject["429 token_quota_exceeded"]
    Budget -->|Yes| Reserve["Reserve tokens in Redis"]
    Reserve --> Proxy["Send JSON or stream SSE"]
    Reserve -.->|Canceled before generation| Refund["Refund confirmed reservation"]
```

The [attempt handler](../internal/gateway/attempt.go) frees the slot before
writing usage, so queued requests can proceed while the previous reply settles.

```mermaid
flowchart TD
    Finish["Classify outcome and release slot"]
    Finish --> Log["Try to write usage to Postgres"]
    Log --> Settle{"Complete with matching usage?"}
    Settle -->|Yes| Return["Refund unused allowance"]
    Settle -->|No| Keep["Keep the reservation charged"]
```

For example, with 900 tokens left and an 800-token prompt, the gateway allows
up to 100 output tokens. If the backend reports 60 used, Redis releases 40.
A late refund applies only to the original day. A failed Postgres write does
not prevent settlement. If the reported prompt count differs or the output
exceeds the reservation, charge at least the reserved amount.

### Retry attempts and response commitment

[The attempt loop](../internal/gateway/attempt.go) allows at most two selections
across queue moves, prompt counting and generation. Set `GATEWAY_MAX_ATTEMPTS=1`
to disable the alternate.

The read-only template and tokenization POSTs allow Go's HTTP transport to
replay a request when a reused connection closes before a response. This stays
within the same counting deadline and backend selection, before quota reservation.
The replay marker stays local and does not apply to generation.

```mermaid
flowchart TD
    Failure{"Failure"} -->|Queue interrupted| Retry{"Can retry?"}
    Failure -->|Counting backend unavailable| Retry
    Failure -->|Generation transport error or 502, 503, 504| Retry
    Failure -->|Invalid count or shared quota failure| Stop["Stop"]
    Retry -->|Yes| Next["Exclude first backend and count again"]
    Retry -->|No| Stop
```

Retry requires a remaining selection and an uncommitted response.
Any header, including an informational response, body write or flush rules out
replay. A new generation needs its own reservation. The public request ID stays
the same. The second selection adds `:attempt-2` to its usage ID, even if the
first only queued.

After commitment, incomplete JSON aborts the connection. An interrupted SSE
reply can end with a bounded error event. The gateway never appends that event
to an encoded HTTP error body.

### 4.4 Health and circuit breakers

`/v1/healthz` checks the process. `/v1/readyz` reports whether any backend
passes its health probes. Each metrics scrape reads the same registry without
sending new probes. `gateway_backend_healthy{backend}` starts at 0, rises to 1
after the configured success threshold and returns to 0 after the failure
threshold. Circuit state is independent. Readiness can return 200 while every
[circuit](../internal/router/circuit.go) is open and chat returns 503.

```mermaid
flowchart LR
    Closed["Accept work"] -->|Failure threshold| Open["Skip backend"]
    Open -->|Cooldown| Trial["One chat trial"]
    Trial -->|Completed| Closed
    Trial -.->|Failed or inconclusive| Open
```

Transport failures, upstream 5xx and broken successful responses count against
the backend. Client cancellation and failed delivery alone do not. Record the
outcome before releasing the slot so the next waiter sees the new state.

### 4.5 What the measurements mean

| Signal | Starts | Ends |
| --- | --- | --- |
| Request duration | Client arrival | Handler exit, including settlement and usage logging |
| Usage `total_ms` | Arrival or second selection | Proxy completion or abort |
| Streaming `ttft_ms` | Start of that attempt | First complete nonterminal SSE data event accepted by the writer |
| Prometheus `gateway_ttft_seconds` | Client arrival, including retries | First observed data event |
| Active streams | Before proxying, including prefill | Before final logging and settlement |

An SSE event can contain only a role. Event counts are not token counts.
[Usage observation](../internal/usage/observe.go) leaves unknown counts null.
[Metrics](../internal/metrics/metrics.go) exclude scrapes from request totals
and group authenticated keys under `other` by default.

After slot release, each completed chat attempt contributes at most one
sample to the [engine counters](SPEC.md#metrics-to-export). API `usage`
supplies the full prompt and completion totals. Only those explicit counts
can be used for quota settlement. Missing usage contributes neither count.

For JSON and SSE the observer reads the latest explicit `timings` object.
A complete sample needs nonnegative `prompt_n`, `cache_n`, `predicted_n`,
`prompt_ms` and `predicted_ms`. A separate usage event preserves the sample.
Invalid or oversized events clear it. A completed reply without usable timings
increments `unavailable`. Failed, interrupted or canceled attempts contribute
nothing to these counters. Hitting the output cap still counts as completed
when the protocol finishes normally.

For example, a 683-token prompt can add 675 cached and eight evaluated
tokens. Engine seconds sum per-request durations and can overlap. Dividing
generated tokens by decode seconds over the same window describes observed
decode speed per unit of request time. Use wall-clock time for aggregate
throughput. These metrics describe past responses and do not confirm what
remains in a slot for the next request.

For the [two-caller evaluation](BENCHMARKS.md#phase-2-overload-and-recovery),
`cmd/eval run -caller-keys-env` selects a distinct credential per schedule caller,
including warm-up. Only the live runner reads credentials. The optional
`-evidence-backends` list retains health, queue depth and active streams for
named backends alongside aggregate metrics. Missing gauges stay absent.
The offline scorer uses client results. Compare evidence separately.

### Local request tracing

The optional [visualizer](../README.md#request-visualizer) uses a separate bearer token
for `GET /v1/trace`. Its first SSE event contains a one-use ticket. The browser sends
that ticket in `X-Trace-Ticket` on one ordinary authenticated chat POST. Both requests
must reach the same gateway process. The ticket never goes to the model.

Events contain gateway timing, backend decisions, queue position and token counts.
The prefix event records whether hashing ran and the byte limit. It carries
neither the digest nor prompt text. Eligible single-slot candidates can include
a prediction from the same snapshot as selection. The selected backend reports
the rule that won. First-wait estimates and elapsed acquisition time at grant
are in microseconds. After release, completed attempts report cached and
evaluated input tokens or mark the engine report unavailable.

The browser merges these with text from its own chat response for local replay.
Packet speed is illustrative. The map shows up to two backend lanes, including
the selected server. The trace lists all observed candidates. Health and queue
state reflect decisions at request time, not continuous polling or model internals.

Keep this off outside a private demo. The endpoint shares the gateway listener.
It allows 16 simultaneous subscriptions for up to five minutes each. A full
128-event buffer stops recording without blocking chat. A missing end marker
means the trace is incomplete. Traces are neither persisted nor broadcast.

### 4.6 Startup and shutdown

```mermaid
flowchart TD
    Config["Validate configuration"] --> Pools["Open Postgres and Redis"]
    Pools --> Serve["Build routes and serve HTTP"]
    Serve -.->|Background| Probe["Probe each backend"]
    Serve -.->|Shutdown signal| Drain["Stop admission and drain active handlers"]
    Drain -->|Finished| Stop["Stop probes and close pools"]
    Drain -.->|Deadline| Force["Close connections and allow 3s for cleanup"]
    Force --> Stop
```

[Shutdown](../cmd/gateway/server.go) keeps the pools available while handlers
finish quota settlement and usage logging.

## 5. Key design decisions

- **Bound waiting per backend.** A slow server cannot consume another server’s
  queue. A full deployment rejects excess work instead of building a backlog.
- **Keep usage logging off the admission path.** A lost row affects reporting.
  Redis still controls the spendable budget.
- **Measure from outside the gateway.** The [eval CLI](../cmd/eval/main.go)
  uses only Go’s standard library and imports no gateway packages.

```mermaid
flowchart TD
    Generate["generate"] --> Schedule["Schedule v1"]
    Schedule --> Project["project"]
    Schedule --> Run["run · scheduled arrivals"]
    Project --> Projection["Body-free projection v1"]
    Run --> Results["Manifest and result rows v2"]
    Projection --> Score["score · rules v2"]
    Results --> Score
    Run -.->|Optional sampling| Evidence["Metrics and slot evidence"]
```

The scorer reports artifact integrity, generator validity and acceptance
separately. Client results alone cannot establish queue depth, slot use or
recovery. For single-request latency diagnosis, `cmd/eval run -trace` can opt
into capturing sanitized `GET /v1/trace` stage events into `traces.jsonl`, and
`cmd/eval analyze -run-dir DIR` prints client timings alongside separate queue
wait and gateway stage durations offline. See the
[evaluation contract](SPEC.md) and [baselines](BENCHMARKS.md).

## 6. Configuration

Defaults are validated by subsystem in `cmd/gateway/config*.go`. Durations accept Go values (`500ms`, `30s`) and must be positive.

`key-create` reads only the Postgres URL and pool size.
Request limits, daily tokens and the output cap must each be between 1 and
9,007,199,254,740,991 so Redis Lua can represent them exactly. At request time
the gateway also checks that daily tokens plus the current grace fit this range.

| Environment variable | Default | Controls |
| --- | --- | --- |
| `GATEWAY_DATABASE_URL` | Required | PostgreSQL connection URL |
| `GATEWAY_DATABASE_MAX_CONNS` | `10` | Max shared Postgres connections |
| `GATEWAY_AUTH_CACHE_TTL` | `30s` | Cached identity lifetime |
| `GATEWAY_REDIS_URL` | `redis://127.0.0.1:6379/0` | Redis URL (`redis://` or `rediss://`) |
| `GATEWAY_QUOTA_GRACE_PERCENT` | `0` | Shared daily overrun percentage (`0`–`100`) |
| `GATEWAY_QUOTA_COUNT_TIMEOUT` | `2s` | Template render + tokenize deadline |
| `GATEWAY_QUOTA_REDIS_TIMEOUT` | `500ms` | Shared Redis deadline for request credits and token reservation/settlement |
| `GATEWAY_TRACE_TOKEN` | Empty (disabled) | Private demo token of at least 32 bytes |
| `GATEWAY_METRICS_KEY_CAPACITY` | `0` | Max distinct key labels (`0` groups all as `other`) |
| `GATEWAY_USAGE_WRITE_TIMEOUT` | `2s` | Best-effort Postgres usage insert deadline |
| `GATEWAY_ADDR` | `:8080` | Public listener address |
| `GATEWAY_UPSTREAM_URL` | Unset | Single backend URL (`primary`); exclusive with `GATEWAY_BACKENDS` |
| `GATEWAY_BACKENDS` | Unset | JSON array of 1–16 backends with unique names and normalized URLs (scheme, host, port and escaped base path, ignoring one trailing slash) |
| `GATEWAY_UPSTREAM_TIMEOUT` | `30s` | Total upstream deadline per model-list/JSON-chat attempt |
| `GATEWAY_UPSTREAM_HEADER_TIMEOUT` | `30s` | Upstream response-header wait |
| `GATEWAY_STREAM_IDLE_TIMEOUT` | `30s` | Upstream stream read gap, each downstream write or flush, and terminal SSE delivery |
| `GATEWAY_READINESS_TIMEOUT` | `2s` | Health probe deadline |
| `GATEWAY_ROUTING_POLICY` | `least_loaded` | Chat selection policy, optionally `prefix_affinity` |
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
| `GATEWAY_SHUTDOWN_TIMEOUT` | `10s` | Graceful drain deadline |

### Fixed limits

- HTTP reads allow 5s for headers and 10s total. Idle connections expire after 60s. Forced shutdown allows 3s for cleanup.
- Postgres connections, upstream dialing and TLS handshakes each allow 5s. Redis uses 10 connections with a 2s connect timeout.
- Key lookups and CLI inserts allow 2s. The auth cache holds 1,024 entries.
- Counting responses are capped at 8 MiB. Usage observation is limited to 64 KiB per JSON body or SSE event.
- Metrics allow two concurrent scrapes, each with a 2s deadline.

## 7. Planned architecture (Phases 3-6)

These components are specified in [SPEC.md](SPEC.md) and not yet implemented:

- **Phase 3 (remaining):** restart, competing prompts and multiple slots.
- **Phase 5:** calibrate the shadow comparison and enable routing by estimated benefit.
- **Phase 6:** reproducible three-policy comparison on matching replicas (or
  documented local hardware limitation) with reproducible schedules and a Markdown summary.
