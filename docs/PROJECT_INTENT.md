# PROJECT_INTENT.md

## Intent

Build an OpenAI-compatible LLM gateway in Go. It sits in front of two llama.cpp
inference servers and handles auth, rate limiting, queueing, routing, and metrics.
Comparing vLLM is an optional extension after the core project is complete.

The goal is a portfolio project that shows I can own the serving layer of an inference system, with measured numbers to back it up. It is also how I learn the backend side of inference infrastructure by building it.

Size the remaining work around distinct lessons: failure and recovery, overload,
operational diagnosis, cache-aware routing, and fair measurement. Two backends,
one diagnostic dashboard, and one reusable load runner are enough for the core
project. Choose workloads from measured capacity rather than fixed stream counts.

## Non-goals

- No model training, fine tuning, or custom GPU kernels.
- No UI. Grafana is the only dashboard.
- No Kubernetes or multi-region. Docker Compose only.
- No Rust rewrite until this is finished and written up.

## Stack

| Part          | Choice                                                             | Why                                                 |
| ------------- | ------------------------------------------------------------------ | --------------------------------------------------- |
| Language      | Go, standard library `net/http`, optional `chi`                    | Goroutines and `context` fit long-lived streams     |
| Model backend | llama.cpp CUDA server with GLM-Edge-4B-Chat Q6_K GGUF            | Full GPU offload on the local RTX 3060; CPU for comparisons |
| Storage       | Postgres                                                           | API keys and usage records                          |
| Shared state  | Redis                                                              | Rate limit counters shared across gateway instances |
| Metrics       | Prometheus and Grafana                                             | Standard, and interviewers know it                  |
| Load testing  | One streaming-aware concurrent runner; k6 is optional              | Workload design and measurement matter more than the tool |
| Runtime       | Docker Compose                                                     | One command to start everything                     |
| Comparison    | Optional vLLM experiment after core completion                     | Engine-specific learning; GPU rental is not required |

## Architecture

This is the target architecture across phases. See the
[architecture guide](architecture.md) for the implemented request flow and components.

```
client
  |
  v
gateway (Go)
  auth -> rate limit -> router -> admission queue -> proxy
  |            |                                     |
  v            v                                     v
Postgres     Redis                       llama.cpp A, B

gateway /v1/metrics -> Prometheus -> Grafana
```

Request path, in order:

1. Authenticate the API key (hash lookup in Postgres, cached in memory).
2. Check the per-key request rate limit (Redis) and validate the chat request.
3. Choose a healthy backend using local least-loaded routing (prefix routing in Phase 3).
4. Enter its bounded inference queue. If full, return `429` with `Retry-After`; if the wait expires, return `503`.
5. Count prompt tokens, reserve the daily token allowance, and durably record admission before generation.
6. Proxy the request and stream tokens back as SSE, then release inference capacity.
7. Record final usage, settle quota, and finish request metrics.

## API surface

- `POST /v1/chat/completions` with `stream: true` and `stream: false`
- `GET /v1/models`
- `GET /v1/healthz` (process is up) and `GET /v1/readyz` (at least one backend is healthy)
- `GET /v1/metrics`
- `POST /v1/admin/keys` and `DELETE /v1/admin/keys/{id}` behind an admin token

All gateway endpoints use a version prefix. The current API is `/v1`;
future API versions use separate prefixes such as `/v2`.

## Data model

```
api_keys(id, key_hash, name, requests_per_min, tokens_per_day, created_at, revoked_at)
usage(id, key_id, backend, model, prompt_tokens, completion_tokens,
      ttft_ms, total_ms, status, created_at)
```

Store only the hash of each API key. Never log the key or the prompt body.

---

## Phase 1. Working gateway on one backend

Target: weeks 1 to 3.

**Goal.** A single gateway in front of a single llama.cpp instance that handles real streaming clients correctly and knows who is calling.

**Build**

- Docker Compose with gateway, llama.cpp, Postgres, Redis.
- `POST /v1/chat/completions` that passes the SSE stream through chunk by chunk. Flush after every chunk.
- Non-streaming mode that returns one JSON response.
- Client disconnect cancels the upstream request. Use `http.NewRequestWithContext(r.Context(), ...)` and confirm llama.cpp stops decoding.
- Timeouts on connect, on time to first byte, and on idle gaps between chunks.
- API keys in Postgres with a migration tool (`goose` or `golang-migrate`). Keys are stored as hashes.
- Token bucket rate limit per key in Redis. Write it as a Lua script so the check and the decrement are atomic.
- Daily token quota per key covering input and output, with exact backend prompt counting, shared reservations, and configurable grace defaulting to zero. Reconcile completed requests from backend usage; retain reservations when consumption is uncertain.
- Durable accounting for admitted inference, final usage delivery, and recoverable quota settlement, including interrupted requests. See the requirements below.
- Structured logs with `log/slog` and a request ID on every line.
- Graceful shutdown. On SIGTERM, stop accepting new requests and let active streams finish, with a hard deadline.
- First Prometheus metrics. Request count, request duration, TTFT, active streams.

**Current checkpoint**

Phase 1 implementation is complete. The single-backend gateway supports JSON and
SSE chat, exact daily input/output quotas with zero default grace, per-key Redis
request limits, cached authentication, local admin creation/revocation with active
cancellation, deadlines, structured logs, readiness, graceful shutdown, and the
four initial Prometheus metric families. Compose provides the gateway, pinned
CUDA backend, Postgres migrations, and persistent Redis/Postgres storage.

Inference admission and final outcomes use a bounded shared Redis queue with
local disk acknowledgment before generation or handoff success. Batched Postgres
delivery, idempotent quota settlement, fenced abandoned-request recovery, storage
exhaustion rejection, and retention are implemented. The final race suite,
deployed failure checks, and authenticated GPU baseline are recorded in
[benchmarks](benchmarks.md). The [architecture](architecture.md) owns request and
worker lifetimes; [decisions](decisions.md) explains their tradeoffs.

Unknown consumption retains its reservation. Crash recovery records unknown
counts and distinguishes recovery time from observed inference duration. Local
Redis AOF does not cover disk loss or stale-replica promotion. Phase 1 completion
covers the agreed single-backend scope, not production readiness or later-phase
routing, overload queues, circuit breakers, or prefix-aware routing.

**Learn**

- `context` propagation and cancellation
- `http.Flusher` and how SSE works over HTTP/1.1
- Why a rate limit check must be atomic
- What happens to a goroutine when the client disappears

**Done when**

- A `curl -N` call streams tokens as they are generated.
- Killing the client mid-stream stops the backend within about a second. Show this in the llama.cpp logs.
- Two keys with different limits get different behavior under the same load.
- Baseline TTFT and tokens per second for one stream are written down in `docs/benchmarks.md`.
- Durable admission, usage delivery, and quota-settlement recovery pass crash, storage-outage, duplicate-delivery, and UTC-rollover checks. Storage-full admission behavior is defined and tested.

### Durable accounting requirements

These are implemented Phase 1 requirements. Admission and known final outcomes
have a durable Redis handoff, followed by retry-safe batch delivery into Postgres.

- Record request identity and associate its quota reservation durably before
  inference starts. Keep prompts, response bodies, and credentials out of this record.
- Persist known final outcomes and retry usage delivery and quota settlement
  idempotently. Duplicate recovery must neither duplicate usage rows nor refund twice.
- Recover unfinished requests after restart as interrupted with unknown token
  counts when final backend usage was never received. Retry known settlements
  against the original UTC day; do not invent exact counts from SSE chunks.
- Bound durable storage, backlog, and retries. Reject new inference with `503`
  before generation when a durable admission record cannot be saved, including
  unavailable or full recording storage. Use a shared Redis accounting queue
  with disk acknowledgment and batched Postgres delivery. No local journal or
  configured database-outage grace period is used; failure detection is bounded
  by worker operations and health expiry.

The conservative charge for genuinely unknown consumption remains the agreed
policy. It is separate from losing a known usage record or retryable settlement.
Bounded ownership recovery, storage rejection, and retention complete this scope.

---

## Phase 2. Multiple backends and overload protection

Target: weeks 3 to 5.

**Goal.** The gateway stays predictable when load rises or a backend dies.

**Current checkpoint**

Phase 2 implements named backend configuration, periodic health probes with
consecutive-result thresholds, snapshot-based readiness, and local least-loaded
routing. Each backend has its own bounded FIFO inference queue and active slots.
JSON and SSE requests count tokens, generate, and record usage against the same
selected backend. Cancellation removes waiters; proxy completion or abort releases
capacity before final accounting. Metrics attribute request, stream, queue, and
TTFT measurements to configured backend names. Chat can retry once on a
different healthy backend before response commitment, with separate quota and
durable accounting per attempt. Interrupted SSE sends a terminal error when
bounded delivery succeeds; committed responses are never retried. Per-backend
circuit breakers track generation failures, exclude open circuits, and permit
one recovery trial after a configurable cooldown.

Compose supports the existing single-GPU deployment and a mixed GPU/CPU
deployment for routing checks. Both align gateway slots with llama.cpp parallel
slots. Deployed failure/overload measurements, Prometheus scraping, and one
diagnostic Grafana dashboard remain to be implemented.

**Build**

- Run two llama.cpp instances in Compose. Check memory before choosing the setup;
  correctness checks and GPU performance experiments may use different, clearly
  labeled configurations. The mixed GPU/CPU setup verifies heterogeneous routing;
  controlled routing-policy comparisons use matching replicas.
- Backend registry with health checks every few seconds. Mark a backend unhealthy after N failures and healthy again after M successes.
- Bounded queue per backend with a fixed number of concurrent slots (match llama.cpp `--parallel`). When the queue is full, return `429` with `Retry-After`. Do not let latency grow without a limit.
- Queue wait timeout. A request that waits too long returns `503` instead of starting a stream nobody wants.
- Least-loaded routing based on in-flight requests per backend.
- Retry on a different backend only if no bytes have been written to the client. After the first token, a failure ends the stream with an error event. Never retry mid-stream.
- Circuit breaker per backend.
- Failure tests. Kill, hang, and recover one backend during traffic; check JSON
  and SSE client outcomes, failover, circuit recovery, and capacity cleanup.
- Concurrent load tests covering baseline, near-capacity, sustained overload,
  and recovery after load falls. Reuse one runner for Phase 3.
- Phase 2 diagnostic metrics (see below), Prometheus scraping, and one small
  Grafana dashboard checked into `deploy/grafana/`.

**Learn**

- Backpressure and load shedding
- Why an unbounded queue turns an overload into a latency disaster
- Tail latency, and why p99 matters more than the mean
- Failure handling when you cannot safely retry

**Done when**

- Establish sustainable capacity for a fixed model, payload distribution, and
  backend configuration. Before overload runs, declare the offered load,
  rejection-latency budget, queue-wait limit, and admitted-request latency target.
- Under sustained overload, queues stay bounded, full queues return `429` within
  the declared rejection budget, and queue waits respect their configured limit.
  Report admitted-request p50/p99 and failures against the declared target;
  flat p99 is not assumed. After load falls, queues drain and service recovers.
- With one backend killed or hung, the other continues serving within its
  capacity. Record client errors and detection/recovery time, and verify that
  recovery restores routing without retries after response commitment.
- Repeated load and failure cycles leave no accumulating goroutines or occupied
  inference slots. Use a bounded runtime observation or profiling check; a new
  public diagnostics endpoint is not required.
- The Grafana dashboard shows queue depth, active streams, TTFT, HTTP error rate,
  rejections, and health per backend where applicable. Interrupted streams are
  checked through terminal events and usage outcomes, not HTTP status alone.

---

## Phase 3. Prefix-aware routing, benchmarks, and write-up

Target: weeks 5 to 8.

**Goal.** Add the feature that sets the project apart, measure it honestly, and package the result.

**Build**

- Prefix-aware routing. Hash the first N characters of the rendered prompt (system prompt plus the start of the messages) and send requests with the same prefix to the same backend. Use rendezvous hashing so adding or removing a backend moves as few prefixes as possible.
- Load fallback. If the preferred backend's queue is above a threshold, route to the least-loaded one instead. Count how often this happens.
- Enable prompt caching in llama.cpp and verify whether repeated prefixes reuse
  prefill work. Keep cache settings equal when comparing routing policies.
- Use the shared load runner for a repeated-prefix workload and an all-unique-prefix
  control. Keep the model, prompt/output lengths, and offered load comparable.
- Compare least-loaded routing with prefix-aware routing at baseline, near-capacity,
  and overload workloads chosen from measured capacity. Use the same offered loads
  for both policies. Report p50/p99 TTFT, request latency, successful throughput,
  token throughput, rejection/failure rates, and sample counts. Separate warm-up
  and cache conditions from measured samples.
- README and write-up (see below).

**Learn**

- Prefill vs decode, and why they stress the hardware differently
- The KV cache and why reusing it cuts TTFT
- Consistent and rendezvous hashing, and the cost of a skewed hash
- How to design a benchmark that does not flatter your own feature

**Done when**

- The least-loaded versus prefix-aware comparison is summarized in the README,
  with raw runner output and configuration recorded in `bench/results/`.
- The README states the result even if routing helps less than expected, and explains why.
- After documented model, runtime, and credential setup, someone can start the
  stack and run the shared benchmark command without undocumented steps. A
  `make bench` shortcut is optional; the runner and setup must be reproducible.

**Optional extension**

After core completion, compare vLLM using the same gateway and workload runner
on suitable hardware. Record model/precision differences and environment limits.
This can teach engine-specific scheduling and batching, but a rented GPU and a
second engine are not required to finish the project.

---

## Metrics to export

Phase 2 needs the existing request, duration, TTFT, active-stream, and queue
metrics, completed rejection reasons, and backend health:

- `gateway_requests_total{key, backend, status}`
- `gateway_ttft_seconds{backend}` (histogram)
- `gateway_request_duration_seconds{backend}` (histogram)
- `gateway_active_streams{backend}`
- `gateway_queue_depth{backend}`
- `gateway_queue_wait_seconds{backend}` (histogram)
- `gateway_rejected_total{reason}` (rate_limit, queue_full, queue_timeout, no_backend)
- `gateway_backend_healthy{backend}`

Phase 3 adds metrics needed to interpret cache-routing experiments:

- `gateway_tokens_total{backend, kind}` where kind is prompt or completion;
  use known usage only and keep unknown consumption explicit
- `gateway_prefix_route_total{result}` where result is hit or fallback

Stream-gap timing is an optional diagnostic when an experiment needs it. Name and
describe it as SSE event gaps; an SSE event is not necessarily one model token.
Do not claim inter-token latency from event timing alone.

Measure TTFT at the gateway from request arrival to the first complete nonterminal
SSE data event accepted by the client-facing writer. Keep client first-content
latency distinct, as described in [benchmarks](benchmarks.md).

## Failure cases to test

- Client disconnects during prefill, and during decode
- Backend closes the connection mid-stream
- Backend hangs and never sends a byte
- Redis is down (authenticated request admission fails closed with `503`)
- Postgres is down (cached keys keep working, new keys cannot be created)
- Request body is huge, malformed, or has `max_tokens` set absurdly high
- SIGTERM with occupied inference slots and queued requests; verify graceful
  drain, forced cancellation, accounting, and capacity cleanup

## Target repo layout

Planned deployment and runner artifacts are added in their phase. The current
baseline runner is `bench/single_stream.py`; a `bench/k6/` tree and a Makefile
are optional.

```
cmd/gateway/main.go
internal/
  auth/
  ratelimit/
  queue/
  router/
  proxy/
  backend/
  metrics/
  store/
deploy/
  docker-compose.yml
  prometheus.yml
  grafana/
bench/
  results/
docs/
  decisions.md
  benchmarks.md
README.md
```

Keep `docs/decisions.md` as a running log. For each non-obvious choice, write the options, what I picked, and why. Examples are fail open vs fail closed on Redis, queue size per backend, and the prefix length used for hashing.

## README target

The top of the README, in this order:

1. One paragraph on what the gateway does.
2. A brief benchmark table comparing least-loaded and prefix-aware routing at
   measured baseline, near-capacity, and overload workloads, linked to full
   measurements, raw samples, and reproduction commands in `docs/benchmarks.md`.
3. The Grafana screenshot.
4. The architecture diagram.
5. A minimal quick start linked to setup and the shared benchmark command.
6. Links to design decisions and a short explanation of results and limitations.

## Rules for myself

- Finish a phase before starting the next one. Do not add features from a later phase early.
- Write the test for a failure case before fixing the bug.
- Every performance claim needs a number and a command that reproduces it.
- Commit only when explicitly requested. Completing a working session does not
  authorize a commit or push.
- Apply for backend and platform roles while Phase 1 is in progress. Link the repo even when it is unfinished.

## Questions I should be able to answer when this is done

- What happens to the upstream request when the client disconnects, and how did I verify it?
- Why does the queue have a bound, and how did I choose the number?
- Why is it safe to retry before the first token and unsafe after?
- Why did I use a Lua script for the rate limiter?
- What is the KV cache, and why does prefix routing reduce TTFT?
- What did my benchmark show, and what would make it misleading?
