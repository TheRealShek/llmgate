# llmgate serving specification

Suppose you're asking a coding assistant why a request timed out. Someone
else starts summarizing a manual on the same GPU. How long will you wait
for the first word? What happens if the server stops halfway through your
answer?

`llmgate` is an OpenAI-compatible gateway written in Go. It decides who can
use the model, which server gets each request, and how long a request can
wait. The inference server (`llama.cpp`) runs the model and generates the
answer.

The goal is to understand real production LLM inference concepts (streaming
boundaries, bounded queueing, overload protection, token budgets, open-loop
evaluation, prefix caching, prefix affinity, and KV-aware routing) without
building enterprise billing or compliance plumbing.

[Phase 2](#phase-2-multiple-backends-and-overload-protection) is complete for
the tested local configuration. Next, [Phase 3](#phase-3-verify-prefix-caching-on-one-backend)
checks whether repeated prompts save prefill work. The [roadmap](#six-phase-roadmap) tracks all six phases.

## What we want to learn

- Two keys can send the same number of requests per minute and use very
  different amounts of GPU time. What does a request limit protect? When do
  we also need a token budget and a limit on concurrent work?
- What happens to latency and goodput when requests keep arriving faster than
  the backend can finish?
- If ten questions start with the same manual excerpt, can we save time by
  sending them to the same server? At what point does waiting for that server
  cost more than recomputing the prompt?

Use [ARCHITECTURE.md](ARCHITECTURE.md) to trace a request and active design
decisions, [CONTEXT.md](CONTEXT.md) for terminology, [README.md](../README.md)
for setup and known limitations, [BENCHMARKS.md](BENCHMARKS.md) for current
baselines, and [EXPERIMENTS.md](EXPERIMENTS.md) for dated run logs.

## Workload and deployment

Target one trusted Linux host running Docker Compose, one gateway, Postgres,
Redis, and one or two `llama.cpp` processes. Use GLM-Edge-4B-Chat Q6_K on the
local RTX 3060 for the baseline. A mixed GPU/CPU setup exercises routing and
failure because both can have equal request counts and very different
remaining work.

One GPU process used [3,692 MiB in the local test](EXPERIMENTS.md#oct-16-2026--local-cpu-vs-gpu-feasibility-check).
Two copies exceed the laptop's 6 GiB of VRAM. For a symmetric routing
comparison, run two matching CPU processes (same threads, model, quantization,
context, slots, and cache settings) and check memory first. For a GPU
placement check, [two smaller Qwen replicas](EXPERIMENTS.md#dec-31-2026-two-qwen-replicas-on-one-rtx-3060)
fit together. They share one GPU, so measure contention separately.

### Reference workload

Use two API keys and a small set of static prompts committed under
`bench/schedules/`:

| Caller | Share | Input after formatting | Output cap |
| --- | ---: | ---: | ---: |
| Developer asking a short question over SSE | 75% | 32 to 96 tokens | 128 tokens |
| Assistant explaining a shared excerpt over SSE | 25% | 512 to 768 tokens | 256 tokens |

Vary the question after a shared excerpt, include an early-diverging control,
and include a skewed workload that concentrates on one popular excerpt.
[Compose](../deploy/docker-compose.yml) defaults to a 2,048-token context
and one slot; verify formatted input plus allowed output fits in the context
window. Each backend serves queued requests in FIFO order.

## Service contract

| Interface | Boundary |
| --- | --- |
| `POST /v1/chat/completions` | API key. One JSON response or SSE stream. Validate body size, JSON, stream flag, and output limit before inference. |
| `GET /v1/models`, `HEAD /v1/models` | API key and request rate limit. No chat generation retry. |
| `GET /v1/healthz`, `GET /v1/readyz` | Public process liveness and backend health respectively. |
| `GET /v1/metrics` | Prometheus scrape within the trusted environment. |
| `llmgate key-create` (CLI) | Creates API keys directly in Postgres. |

Store only key hashes for authentication. Keep credentials, prompts, and answer
bodies out of telemetry and usage rows. Postgres owns keys and best-effort
usage logs (unique `request_id` per attempt, `:attempt-2` on retry). Redis
owns rate limits and daily token reservations (`reserve`/`settle`). Each
gateway owns its own queues, assignments, circuit state, and active-request
cancellation.

### Follow one request

1. The gateway verifies the API key (in-memory cache or Postgres) and checks
   the request rate in Redis.
2. For a valid chat request, it prefers a free slot, then the shortest
   eligible queue. Ties favor fewer total assignments, then rotate. Requests
   wait in FIFO order without consuming daily token quota.
3. Once a slot opens, the server renders the messages and counts prompt tokens.
   The gateway reserves the prompt plus available output cap against the key's
   UTC day in Redis.
4. The client receives one JSON response or SSE stream. When generation ends
   or the client leaves, the gateway releases the slot, writes a best-effort
   usage row to Postgres, and settles the Redis reservation.

Suppose the prompt uses 800 tokens and you ask for up to 200 more. With zero
grace and 900 tokens left, [reserve.lua](../internal/quota/reserve.lua)
reserves 900 and lowers the output cap to 100. If the answer uses 60 tokens,
settlement charges 860 and refunds 40. If the connection dies without usage,
all 900 stay charged. A retry needs its own allowance.

### What changes when something fails?

Choosing a backend counts as a selection. Once the gateway sends headers
(even informational), writes body bytes, or flushes, it has committed to that
response and will not retry.

| Event | Client outcome and invariant |
| --- | --- |
| Eligible queues full | Return `429` with `Retry-After` (`queue_full`). Distinguish from key limits. |
| No eligible backend or queue wait expires | Return `503`. Never restart the wait budget on a move. |
| Backend lost while waiting | Join one alternate at its FIFO tail if possible. |
| Slot granted just before failure detection | A counting transport/read error or HTTP 5xx may move to the alternate. Malformed counts cannot. |
| Generation transport failure or upstream 502/503/504 before commitment | Release slot, log failed attempt, settle quota, then try one alternate. |
| Headers sent, informational response forwarded, body written, or writer flushed | No replay. For interrupted SSE try a bounded terminal `event: error`. Truncated stream without `[DONE]` is a failure. |
| Client disconnect | Cancel pending or upstream work and release capacity. |
| Downstream write or flush stalls | Bound each operation by stream idle timeout. Abort delivery, cancel generation, and release capacity. |
| Redis unavailable | Fail closed with `503` before generation. |
| Postgres unavailable | Cached keys can still authenticate until TTL expiry; misses return `503`. Usage writes log errors and continue. |

With retries enabled, one request gets **at most two selections total**
(`GATEWAY_MAX_ATTEMPTS=1` disables the alternate). See
[response commitment](ARCHITECTURE.md#retry-attempts-and-response-commitment)
for the exact boundary.

## Backend selection and overload

A health probe asks whether the server responds. A circuit breaker tracks
whether real generation requests keep failing. When a circuit opens, the
gateway stops sending it work. After a cooldown, one request tests recovery.

Suppose A fails while you're waiting after 3s of a 5s queue budget. You can
join the back of B's queue with 2s left. If B also fails, there's no third
choice. Prompt counting, generation, and usage logging sit outside that
budget.

The [historical runner](../bench/single_stream.py) is closed-loop (starts the
next request when the previous finishes). Use [`cmd/eval`](../cmd/eval/main.go)
for open-loop runs that schedule arrivals monotonically regardless of slowdown.

## Evaluation and acceptance

We're testing whether the gateway delivers complete answers on time under
fixed arrival schedules.

### What counts as success?

| What the client sees | How we score it |
| --- | --- |
| HTTP 200, nonempty text, `finish_reason: stop` and, for SSE, a final `[DONE]` | Complete. Counts toward goodput if it meets every deadline. |
| `finish_reason: length` | Hit output cap. Count separately and exclude from goodput. |
| Missing finish reason, invalid JSON, terminal error, or broken stream | Failed, even if text arrived. |
| HTTP 429 | Separate `queue_full`, `rate_limit_exceeded`, and `token_quota_exceeded`. |
| HTTP 503 | Separate `queue_timeout`, `no_backend`, and storage failures. |
| Client timeout, cancellation, or missed start | Record separately. None earns credit. |

Count each scheduled request once, including missed starts. Divide on-time
replies by the scheduled window in seconds for goodput. Exclude warm-up and
drain time.

### What do we measure?

| Measure | Question |
| --- | --- |
| On-time replies / scheduled arrivals, per caller | Did either caller lose service when the other got busy? |
| On-time replies / seconds of scheduled traffic | How much useful work did the gateway deliver? |
| First-content and completion latency (median, p99) | How long did readers wait to see text and finish? |
| Queue wait, rejection latency, and attempts per request | Did we wait, reject quickly, or amplify load with retries? |
| Completed replies/s and known output tokens/s | Did output length change enough to explain the result? |

### Simple capacity and overload sweep

1. **Baseline and sweep:** Replay the two-caller schedule across a few
   arrival rates (below capacity, near capacity, overload, and back down to
   baseline). Keep key limits above demand for capacity runs.
2. **Overload and recover:** Verify bounded queue depth, timely `queue_full`
   rejections, and backlog drain when arrivals drop back down.
3. **Fault check:** Kill, hang, and restore a backend under load. Confirm
   exclusion, alternate success, recovery trial, and no leaked slots.
4. **Save outputs locally.** Keep projections, manifests, results and evidence
   under a dated, ignored `bench/results/` directory. Exclude credentials and
   request bodies. Use `cmd/eval score` for offline scoring. Commit the frozen
   schedule and summarize the setup, findings and limitations in Markdown.

## Prefix caching and routing

When two questions share a long opening (system prompt plus manual excerpt),
the model computes attention keys and values (prefill) once. Reusing those
values from the KV cache saves prefill work on the second question; decode
still runs. No answer text is cached.

### Can the engine reuse the prefix?

Start with one pinned `llama.cpp` process and one slot with explicit cache
settings. Compare a cold start, a repeated-prefix prompt, and an
early-diverging control. Repeat after a restart and with competing prompts.
Record evaluated prompt tokens (or engine evidence) alongside first-content
latency.

Verify whether the pinned server reports full prompt tokens or only newly
evaluated tokens on a cache hit. If the count differs from the reservation,
[quota settlement](../internal/quota/limiter.go) keeps the full reservation;
resolve that before comparing routing policies.

### Where should the next question go?

| Policy | Information used | What can go wrong |
| --- | --- | --- |
| Least-loaded (implemented) | Active + waiting requests per eligible backend | An idle replica may re-prefill the entire manual. |
| Prefix affinity (opt-in) | Hash of a prompt prefix + backend name | Evicted cache or every caller queuing on one backend. |
| KV-aware routing (planned) | Estimated reusable tokens + current queue wait | Stale cache hints can send work to the wrong server. |

The default is `least_loaded`. Set `GATEWAY_ROUTING_POLICY=prefix_affinity`
to hash the optional system text and the first 512 bytes of user text.
[Prefix extraction](ARCHITECTURE.md#42-choose-a-backend) falls back to load
on short, unsupported or late input. Rendezvous hashing selects a preferred
eligible backend. Use it if the request can start or wait first in line.
Otherwise use least-loaded. [Prompt counting](../internal/quota/counter.go)
always runs on the selected backend.

For **KV-aware routing**, compare estimated `queue_wait + uncached_prefill`
across eligible backends so an idle cold backend wins when a warm backend's
queue costs more than recomputing the prefix. Prefer direct engine cache
signals if `llama.cpp` exposes them; otherwise use a bounded, expiring
per-backend prefix index (scoped by key, model, and template; cleared on
restart, config change, or unhealthy transition). Label index hits as
**predicted**, keep raw prompts out of the index, and keep hashes out of
telemetry.

All policies obey the same health, circuit, slot, queue, and retry limits.

### Comparing policies

Replay the same static schedules (repeated, unique, and skewed prefixes)
across least-loaded, prefix affinity, and KV-aware routing on matching
replicas at baseline, near capacity, and overload. Compare goodput, TTFT,
routing overhead, fallback rate, and actual engine reuse (when available).
Record extra memory used by the prefix index. A negative result is still a
valid finding.

## Metrics to export

The [current registry](../internal/metrics/metrics.go) exports:

- `gateway_requests_total{key, backend, status}`
- `gateway_ttft_seconds{backend}` (histogram)
- `gateway_request_duration_seconds{backend}` (histogram)
- `gateway_active_streams{backend}`
- `gateway_backend_healthy{backend}` (1 when probes confirm health, 0 otherwise)
- `gateway_queue_depth{backend}`
- `gateway_queue_wait_seconds{backend}` (histogram)
- `gateway_rejected_total{reason}` (`rate_limit`, `queue_full`, `queue_timeout`, `no_backend`)
- `gateway_prefix_route_total{result}` (`preferred`/`fallback`)
- `gateway_tokens_total{backend,kind}` (reported prompt/completion usage)
- `gateway_engine_tokens_total{backend,kind}` (evaluated/cached/generated)
- `gateway_engine_seconds_total{backend,phase}` (prefill/decode)
- `gateway_engine_samples_total{backend,result}` (observed/unavailable)
- `gateway_wait_estimate_seconds{backend,kind}` (predicted/observed/absolute_error)
- `gateway_wait_estimate_unavailable_total{backend}` (first grants without history)

## Six-phase roadmap

Read each phase from the first unchecked item. Check **Done** only when the
linked tests or report support the whole phase.

### Phase 1. Serve and account for one request

- [x] Serve model listing, JSON chat, and streaming chat. Enforce body and
  output limits, propagate disconnects, apply deadlines, and drain on shutdown.
- [x] Authenticate keys, enforce request rates, and reserve/settle daily tokens
  in Redis.
- [x] Log best-effort usage per request with a unique `request_id` (simplified
  from durable recovery/leases; see [README.md](../README.md#known-limitations)).
- [x] **Done** with the [authenticated GPU baseline and fault checks](BENCHMARKS.md#final-authenticated-single-stream-baseline-phase-1-oct-25-2026).

### Phase 2. Multiple backends and overload protection

- [x] Probe named backends, route by local assignments, and bound each FIFO
  queue and its active slots. Remove canceled waiters.
- [x] Open circuits on repeated failures, allow a recovery trial, and share
  one alternate across waiting, counting, and pre-commit generation failures.
- [x] Run [concurrent mixed-backend requests](BENCHMARKS.md#two-client-mixed-gpucpu-check-phase-2-oct-29-2026)
  and [kill a backend with queued work](BENCHMARKS.md#queued-backend-death-check-phase-2-oct-29-2026)
  with and without a reachable alternate.
- [x] Add an open-loop scheduled-arrival runner ([`cmd/eval`](../cmd/eval/main.go)
  and [`internal/eval`](../internal/eval/runner/runner.go)) and verify offline
  scoring rules.
- [x] Count request rate rejections under `rate_limit`.
- [x] Export `gateway_backend_healthy{backend}`.
- [x] Run the simple capacity/overload sweep and one backend kill/hang/restore
  check under load via `cmd/eval`.
- [x] **Done** for the [repeated local overload and recovery checks](BENCHMARKS.md#phase-2-overload-and-recovery).
  Committed streams were never replayed and slots drained. See the report for
  missed deadlines and the slower CPU cancellation case.

### Phase 3. Verify prefix caching on one backend

- [x] Run the [cold, repeated and early-diverging cases](EXPERIMENTS.md#dec-31-2026-prefix-reuse-on-a-single-glm-backend)
  with `cmd/eval`. Record evaluated tokens separately from usage, which stays
  unknown when absent.
- [ ] Test restart, competing prompts, and multiple slots. Confirm quota
  treatment stays correct when caching is enabled.
- [ ] **Done** when engine evidence shows where reuse occurs or rules it out.

### Phase 4. Route by prefix affinity

- [x] Extract a bounded pre-selection prefix with timeout fallback to
  least-loaded.
- [x] Implement and test rendezvous selection and queue-depth fallback in
  the [router](../internal/router/router.go), including retry exclusion.
- [x] Pass the prefix through gateway attempts and count preferences and
  fallbacks. Verify unique prompts sharing only a template spread across
  replicas.
- [ ] **Done** when repeated prefixes select a stable eligible backend,
  overload triggers fallback, and Phase 2 safety checks still pass.

### Phase 5. Route by expected KV reuse and load

- [x] Compare completed engine timings with usage and [measure shared GPU contention](EXPERIMENTS.md#dec-31-2026-shared-gpu-contention).
- [x] [Measure first-wait estimates](EXPERIMENTS.md#dec-31-2026-first-wait-estimates)
  on single-slot backends alongside live routing.
- [x] [Check single-slot prefix predictions](EXPERIMENTS.md#jan-1-2027-prefix-predictions)
  with one expiring digest per backend, scoped by key, model and fixed template.
  Gateway restarts and observed health or circuit changes invalidate history.
- [x] [Compare first-wait plus prefill against idle prefill](ARCHITECTURE.md#phase-5-when-is-a-first-wait-worthwhile)
  in shadow mode with a 20% minimum saving to recommend waiting.
- [ ] Calibrate the estimate and margin on matched workloads before changing placement.
  Record predicted overlap separately from confirmed reuse and measure overhead.
- [ ] **Done** when tests show both a warm backend winning and an idle cold
  backend winning, with safe load-only fallback for missing or stale hints.

### Phase 6. Compare and publish the result

- [ ] Run the three-policy comparison on matching replicas with `cmd/eval` and
  repeat a fault check with the candidate policy enabled.
- [ ] Publish the comparison table, reproduction steps, key tradeoffs
  and limitations in `README.md` / `BENCHMARKS.md`.
- [ ] **Done** when another developer can reproduce the comparison and explain
  which policy to run for each workload.

## Outside the initial scope

No durable SaaS billing, crash-recovery leases, Redis AOF admission guards,
admin HTTP API, instant in-flight key revocation, data retention loops,
Grafana dashboards, multi-gateway coordination, Kubernetes, or public internet
exposure. Keep the service private on one host.

**Recommended follow-up, outside current scope.** If one key's burst makes
the other miss deadlines below aggregate capacity, compare FIFO with per-key
fair scheduling on the same trace.
