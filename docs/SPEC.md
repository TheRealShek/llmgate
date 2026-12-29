# llmgate serving specification

Suppose you’re asking a coding assistant why a request timed out. Someone
else starts summarizing a manual on the same GPU. How long will you wait
for the first word? What happens if the server stops halfway through your
answer?

`llmgate` is an OpenAI-compatible gateway written in Go. It decides who can
use the model, which server gets each request and how long a request can
wait. The inference server (llama.cpp) runs the model and generates the answer.

This is the implementation plan. We’re in [Phase 2](#phase-2-multiple-backends-and-overload-protection).
The next step is to measure what happens when requests keep arriving even
as replies slow down. The [roadmap](#six-phase-roadmap) tracks all six phases.

## What we want to learn

Two keys can send the same number of requests per minute and use very
different amounts of GPU time. What does a request limit protect? When do
we also need a token budget and a limit on concurrent work?

If you get one answer, did the model run once? Follow a retry through the
usage records and check how much allowance remains.

Now suppose ten questions start with the same manual. Can we save time by
sending them to the same server? At what point does waiting for that server
cost more than reading the manual again?

Use the [architecture](ARCHITECTURE.md) to trace a request and active design
decisions, [CONTEXT.md](CONTEXT.md) for terminology, [README.md](../README.md)
for setup and config, [BENCHMARKS.md](BENCHMARKS.md) for current baselines, and
[EXPERIMENTS.md](EXPERIMENTS.md) for dated run logs and reproduction commands.

## Workload and deployment

Target one trusted Linux host running Docker Compose, one gateway, Postgres,
Redis and one or two llama.cpp processes. Use GLM-Edge-4B-Chat Q6_K on the
local RTX 3060 for the baseline. The mixed GPU/CPU setup exercises routing and
failure. A CPU and a GPU can have equal request counts and very different
remaining work.

One GPU process used [3,692 MiB in the local test](EXPERIMENTS.md#oct-16-2026--local-cpu-vs-gpu-feasibility-check).
Two copies at that size exceed the laptop’s 6 GiB of GPU memory. For a
local comparison, first try two CPU processes with matching thread counts,
model, quantization, context, slots and cache settings. Check memory before
running both. They share memory bandwidth and cooling. The result can guide
routing on this host. A GPU recommendation needs a separate GPU comparison.

### Reference workload

Start with two API keys and public passages from a pinned revision of the
Rust Book. Supply passages directly so we can measure serving time without
running retrieval. These are starting values for the pilot.

| Caller | Share | Input after formatting | Output cap |
| --- | ---: | ---: | ---: |
| Developer asking a short question over SSE | 75% | 32 to 96 tokens | 128 tokens |
| Assistant explaining a manual excerpt over SSE | 25% | 512 to 768 tokens | 256 tokens |

Save the source paths and checksums. Vary the question after a shared excerpt,
change the opening early, then concentrate requests on one popular excerpt.
Check how often replies hit the cap and leave room for natural endings.
[Compose](../deploy/docker-compose.yml) defaults to a 2,048-token context
and one slot. Check the actual context per slot and available memory each
time the slot count changes. The formatted input and allowed output must fit.

Run each alone first, then replay the same interactive arrivals with the
second caller active. Record actual rendered input and generated token counts,
context limit, output caps, key limits, workload mix and seed. Keep key limits
above intended demand for capacity tests. Exercise them separately. Report
each caller independently. Each backend serves queued requests in arrival
order (first in, first out, or FIFO). A burst from one key can make the other wait even when both stay
within their limits.

## Service contract

| Interface | Boundary |
| --- | --- |
| `POST /v1/chat/completions` | API key. One JSON response or a stream of server-sent events (SSE). Validate body size, JSON, stream flag and output limit before inference. |
| `GET /v1/models`, `HEAD /v1/models` | Storage guard and API key. No chat generation retry. |
| `GET /v1/healthz`, `GET /v1/readyz` | Public process liveness and backend health respectively. Neither promises a free slot or successful accounting. |
| `GET /v1/metrics` | Prometheus scrape. Keep operational data within the trusted environment. |
| `POST /v1/admin/keys`, `DELETE /v1/admin/keys/{id}` | Optional loopback listener with a separate operator token. |

Store only key hashes for authentication. Keep credentials, prompts and answer
bodies out of telemetry and accounting. Postgres owns keys and delivered usage.
Redis shares rate limits, daily reservations and pending accounting records.
Each gateway owns its own queues, assignments, circuit state and active-request
cancellation. Adding a second gateway would multiply local slot allowances.

### Follow one request

1. The gateway checks that it can safely record usage. It verifies the key
   and checks the request rate in Redis.
2. For a valid chat request, it chooses an available server with the fewest
   active and waiting requests. If all its slots are busy, the request waits.
   Waiting uses none of the daily token allowance.
3. Once a slot opens, the server turns the messages into the exact text the
   model will see and counts its tokens. The gateway reserves the input plus
   the maximum output against the key’s UTC day. It records the attempt
   durably before asking that server to generate.
4. The client gets one JSON response or a stream of server-sent events
   (SSE). When generation ends or the client leaves, the gateway releases
   the slot. It then records the outcome and adjusts the charge if it knows
   how many tokens the model used.

Suppose the prompt uses 800 tokens and you ask for up to 200 more. With
zero grace and 900 tokens left, the [quota check](../internal/quota/reserve.lua)
reserves 900 and lowers the output cap to 100. With only 800 left, there’s
no room for even one output token, so the gateway returns `429`.

If the answer uses 60 tokens, the gateway charges 860 and releases 40.
If the connection dies without usage, all 900 stay charged. A retry needs
its own allowance even if the client saw nothing.

### What changes when something fails?

Choosing a backend counts as a selection. If the request leaves the queue
without starting inference, that selection creates no usage row. Once the
gateway sends headers, writes part of the body or flushes the response,
it has committed to that answer and can’t start over.

| Event | Client outcome and invariant |
| --- | --- |
| Eligible queues full | Return `429` with `Retry-After`. No inference admission. Distinguish this from a key limit. |
| No eligible backend or queue wait expires | Return `503`. Never restart the wait budget on a move. |
| Backend lost while waiting | Join one alternate at its FIFO tail if possible. Only the attempt reaching inference gets a usage row. |
| Slot granted just before failure detection | A counting transport/read error or HTTP 5xx may use the same alternate. A malformed count cannot. |
| Generation transport failure or upstream 502/503/504 before commitment | Finish the failed attempt's accounting before a possible retry. If no alternate can enter, preserve the upstream failure. |
| Headers sent, informational response forwarded, body written or writer flushed | No replay, even before visible text. For interrupted SSE try a bounded terminal error. A truncated stream without `[DONE]` is a failure even with HTTP 200. |
| Client disconnect | Cancel pending or upstream work and release capacity. Verify actual decoding stops separately. |
| Local revocation or accounting ownership loss | Cancel work. Before final headers, return `401` for revocation or `503` for lost ownership. Abort a committed response. |
| Downstream write or flush stalls | Bound each operation by the stream idle timeout. Abort delivery, cancel generation, and release capacity. |
| Redis unavailable or durable admission unsafe | Fail closed with `503` before generation. Changing inference servers cannot repair shared storage. |
| Postgres unavailable | Unexpired cache entries can still authenticate. Misses cannot. Detected delivery failure pauses new chat even for cached keys. |

With retries enabled, one request gets **at most two selections total**
across queue moves, counting and generation. Set `GATEWAY_MAX_ATTEMPTS=1` to disable the alternate.
A retry can extend end-to-end time because upstream deadlines
apply per attempt. See [response commitment](ARCHITECTURE.md#retry-attempts-and-response-commitment)
for the exact boundary.

## Accounting and recovery

Suppose the gateway dies after the model starts but before Postgres sees a
usage row. The next worker needs to distinguish an unfinished request from a
finished request whose delivery failed. Redis holds the admission and, when
available, the final outcome until the worker can finish delivery.

Before generation, Redis must acknowledge that it saved the request ID and
reservation to disk. If the store is full or unavailable, the gateway returns
`503`. It keeps credentials, prompts and answers out of these records.

If the worker finds a final outcome, it retries the Postgres write and the
quota adjustment against the original UTC day. Replaying the same record
must never create a second row or refund tokens twice.

If the owner died and left only an admission, recovery marks the attempt
interrupted and keeps the reservation. Counting SSE events won’t recover
the missing usage. One event can contain several tokens or no text at all.

## Backend selection and overload

A health probe asks whether the server responds. A circuit breaker tracks
whether real generation requests keep failing. A server can pass its health
check and still fail every chat request. When the circuit opens, the gateway
stops sending it work. After a cooldown, one request tests whether it recovered.

Suppose A fails while you’re waiting. You’ve used 3 seconds of a 5-second
queue budget. You can join the back of B’s queue with 2 seconds left. If B
then fails, there’s no third choice. Time spent counting tokens or generating
an answer falls outside that queue budget.

We saw a race in the [backend-death test](BENCHMARKS.md#queued-backend-death-check-phase-2-oct-29-2026).
A slot opened on server A before the probe noticed the outage. The next request
tried to count tokens on A. That failure can now use the same move to B.
The test used faster probes than usual. We still need to measure recovery
with the settings we plan to run.

The [runner](../bench/single_stream.py) currently starts another request when
a worker finishes. That answers “what can ten busy clients complete?” A
different question is “what happens if ten requests arrive each second even
when replies take longer?” Schedule each arrival from the start of the run.
Bound workers, record missed starts and never burst to catch up.

## Evaluation and acceptance

We’re testing whether the gateway delivers a usable response on time.
The same model answers the same questions in each run. We don’t grade
the factual accuracy of its answers here.

### What counts as success?

Suppose we schedule 100 requests over 20 seconds. The gateway rejects 20,
five streams break and ten answers arrive late. The other 65 finish on time.
That’s **65% served on time** and **3.25 useful replies per second** (goodput).
If we only timed the 75 complete answers, we’d miss a quarter of the workload.

Start with single-answer text requests. Enforce these rules in the
[open-loop eval runner and offline scorer](../cmd/eval/main.go) before trusting
a comparison. The historical closed-loop script
[`bench/single_stream.py`](../bench/single_stream.py) checks for text and
`[DONE]` only and remains unchanged for earlier baselines.

| What the client sees | How we score it |
| --- | --- |
| HTTP 200, nonempty text, `finish_reason: stop` and, for SSE, a final `[DONE]` | Complete. Count it toward goodput only if it meets every applicable deadline. |
| `finish_reason: length` | The output hit its cap. Count it separately and exclude it from useful replies. |
| Missing finish reason, invalid JSON, terminal error or broken stream | Failed, even if text arrived. |
| HTTP 429 | Separate `queue_full`, `rate_limit_exceeded` and `token_quota_exceeded` using the error code. |
| HTTP 503 | Separate `queue_timeout`, `no_backend` and storage failures. Keep unknown errors visible. |
| Client timeout, cancellation or missed start | Record each separately. None earns credit. |

Why separate a capped reply? In the [mixed-backend check](BENCHMARKS.md#two-client-mixed-gpucpu-check-phase-2-oct-29-2026),
all 20 streams reached their 32-token cap. That proved the gateway could
deliver a fixed amount of work. It tells us little about whether a reader
got a complete answer. Keep fixed-output tests separate from the chat score.

Count each scheduled request once, including missed starts. A late reply
is a complete reply that missed a deadline. Divide on-time replies by the
scheduled window in seconds for goodput. Exclude warm-up and drain time.

Use one row per scheduled request. Record its ID, caller, workload, scheduled
and actual start, first nonempty text for SSE, end time, HTTP status, error
code, finish reason, token counts when known and final outcome. Join attempts
by gateway request ID when available. A retry can add a usage row but can’t
earn a second success. Keep deliberate fault injections in a separate run.

Check the scorer by hand on the 100-request example and on tiny fixtures
for every row above. Include a retry that succeeds, an error after text and
a request exactly on its deadline (it passes). Reject duplicate IDs, missing
outcomes and totals that don’t add up. At the drain cutoff, mark outstanding
requests timed out. Assign each result to the interval that scheduled it.

### What do we measure?

| Measure | Question |
| --- | --- |
| On-time replies / scheduled arrivals, per caller | Did either caller lose service when the other got busy? |
| On-time replies / seconds of scheduled traffic | How much useful work did the gateway deliver? |
| First-content and completion latency | How long did readers wait to see text and to finish? |
| Queue wait, rejection latency and attempts per request | Did we wait, reject quickly or give the backend more work? |
| Completed replies/s and known output tokens/s | Did output length change enough to explain the result? |

Start client deadlines at the scheduled time. Keep send delay separate.
Report median and p99 (the 99th percentile) for complete replies and show
failures alongside. Report rejection times separately by reason. Include
sample counts, unknown usage and the maximum when a few requests dominate
the tail. Keep each repeat visible. Record CPU use, peak RAM and GPU
memory so we can tell when the load generator competes with the server.

### Proposed capacity experiment

1. **Prepare two sets of requests.** Use one to tune and keep the other
   for the final comparison. Keep questions about the same passage together.
   Save public source revisions, workload IDs, arrival offsets, caller mix,
   token limits, sampling settings and random seed. Replay identical schedules.
2. **Run a pilot.** Pick a first-text deadline for streams, a completion
   deadline and a minimum on-time fraction for each caller. Set the queue
   wait, rejection and recovery limits. Freeze these before scoring, along
   with warm-up, run duration, drain time and allowed generator delay.
   Start with three repeats. Freeze the rate steps, queue sampling interval
   and maximum acceptable queue growth too.
3. **Find capacity.** Increase arrivals per second in steps. Take the highest
   tested rate where both callers meet their targets in every repeat and the
   rise in average queue depth from the third to fourth quarter stays
   within the chosen limit on each backend. Try a higher rate. If it still
   passes, report a lower bound. Discard capacity claims if the generator misses starts,
   runs late beyond its limit or hits a key limit. Keep the failed run.
4. **Overload and recover.** Start at 50%, then 90%, 150% and back to 50%
   of the least-loaded policy’s measured capacity. Keep these rates fixed
   across policies. Compare shallow and deep queues. Under overload, require
   bounded depth, timely full-queue rejection and no expired slot grants.
   Measure from the drop in demand until the backlog drains and both callers
   meet their targets for a full predeclared window.
5. **Make it reproducible.** Save the code revision, image and model digests,
   hardware, slot counts, queue settings, cache state, schedule and raw results
   with the command. Rerun the report from those rows without calling the model.
   Use the `bench/results/` pattern with a dated
   run name, raw JSON and matching metadata. Record uncommitted changes
   with source hashes, CPU power settings and competing load. Keep credentials
   and request bodies out of published results.

### Failure checks

Repeat the [two-client trial](BENCHMARKS.md#two-client-mixed-gpucpu-check-phase-2-oct-29-2026)
that saw two failures and quota warnings. Save client errors, request IDs
and dependency timings even when the runner exits unsuccessfully. Investigate
any recurrence before closing Phase 2. If it doesn’t recur, record what we
tried and keep the original cause listed as unknown.

After each fault, check the gateway’s queue and stream gauges and llama.cpp’s
`/slots`. Compare before-and-after counters and reconcile each admitted attempt
with one Postgres usage row. Verify Redis charges against known usage and
retained reservations. Explain any recovered rows. Use repeated integration
tests to check goroutine counts after drain. The gateway’s Prometheus registry
doesn’t expose them.

[Grafana's load model guide](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/)
explains why a fixed worker pool waiting for replies reduces demand during a
slowdown. [Google SRE on overload](https://sre.google/sre-book/handling-overload/)
motivates tracking attempts per request. Even one retry per caller can push
the surviving backend over capacity.

## Prefix caching and routing

Imagine two questions about the same manual. Both start with the same system
instructions and 500 tokens of manual text. Only the last sentence differs.
When processing the first question, the model computes attention keys and
values for the input tokens (prefill). Keeping those values in the KV cache
can save work on the second question. Generating its answer (decode) still
takes work. No answer text is served from a response cache.

### Can the engine reuse the prefix?

Start with one pinned llama.cpp process and one slot. Make cache settings
explicit. Compare a cold start, a second question with the same opening and
a control that changes the opening early. Repeat after a restart and with
competing prompts. Restart the engine with no restored cache before each
cold run. Replay the same warm-up for every warm run. Record evaluated prompt tokens or equivalent engine
evidence alongside first-content latency. Verify behavior on the pinned build
before relying on the [server documentation](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md).

A shared paragraph halfway through two different prompts does not establish
a common prefix. Compare the actual token sequence from the beginning,
including template and special tokens. Keep billing based on the full prompt
and output under the existing quota policy. Reused computation changes cost
without changing what the client submitted.

Check whether the pinned server reports the full prompt or just the tokens
it evaluated on a cache hit. If the count differs from the reservation, the
[settlement code](../internal/quota/limiter.go) charges at least the reserved
amount. Resolve any lost refunds before comparing policies.

### Where should the next question go?

| Policy | Information used | What can go wrong |
| --- | --- | --- |
| Least-loaded, implemented | Count waiting and active requests per eligible backend | An idle replica may have to process the entire manual again. |
| Prefix affinity, planned | Prefer the same backend for the same opening | The backend may have evicted the manual, or every caller may queue there. |
| KV-aware routing, planned | Compare likely reusable tokens and current work per backend | Outdated cache information can send work to the wrong server. |

Today the [prompt counter](../internal/quota/counter.go) calls the selected
backend to render and tokenize the request. Both new policies need information
before selection. First verify a candidate renderer against the pinned chat
template for roles, Unicode and special tokens. Measure any extra call or CPU
cost. If exact rendering requires a new dependency or backend service, settle
that choice before implementation. Keep authoritative counting on the chosen
backend. Put a short deadline on any extra call before selection. A busy
server could otherwise make the request wait before it reaches the queue.
Include this time in client latency and fall back to least-loaded on timeout.

For **prefix affinity**, hash the first N characters of the rendered prompt
together with each eligible backend name. Pick the highest score (rendezvous
hashing). Fall back to least-loaded when the preferred queue exceeds a
threshold. Tune N and the threshold on pilot data. Check that shared template
text alone does not send all unique questions to one backend.

For **KV-aware routing**, consider an idle B and a busy A that may still
hold the manual. If A saves an estimated 300 ms of prefill but adds 500 ms
of waiting, choose B. These numbers illustrate the decision. Estimate time
to first content from queue delay and remaining prefill cost, calibrate both
from measurements and compare predictions with observed outcomes.

First check what the pinned server exposes about cache contents, resets and
evictions. Prefer direct engine evidence. If unavailable, test a bounded,
expiring per-backend index of recently processed token prefixes and label
its results **predicted**. A previous assignment alone cannot prove reuse.
Scope hints by key, model and template. This can miss reuse across keys.
Clear hints on configuration changes and when an unhealthy server returns
to service. Expire old hints in case probes missed a restart or eviction. Keep
raw prompts out of the index and hashes out of telemetry. This isolates
routing hints only. Engine-level cache isolation needs separate verification.

All policies obey the same health, circuit, slot, queue and retry limits.
Routing hints cannot reserve capacity or authorize a request. See
[vLLM on prefix caching](https://docs.vllm.ai/en/stable/features/automatic_prefix_caching/)
and [NVIDIA Dynamo on KV-aware routing](https://docs.nvidia.com/dynamo/knowledge-base/concepts/system-architecture/kv-aware-routing)
for the mechanisms to compare.

### How do we choose a policy?

Replay identical scheduled arrivals on matching replicas for repeated,
unique and heavily skewed prefixes at baseline, near capacity and overload.
Freeze model, template, cache settings, slots, key limits and routing parameters.
Match input lengths and output caps, then report actual token counts. Separate
cold starts and warm-up, alternate policy order and repeat runs.

Use the held-out requests once tuning ends. Compare each policy with
least-loaded on the same schedule. Then compare KV-aware routing directly
with prefix affinity. Does knowing more about the cache help enough to pay
for tracking it?

Before the run, set the smallest gain in goodput worth keeping. Compare
paired repeats at near capacity on repeated prefixes. Report each difference,
including losses. Keep the simpler policy if the direction changes across
repeats. Require the median paired gain to exceed both the chosen minimum
and the simpler policy’s spread (highest minus lowest goodput). This is a
decision rule for this experiment. Both callers must still meet their targets
at baseline and near capacity. Overload and failure checks must pass too.

For each policy, report time spent choosing a server, how often it fell back,
and how much work the engine actually reused when available. Measure the
extra memory used by the prefix index. A negative result completes the
experiment. Missing evidence for a required check leaves it open.

## Metrics to export

The [current registry](../internal/metrics/metrics.go) exports these families.
TTFT means time to first token, with the event boundary defined below.

- `gateway_requests_total{key, backend, status}`
- `gateway_ttft_seconds{backend}` (histogram)
- `gateway_request_duration_seconds{backend}` (histogram)
- `gateway_active_streams{backend}`
- `gateway_queue_depth{backend}`
- `gateway_queue_wait_seconds{backend}` (histogram)
- `gateway_rejected_total{reason}` (`queue_full`, `queue_timeout`, `no_backend`)

Phase 2 still needs two signals.

- Add `rate_limit` to rejection reasons.
- Export `gateway_backend_healthy{backend}` from the health snapshot.

Phases 3 through 5 add metrics for cache and routing experiments.

- `gateway_tokens_total{backend, kind}` where kind is prompt or completion.
  Use known usage only and report missing counts separately.
- `gateway_prefix_route_total{result}` where result is preferred or fallback.
  A preferred route says nothing about actual cache reuse.

The gateway starts its TTFT clock when the request arrives. It stops when
the writer accepts the first complete nonterminal SSE data event. That event
might only describe the assistant’s role. The [client](EXPERIMENTS.md#reproducing-single-stream-comparisons)
waits for actual text. Gaps between events tell us how often the stream
updates. One event can carry several tokens. On a retry, the second usage
row starts its clock at the second attempt. The gateway metric still includes
time spent on the first attempt.

## Six-phase roadmap

Read each phase from the first unchecked item. A checked implementation
does not imply a deployed measurement. Check **Done** only when the linked
tests or report support the whole phase.

### Phase 1. Serve and account for one request

- [x] Serve model listing, JSON chat and streaming chat. Enforce body and
  output limits, propagate disconnects, apply deadlines and drain on shutdown.
- [x] Authenticate keys, revoke locally, enforce request rates and reserve
  daily tokens before inference.
- [x] Recover abandoned admissions, retry delivery and settle known usage
  once across restarts and UTC rollover. Reject unsafe storage.
- [x] **Done** with the [authenticated GPU baseline and fault checks](BENCHMARKS.md#final-authenticated-single-stream-baseline-phase-1-oct-25-2026).

### Phase 2. Multiple backends and overload protection

- [x] Probe named backends, route by local assignments and bound each FIFO
  queue and its active slots. Remove canceled waiters.
- [x] Open circuits on repeated failures, allow a recovery trial and share
  one alternate across waiting, counting and pre-commit generation failures.
- [x] Run [concurrent mixed-backend requests](BENCHMARKS.md#two-client-mixed-gpucpu-check-phase-2-oct-29-2026)
  and [kill a backend with queued work](BENCHMARKS.md#queued-backend-death-check-phase-2-oct-29-2026)
  with and without a reachable alternate.
- [x] Add an open-loop scheduled-arrival runner ([`cmd/eval`](../cmd/eval/main.go)
  and [`internal/eval`](../internal/eval/runner.go)). Offline `httptest` tests
  verify start times, bounded workers, missed-start accounting, and drain
  cancellation. Historical scripts under `bench/` remain unchanged.
- [x] Verify the [scoring rules](#what-counts-as-success) against hand-scored
  fixtures and reproduce the report offline from saved manifest/JSONL rows.
- [ ] Replay the two callers alone and together. Run the [capacity experiment](#proposed-capacity-experiment)
  and choose a queue bound from measured waiting and timely completions.
- [ ] Add rate-limit and backend health metrics, Prometheus scraping and
  one Grafana dashboard under `deploy/grafana/`. Distinguish saturation from
  backend loss using depth, wait, active streams, TTFT, health, HTTP errors
  and rejection reasons. Verify interrupted streams against client reports.
- [ ] Kill, hang and restore a backend under load at intended settings.
  Measure exclusion, alternate success, recovery trial and normal routing.
  Exercise prefill, mid-stream failure, queued cancellation and shutdown
  with occupied slots. Run the [failure checks](#failure-checks) after drain.
- [ ] **Done** when repeated runs meet the declared overload and recovery
  checks with no replay after commitment, leaked slots, duplicate settlements
  or unexplained outcomes in the scored runs.

### Phase 3. Verify prefix caching on one backend

- [ ] Configure the pinned engine and add cold, repeated and early-diverging
  cases to the runner. Record known token totals and unknown usage separately.
- [ ] Test restart, competing prompts and multiple slots. Confirm that
  identical inputs retain the same quota treatment with caching enabled.
- [ ] **Done** when engine evidence establishes where reuse occurs or rules
  it out for the tested configuration. Timing alone leaves this check open.
  Resolve missing reuse before attributing any routing gain to caching.

### Phase 4. Route by prefix affinity

- [ ] Verify pre-selection rendering, measure its cost and test fallback.
- [ ] Implement rendezvous selection and queue fallback. Count preferences
  and fallbacks. Test ties, skew, removal and recovery. A retry must exclude
  the failed server even if it wins the hash again. Check that unique prompts
  sharing only the template spread across replicas.
- [ ] **Done** when repeated prefixes select a stable eligible backend,
  overload triggers fallback and all Phase 2 safety checks still pass.

### Phase 5. Route by expected KV reuse and load

- [ ] Verify engine signals or build the bounded prediction index. Exercise
  expiration, eviction, restart, key separation and model changes.
- [ ] Implement and calibrate the wait plus prefill estimate. Record predicted
  overlap separately from confirmed reuse and measure decision overhead.
- [ ] **Done** when tests show both a warm backend winning and an idle cold
  backend winning, with safe load-only fallback for missing or stale hints.

### Phase 6. Compare and publish the result

- [ ] Run the [three-policy comparison](#how-do-we-choose-a-policy) and
  repeat failure checks with the candidate policy enabled.
- [ ] Publish configuration, commands, raw samples under `bench/results/`,
  sample counts, limitations and a dashboard screenshot. Summarize the
  recommendation and tradeoffs in the README.
- [ ] **Done** when another developer can reproduce the comparison after
  documented setup and explain which policy to run for each workload on
  the tested hardware. Matching CPU replicas qualify for the local comparison.
  If no matching pair fits, leave this phase open.

## Outside the initial scope

Completing these phases demonstrates a measured operating range on one host.
It leaves host loss, disk loss, stale Redis promotion, coordinated admission
across gateways and public network exposure outside the guarantee. Keep the
service private. No model training, custom kernels, UI beyond Grafana,
Kubernetes, multi-region deployment or language rewrite belongs in the core.

**Recommended follow-up, outside current scope.** If one key's burst makes
the other miss deadlines below aggregate capacity, compare FIFO with per-key
fair scheduling on the same trace. Measure both callers' goodput, unused
slots and starvation. This adds queue and cancellation complexity. If both
callers meet their targets, keep FIFO. A vLLM comparison remains optional
after core completion with hardware, model and precision differences disclosed.
