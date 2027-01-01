# Experiments

Summaries of exploratory and historical runs for `llmgate`, plus reproduction commands. Current verified baselines live in [BENCHMARKS.md](BENCHMARKS.md).

## Jan 1, 2027. Prefix predictions

Repeat the [two Qwen replica check](#reproduce-the-qwen-check) in a fresh
project with outputs under `bench/results/2027-01-01-prefix-prediction/`.
After both schedules, run
`curl -fsS "$GATEWAY_URL/v1/metrics" | grep '^gateway_prefix_prediction_total'`.
Compare the counters with `timings.cache_n` and `timings.prompt_n` in the
prefix schedule's `results.jsonl` and backend names in Postgres usage rows.

All eight calls including warmup completed. The five short prompts produced
no predictions. All three long prompts went to A, each adding one sample.

| Request | Prediction | Cached | Evaluated | Reuse |
| --- | --- | ---: | ---: | --- |
| Cold | unknown | 24 | 659 | low |
| Changed question | match | 675 | 8 | high |
| Different manual | miss | 24 | 660 | low |

Even the cold request reused template tokens. The half-cached cutoff
distinguishes these examples. Three serial requests cannot establish
accuracy under contention or demonstrate a routing speedup.

## Dec 31, 2026. First wait estimates

On the [two Qwen replicas](#reproduce-the-qwen-check), the two first waiters
on A averaged **693 ms** from acquisition start to grant. The mean prediction
was **552 ms** and mean absolute error was **141 ms**. Both pairs went to A
while B was idle. Predictions had no effect on placement. This small run
checks measurement wiring. Two waits cannot establish predictive accuracy.

Use a fresh dual Qwen stack and the environment from the linked setup.
First replay the two-caller fixture with only the model changed. Then change
the openings and arrival times to force two pairs onto one replica. Keep
the same processes so the estimator retains the initial mixed workload.

```sh
out=bench/results/2026-12-31-wait-estimate/replay
mkdir -p "$out"
for s in two-caller-example paired; do
  jq --arg mode "$s" '
    (.warmup[],.requests[]) |= (.payload.model="qwen2.5-1.5b-instruct")
    | if $mode=="paired" then
        .requests[1].arrival_ms=100 | .requests[3].arrival_ms=2100
        | (.warmup[],.requests[]) |= (
            .payload.max_tokens=128 |
            .payload.messages[0].content=(("Warehouse inventory record. " * 22) +
              "List 100 numbered items in a warehouse with a short description of each."))
      else . end
  ' bench/schedules/two-caller-example.schedule.json > "$out/$s.json"
  curl -fsS "$GATEWAY_URL/v1/metrics" > "$out/$s-before.prom"
  go run ./cmd/eval run -schedule "$out/$s.json" -target "$GATEWAY_URL" \
    -out "$out/$s" -policy prefix_affinity
  curl -fsS "$GATEWAY_URL/v1/metrics" > "$out/$s-after.prom"
done
```

Compare the deltas of `gateway_wait_estimate_seconds_sum` and
`gateway_wait_estimate_seconds_count` by kind. No estimates were unavailable.
All four paired replies reached the output cap and reused 133 of 134 prompt
tokens. This workload measures waiting, not answer quality or goodput.

### Check missing overlap history

On a fresh stack, repeat the loop above with a new output path. For the
paired schedule use arrivals of 0, 40, 100 and 3000 ms. Remove the repeated
warehouse prefix from just the second request, leaving the list instruction.
The first two streams ran on A and B with 1,531 ms of overlapping text.
The third request queued on A. Only solo history was available, so A
reported one unavailable estimate and no predicted wait. This verifies
the fallback, not the accuracy of a prediction trained on overlapping work.

## Dec 31, 2026. Shared GPU contention

**Two replicas fit in memory, but they compete for compute.** The same
128-token replies took about twice as long to decode when both replicas
generated at once. A free slot on B can slow a request already running on A.
A future scheduler should distinguish idle and overlapping decode measurements
when estimating remaining work on this laptop.

We ran three fresh [dual Qwen stacks](#dec-31-2026-two-qwen-replicas-on-one-rtx-3060).
Each ran the [two-caller fixture](../bench/schedules/two-caller-example.schedule.json)
once with the original spacing, then once with simultaneous pairs. Both used
one warmup and four measured requests. The short inputs all fell back to
least-loaded selection. We did not compare routing policies.

| Measurement | Spaced | Paired |
| --- | ---: | ---: |
| Arrival times (ms) | 0, 1000, 2000, 3000 | 0, 0, 2000, 2000 |
| Peak simultaneous client requests | 1 | 2 |
| Median engine decode per matched reply | 767 ms | 1,599 ms |
| Matched decode range | 759–774 ms | 1,594–1,606 ms |
| Median overlap of matched text streams | 0 ms | 1,590 ms |

The matched replies are `dev-002` and `dev-003`, six samples per column.
Both emitted 128 tokens in every run. We measured `timings.predicted_ms`
and the intersection of their first-to-last text intervals, clamped at zero.
The other pair had unequal output lengths. All 24 measured requests returned
200, but 18 ended at the output limit. These are timing samples, not 24
on-time answers. Order was fixed and cache state carried over between the
two schedules. The result does not estimate capacity on independent GPUs.

Across the six runs, aggregate Prometheus counter deltas matched `cmd/eval`
usage, engine token counts and phase times for all 30 replies including
warmups. No timing sample was unavailable. Raw outputs stay local.

### Repeat the comparison

Use the [Qwen setup](#reproduce-the-qwen-check) with a new project and output
path for each repetition. After readiness, use this loop instead of the
prefix check. Keep the same server processes for both runs in each pair.

```sh
out=bench/results/2026-12-31-qwen-contention/replay-1
mkdir -p "$out"
for s in two-caller-example paired; do
  jq --arg mode "$s" '
    (.warmup[],.requests[]) |= (.payload.model="qwen2.5-1.5b-instruct")
    | if $mode=="paired" then .requests[1].arrival_ms=0 | .requests[3].arrival_ms=2000 else . end
  ' bench/schedules/two-caller-example.schedule.json > "$out/$s.json"
  curl -fsS "$GATEWAY_URL/v1/metrics" > "$out/$s-before.prom"
  go run ./cmd/eval run -schedule "$out/$s.json" -target "$GATEWAY_URL" \
    -out "$out/$s" -policy prefix_affinity
  curl -fsS "$GATEWAY_URL/v1/metrics" > "$out/$s-after.prom"
done
```

Compare the before/after differences summed across backends with
`results.jsonl` plus `warmup_results` in `manifest.json`. Convert engine
milliseconds to seconds. Check for other traffic and allow the last handler
to finalize before concluding a scrape missed a sample.

## Dec 31, 2026. Two Qwen replicas on one RTX 3060

Two copies of the GLM baseline exceed 6 GiB. To test gateway placement
without changing engines, we loaded the smaller
[Qwen2.5-1.5B-Instruct Q4_K_M](https://huggingface.co/Qwen/Qwen2.5-1.5B-Instruct-GGUF/blob/91cad51170dc346986eccefdc2dd33a9da36ead9/qwen2.5-1.5b-instruct-q4_k_m.gguf)
in two independent `llama.cpp` processes. The model SHA-256 was
`6a1a2eb6d15622bf3c96857206351ba97e1af16c30d7a74ee38970e434e9407e`.

With another application using 1,839 MiB, the laptop had 3,975 MiB free
before startup. Each server offloaded 29/29 layers and used 1,190 MiB
at readiness, including a 56 MiB KV buffer. The lowest free memory sampled
every 250 ms was 1,580 MiB. The two queues and KV caches were independent,
but the servers shared GPU compute and memory bandwidth.

The [two-caller fixture](../bench/schedules/two-caller-example.schedule.json)
used a single test key. The warmup went to A. The four measured requests
alternated B, A, B, A and all returned HTTP 200. Three hit their output cap.
Next, all three [prefix requests](../bench/schedules/2026-12-31-prefix-cache.schedule.json)
went to A and finished with `stop`. The first slot was already warm.

| Request | Evaluated | Cached | Postgres prompt tokens | First text |
| --- | ---: | ---: | ---: | ---: |
| Warehouse, bin 12 | 659 | 24 | 683 | 113 ms |
| Warehouse, bin 35 | 8 | 675 | 683 | 23 ms |
| Weather control | 660 | 24 | 684 | 112 ms |

The control also preferred A but reused only 24 tokens. The gateway counted
three preferences and five fallbacks including warmup. Both runs peaked at
one active client request, so GPU contention and sustained capacity remain
untested. Compare overlapping requests against one server with two slots
before drawing conclusions about throughput.

### Reproduce the Qwen check

Start from [two-backend Compose](../deploy/docker-compose.two-backends.yml)
with a temporary override. Mount the same GGUF on both services via
`LLMGATE_MODEL_PATH`, grant **both** services `gpus: all` and replace both
commands with the following arguments on the pinned `b11681` image.

```text
--model /models/model.gguf --alias qwen2.5-1.5b-instruct --host 0.0.0.0 --port 8080
--ctx-size 2048 --parallel 1 --threads 3 --device CUDA0 --n-gpu-layers all
--cache-prompt --cache-ram 0 --cache-reuse 0 -lv 4
```

Set `GATEWAY_BACKENDS` to
`[{"name":"a","url":"http://backend-gpu:8080"},{"name":"b","url":"http://backend-cpu:8080"}]`
and `GATEWAY_ROUTING_POLICY=prefix_affinity`. Use fresh Postgres and Redis,
one gateway slot per server, a 1s health interval and one success to recover.
Export `LLMGATE_API_KEY` for a test key (60 RPM, 100,000 tokens/day) and
`GATEWAY_URL` for the loopback gateway. Change only the model field in local
copies of the frozen inputs. Run from the repository root with a fresh output path.

```sh
out=bench/results/2026-12-31-qwen-experiment/replay
mkdir -p "$out"
for s in two-caller-example 2026-12-31-prefix-cache; do
  jq '(.warmup[],.requests[]) |= (.payload.model="qwen2.5-1.5b-instruct")' \
    "bench/schedules/$s.schedule.json" > "$out/$s.json"
  go run ./cmd/eval run -schedule "$out/$s.json" -target "$GATEWAY_URL" \
    -out "$out/$s" -policy prefix_affinity
done
```

## Dec 31, 2026. Prefix reuse on a single GLM backend

Start a fresh pinned `b11681` GLM-Edge-4B-Chat Q6_K backend with the Compose
model alias, 20 GPU layers, six threads, a 2,048-token context and one slot.
Set `--cache-prompt --cache-ram 0 --cache-reuse 0`. Point `BACKEND_URL` at
its loopback endpoint. Run the [three requests](../bench/schedules/2026-12-31-prefix-cache.schedule.json)
without a warmup or a gateway key.

```sh
env -u LLMGATE_API_KEY go run ./cmd/eval run \
  -schedule bench/schedules/2026-12-31-prefix-cache.schedule.json \
  -target "$BACKEND_URL" -max-workers 1 \
  -out bench/results/2026-12-31-prefix-cache-experiment
```

| Prompt | Evaluated | Cached | Reported prompt tokens | First text |
| --- | ---: | ---: | ---: | ---: |
| Warehouse, bin 12 | 659 | 0 | 659 | 605 ms |
| Warehouse, bin 35 | 5 | 654 | 659 | 118 ms |
| Weather control | 709 | 2 | 711 | 605 ms |

The second question changed just the bin number. The server reported all
659 prompt tokens for accounting even though it only evaluated five.
This single run does not establish behavior after restart or eviction.

## Dec 31, 2026. Admission and routing under load

The capacity experiment
compares the same eight-slot llama.cpp b11681 backend before and after the
gateway change. Each run used a fresh temporary Postgres and Redis, one
gateway key (600 requests/minute, 100,000 tokens/day), two workload labels,
one excluded warmup, no prompt caching and new client connections.
The two labels share a key, so these runs cannot establish per-key fairness.
The initial 13 runs included simultaneous bursts. Three of the four
original prompts routinely hit the output cap. The short-answer schedules
ask for one sentence on developer requests so completion can be scored.

| Run directory | On time | Queue full | No backend | Median first text |
| --- | ---: | ---: | ---: | ---: |
| hold4-8 | 91/96 | 0 | 5 | 101 ms |
| hold4_probe | 96/96 | 0 | 0 | 89 ms |
| hold4_after | 96/96 | 0 | 0 | 84 ms |
| short-sweep-8 | 137/176 | 29 | 1 | 309 ms |
| short-sweep_probe | 145/176 | 24 | 5 | 216 ms |
| short-sweep_after | 136/176 | 31 | 0 | 448 ms |

First text uses scheduled arrival to first nonempty content for streamed
responses. On-time replies require a natural stop and both caller deadlines.
The hold sent four requests/s for 24 seconds. The sweep sent 2, 4, 6, 8 and
2 requests/s for eight seconds each. After the change, 15 of 16 requests in
the recovery interval finished on time. The overall sweep missed the 90%
target. The results do not establish sustained capacity or a latency win.

Original runs used e6c2e68. The diagnostic replays used f6d9ebd with temporary
connection tracing in the prompt counter. All five sweep failures occurred
during template rendering on reused connections (three EOFs and two closed
idle connections). The fixed runs used 4d2b457. No generation was replayed.
The regression tests exercise connection loss and selection across differently
sized queues. The GPU runs use one backend and cannot measure routing gains.

### Reproduce the eight-slot runs

Use llama.cpp b11681 with GLM-Edge-4B-Chat Q6_K on an RTX 3060 Laptop GPU.
The server used `--alias glm-edge-4b-chat --ctx-size 2048 --parallel 8 --threads 6
--device CUDA0 --n-gpu-layers all --no-cache-prompt --verbosity 4`. Set the gateway to
eight slots with four waiters and a five-second wait limit. Set BACKEND to
the local backend base URL and export LLMGATE_API_KEY for the gateway.
Use a fresh output directory for each comparison. Keep tracing disabled.

```sh
name=hold4 # or short-sweep
out=bench/results/$(date +%F-%H%M%S)-replay-$name
go run ./cmd/eval project -schedule "bench/schedules/2026-12-31-$name.schedule.json" -out "$out/projection.json"
go run ./cmd/eval run -schedule "bench/schedules/2026-12-31-$name.schedule.json" \
  -target http://127.0.0.1:19836 -max-workers 16 -out "$out" \
  -metrics-url http://127.0.0.1:19836/v1/metrics \
  -slots-url "$BACKEND/slots" -evidence-interval 200ms
go run ./cmd/eval score \
  -projection "$out/projection.json" \
  -manifest "$out/manifest.json" -results "$out/results.jsonl"
```

The scorer checks client results only. Inspect evidence.jsonl separately
for queue depth and slot occupancy. With 2,048 total context tokens, eight
slots leave 256 tokens each. Larger prompts need a different memory budget.

The single-request GPU experiment measured the backend directly. Its microbatch and KV cache variants
were separate experiments. Deployment settings stayed unchanged.

Two gateway runs used one slot and arrivals four seconds apart. Median first text from scheduled arrival was 36.2 ms
before and 34.4 ms after. All four streams finished in each run, three at
the length cap. This small check cannot establish a speedup.

The October reproduction commands below extract historical Compose settings
from commit `bb658b3`. They require a checkout with that commit in its history.

## Oct 29, 2026 — Queued backend-death reproduction

Disposable test topology reusing `llmgate-learning-backend-1` as `reused-gpu` alongside a CPU `llama.cpp` server. Test probes used `200ms` intervals, `1` success/failure, `500ms` timeout, `20s` queue acquisition, and `120s` JSON/header deadlines.

```sh
git show bb658b3:bench/results/2026-10-29-queued-kill-after-fix.json | python3 -c 'import json, sys; print(json.load(sys.stdin)["compose_override"])' > /tmp/llmgate-kill-check.override.yml
PYTHONDONTWRITEBYTECODE=1 python3 bench/queued_failover_check.py \
  --project llmgate-kill-check --env-file deploy/.env.two-backends \
  -f deploy/docker-compose.two-backends.yml \
  -f /tmp/llmgate-kill-check.override.yml \
  --output /tmp/llmgate-queued-kill.json
```

## Oct 29, 2026 — Two-client & sequential mixed GPU/CPU checks

Sequential run completed 10 measured SSE streams per backend (plus 1 warm-up per backend and 2 JSON checks) with `GLM-Edge-4B-Chat Q6_K` (`b11681`, `2048`-token context, `1` parallel slot; GPU 6 threads, 41 layers on RTX 3060 / 3,692 MiB; CPU 2 threads).

| Sequential run through gateway | GPU backend | CPU backend |
| --- | ---: | ---: |
| Successful measured streams | 10/10 | 10/10 |
| Median client first-content latency | 32.13 ms | 128.34 ms |
| Median time through `[DONE]` | 561.65 ms | 3558.68 ms |
| Median backend decode speed | 58.39 tokens/s | 9.02 tokens/s |

Note: A preliminary two-client trial reported two failures and two quota-admission warnings (exact failed dependency undetermined; wrapper discarded nonzero output before it was fixed).

Reproduce concurrent or sequential runs against the isolated `llmgate-mixed-check` / `llmgate-concurrent-check` Compose topology:

```sh
git show bb658b3:bench/results/2026-10-29-mixed-gpu-cpu.metadata.json | python3 -c 'import json, sys; print(json.load(sys.stdin)["compose_override"])' > /tmp/llmgate-mixed-check.override.yml
docker compose -p llmgate-mixed-check --env-file deploy/.env.two-backends \
  -f deploy/docker-compose.two-backends.yml \
  -f /tmp/llmgate-mixed-check.override.yml up -d postgres redis
docker network connect --alias reused-gpu llmgate-mixed-check_default llmgate-learning-backend-1
docker compose -p llmgate-mixed-check --env-file deploy/.env.two-backends \
  -f deploy/docker-compose.two-backends.yml \
  -f /tmp/llmgate-mixed-check.override.yml up --build -d --wait --wait-timeout 240

python3 bench/single_stream.py --gateway-only \
  --gateway-url http://127.0.0.1:18092 --concurrency 2 \
  --requests-per-path 20 --warmups-per-path 2 --max-tokens 32 --timeout 120 \
  > /tmp/llmgate-concurrent-results.json
```

Detach the reused GPU container (`docker network disconnect`) before running `down`. Do not attach a test gateway to the learning network directly; both projects define services named `postgres` and `redis`.

## Oct 25, 2026 — Fault, durability, and pre-durable baselines

**Final fault & durability checks**: 14 deployed checks passed (JSON/SSE, decoding/prefill disconnects, per-key rates, Redis/Postgres outages, killed GPU mid-stream, gateway SIGKILL recovery, graceful/forced shutdown with 3 active requests, forced shutdown during Postgres outage, never-responding/idle backends, active admin revocation). One 867-token uncached prefill released in ~0.394 s; a killed gateway recovered as `recovered = true` after ~23.73 s lease expiry; forced shutdown saved all 3 canceled rows in 3.275 s (18.306 s with frozen Postgres). Separate tmpfs ENOSPC check (4 MiB tmpfs, 3 MiB filler) persisted 61 admissions before refusing writes and replayed all 61 after restart.

**Authenticated baseline before durable admission (superseded)**: 50/50 streams per path, median first-content latency `18.50 ms` direct vs `27.73 ms` gateway (`+9.22 ms`), median total `1.745 s` vs `1.751 s`, decode `56.75` vs `56.84` tok/s. Predates synchronous Postgres admission and Redis AOF-always handoff.

## Oct 16, 2026 — Local CPU vs GPU feasibility check

Official `llama.cpp` `b11681` CUDA 12.8 binary, `GLM-Edge-4B-Chat Q6_K`, 6 threads, `2048` context, `1` slot, 5 sequential direct requests per mode (1 excluded warm-up).

| Measurement | CPU | CUDA on RTX 3060 |
| --- | ---: | ---: |
| Successful measured streams | 5/5 | 5/5 |
| Median first-token latency | 74.60 ms | 23.79 ms |
| Median total response time | 7.019 s | 1.935 s |
| Median backend decode speed | 13.82 tokens/s | 51.27 tokens/s |

GPU process used `3,692 MiB` VRAM (`3,244.16 MiB` model buffer, `240 MiB` KV cache, `74.01 MiB` compute buffer).

## Oct 14, 2026 — Early CPU baselines (GLM & Qwen)

**GLM (CPU, `b11580`, no auth):** 50/50 streams per path, median first-token `77.55 ms` direct vs `77.89 ms` gateway, median total `7.186 s` vs `7.195 s`, decode `13.23` vs `13.20` tok/s.

**Qwen (CPU, `Qwen2.5-1.5B-Instruct-GGUF:Q4_K_M`, no auth):** 50/50 streams per path, median first-token `27.84 ms` direct vs `28.48 ms` gateway, median total `1.754 s` vs `1.757 s`, decode `39.99` vs `39.91` tok/s.

## Reproducing single-stream comparisons

```sh
DIRECT_URL="http://$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' llmgate-learning-backend-1):8080"
python3 bench/single_stream.py \
  --model glm-edge-4b-chat \
  --direct-url "$DIRECT_URL" \
  --gateway-url http://127.0.0.1:8080 \
  --requests-per-path 50 > /tmp/llmgate-final-baseline.json
```

`bench/single_stream.py` uses Python stdlib only and measures client-observed `ttft_ms` (first nonempty `delta.content`) through `[DONE]`. Existing Python scripts under `bench/` remain unchanged for historical reproduction; new open-loop evaluations use `cmd/eval` (see [README.md](../README.md#eval-and-tests)).
