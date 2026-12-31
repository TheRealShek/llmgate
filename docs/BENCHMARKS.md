# Benchmarks

Historical single-slot baselines for `llmgate` running **GLM-Edge-4B-Chat Q6_K** on CUDA (`llama.cpp` `b11681`, RTX 3060 Laptop GPU, 6 GiB VRAM, `2048`-token context, `1` parallel slot). Dated historical runs, early CPU baselines, and full reproduction scripts live in [EXPERIMENTS.md](EXPERIMENTS.md).

Frozen schedules live in [bench/schedules](../bench/schedules/). Raw outputs stay local in `bench/results/`.

## Phase 2 overload and recovery

On Dec 31, 2026, the GPU delivered **2 on-time replies/s** in both 24-second
holds. At 8 arrivals/s the queue filled, rejected excess work and drained when
traffic returned to 1/s. The nine runs
support the local Phase 2 safety checks. These short windows do not establish
maximum sustained capacity or a latency guarantee during failures.

### Capacity and overload

The initial [two-caller example](../bench/schedules/two-caller-example.schedule.json)
completed one request naturally. Three ended at the output cap. For the
[holds](../bench/schedules/2026-12-31-phase2-hold.schedule.json) and
[sweeps](../bench/schedules/2026-12-31-phase2-sweep.schedule.json) both callers
asked for one short sentence. Developer requests made up 75% of arrivals
(39 to 42 formatted tokens, cap 128). Assistant requests shared a manual
excerpt (630 to 633 tokens, cap 256). Each key had 1,200 requests/minute and
5 million tokens/day. First-text and completion deadlines were 1s and 5s for
developers, 2s and 8s for assistants.

| GPU workload | On time, run 1 | On time, run 2 | Queue full, runs 1 / 2 |
| --- | ---: | ---: | ---: |
| Separate hold at 2/s for 24s | 48/48 | 48/48 | 0 / 0 |
| Sweep at 1/s for 12s | 12/12 | 12/12 | 0 / 0 |
| Increase to 2/s for 12s | 24/24 | 24/24 | 0 / 0 |
| Overload at 8/s for 8s | 10/64 | 10/64 | 38 / 37 |
| Recovery at 1/s for 16s | 15/16 | 15/16 | 0 / 1 |

P99 time to first text in the holds was 321 and 318 ms. Both sweeps scored
61/116 on time, below the 90% per-caller target. Each had 17 late replies
and 38 queue rejections. All 76 rejections returned `Retry-After: 1` within
1.53 ms of client start. Sampled queue depth peaked at four. The first
empty queue sample after the rate dropped came 1.40s and 1.00s later.
Both runs sampled idle engine slots during recovery.

### Failure and recovery

The [mixed CPU/GPU schedule](../bench/schedules/2026-12-31-phase2-fault.schedule.json)
sent 48 requests in 24s. Two bursts began with six arrivals 50ms apart,
including one buffered JSON request each. The rest streamed. Relative to
the start of measured sampling, the test killed the CPU container at 0.85s,
started it at 3s, paused it at 12.85s and unpaused it at 17.5s.
The GPU stayed online.

| Run | CPU batch / microbatch | On time | GPU alternates completed | Interrupted streams | Queue full |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | Engine defaults | 32/48 | 5 | 2 | 0 |
| 2 | Engine defaults | 21/48 | 5 | 1 | 7 |
| 3 | 64 / 64 | 41/48 | 3 | 2 | 0 |
| 4 | 64 / 64 | 39/48 | 3 | 2 | 0 |

Run 2 had a slow cancellation. The gateway drained, but the CPU circuit
reopened and one engine slot remained busy. The engine log
shows 26.71s between cancellation and release. A later check found zero busy
slots. Runs 3 and 4 used smaller CPU batches with the same frozen schedule.
The CPU circuit opened and closed twice per run.
The second opening preceded the pause, so the pause alone cannot explain it.
Both engines drained by the post-run check. Two repeats cannot isolate a
batch-size effect. Deployment defaults stayed unchanged.

All fault runs missed at least one caller's 90% target. Across the four runs,
all 16 alternate requests finished naturally on the GPU. Each of the seven
interrupted HTTP 200 streams had a terminal error, no final `[DONE]` and only
one recorded attempt. In runs 3 and 4, `req-015` had already delivered three
content events. In run 3, the client observed a complete `req-005` while
Postgres recorded the alternate as canceled. The client stops reading at
`[DONE]` and the gateway checks cancellation when finalizing usage. The saved
evidence cannot establish the exact ordering. Client scoring uses what arrived.

### Reproduction and evidence

Use the local gateway built from this checkout and the same pinned llama.cpp
image as the [December experiments](EXPERIMENTS.md#dec-31-2026-admission-and-routing-under-load)
(`sha256:53bec65a6120e8ab8cb76af725c3b05a7f098b5308c96e5d9f8dad98f1f1f639`).
Use GLM-Edge-4B-Chat Q6_K, alias `glm-edge-4b-chat`, with
`--ctx-size 2304 --parallel 2 --threads 6 --no-cache-prompt` (effective
1,280 tokens/slot). Use `--device CUDA0 --n-gpu-layers all` for gpu and
`--device none --n-gpu-layers 0` for cpu. For runs 3 and 4 also set
`--batch-size 64 --ubatch-size 64` on cpu. Restart the gateway between pairs.

Configure two slots, four waiters and a 5s queue timeout per backend. Use
200ms health intervals, one success or failure, 500ms readiness timeout,
one failure to open the circuit, 2s cooldown, 2s counting timeout and 3s
stream idle and upstream header timeouts. Use gpu alone for capacity, then
cpu followed by gpu for faults. Set LG_KEYS privately to a JSON object mapping
developer and assistant to distinct API keys. Keep credentials outside files
in the checkout. For faults use `-evidence-backends gpu,cpu` and append the CPU slots URL after a comma.

```sh
name=2026-12-31-phase2-sweep
out=bench/results/$(date +%F-%H%M%S)-sweep-replay
go run ./cmd/eval project -schedule "bench/schedules/$name.schedule.json" -out "$out/projection.json"
go run ./cmd/eval run -schedule "bench/schedules/$name.schedule.json" \
  -target http://127.0.0.1:19840 -caller-keys-env LG_KEYS -max-workers 24 \
  -metrics-url http://127.0.0.1:19840/v1/metrics -evidence-backends gpu \
  -slots-url http://127.0.0.1:19843/slots -evidence-interval 100ms -out "$out"
go run ./cmd/eval score -projection "$out/projection.json" \
  -manifest "$out/manifest.json" -results "$out/results.jsonl"
```

All nine runs passed integrity and generator checks. Offline scoring uses only
client results and reports `insufficient_evidence` for the holds. The safety
checks also used sampled queue depths, engine slot occupancy, post-run
snapshots, gateway events and Postgres usage rows matched by request ID.
Sampling can miss short spikes. The [retry integration tests](../internal/gateway/retry_integration_test.go)
also exercise the commitment boundary directly.

## Prefix routing smoke test (Dec 31, 2026)

This experiment used an isolated authenticated gateway with `prefix_affinity`,
Redis, Postgres and two CPU replicas of pinned `b11681` (three threads and one
slot each). The Compose names remained `backend-gpu` and `backend-cpu`.
Neither used CUDA. The [two-caller fixture](../bench/schedules/two-caller-example.schedule.json)
had two client timeouts and two queue timeouts. It did not establish capacity.

Next, we sent the three [prefix payloads](../bench/schedules/2026-12-31-prefix-cache.schedule.json)
sequentially through the gateway, waiting for each stream to finish. All
three returned 200 on `backend-gpu`. Its slot was already warm from the fixture.

| Request | Evaluated | Cached | Postgres prompt tokens |
| --- | ---: | ---: | ---: |
| Warehouse, bin 12 | 657 | 2 | 659 |
| Warehouse, bin 35 | 5 | 654 | 659 |
| Unrelated control | 709 | 2 | 711 |

The three selections counted as preferred. The four short requests and
one warmup counted as fallbacks. The control shows why a preferred route
alone cannot confirm reuse. This is a functional check, not a comparison
against least-loaded routing.

## Queued backend-death check (Phase 2, Oct 29, 2026)

Killed a disposable CPU `llama.cpp` process with JSON and SSE requests queued behind an active stream. Both queued requests migrated to the healthy GPU backend; the committed CPU stream ended with a terminal error and no `[DONE]`. With the GPU disconnected from the test network, a second CPU kill returned `503` for queued work.

- **What it fixed:** Releasing a dead backend's active slot could grant a waiter before `/health` noticed the outage. Prompt-counting transport/read failures and HTTP 5xx now select one alternate backend before quota reservation within the shared two-selection limit.
- **Accounting:** Migrated requests recorded only GPU `:attempt-2` usage rows; interrupted/canceled generation retained allowance when usage was unknown; Redis matched known usage plus retained allowances.

## Two-client mixed GPU/CPU check (Phase 2, Oct 29, 2026)

Completed 20 measured SSE requests with two concurrent clients (after two excluded warm-ups) against one gateway serving a GPU and a CPU backend. All responses reached the 32-token cap and ended with `[DONE]`.

| Observed through one gateway | GPU backend | CPU backend |
| --- | ---: | ---: |
| Completed measured requests | 18 | 2 |
| Median client first-content latency | 36.44 ms | 186.49 ms |
| Median client response time through `[DONE]` | 589.58 ms | 5660.94 ms |

- **Batch window:** `11.323 s` (`1.766` req/s, `56.522` completion tokens/s), `0` rejections/failures.

## Final authenticated single-stream baseline (Phase 1, Oct 25, 2026)

50 sequential alternating streams per path with auth cache, Redis rate limits, prompt counting, daily quotas, durable Redis admission (`AOF always`, `noeviction`, `WAITAOF`), batched Postgres delivery, recovery workers, and Prometheus metrics enabled.

| Measurement | Direct CUDA backend | Authenticated gateway |
| --- | ---: | ---: |
| Successful measured streams | 50/50 | 50/50 |
| Median first-content latency | 18.32 ms | 34.85 ms |
| p95 first-content latency | 18.63 ms | 49.40 ms |
| Median total response time | 1.730 s | 1.743 s |
| Median backend decode speed | 57.24 tokens/s | 57.44 tokens/s |
| Completion tokens per stream | 99 | 99 |

- **Overhead:** `+16.53 ms` median first-content latency over direct inference (prompt counting, Redis admission + disk sync, proxying, and loopback vs bridge-IP transport).

## Key takeaways

1. **Durable accounting and failover work end-to-end.** Single-stream overhead is ~16.5 ms median TTFT, and queued requests cleanly fail over when a backend dies before response commitment.
2. **Short open-loop holds reached 2 on-time replies/s.** See [Phase 2 overload and recovery](#phase-2-overload-and-recovery) for the tested limits.
3. **Router counts assigned requests, not device speed.** The slower CPU stays occupied longer so the GPU naturally takes more traffic, but two concurrent samples cannot establish CPU tail latency.
4. **First-content vs gateway TTFT differ.** Client scripts stop at the first nonempty `delta.content`, whereas the gateway metric stops at the first complete nonterminal SSE event (which may be role-only).
