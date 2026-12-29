# Benchmarks

Current verified baselines for `llmgate` running **GLM-Edge-4B-Chat Q6_K** on CUDA (`llama.cpp` `b11681`, RTX 3060 Laptop GPU, 6 GiB VRAM, `2048`-token context, `1` parallel slot). Dated historical runs, early CPU baselines, and full reproduction scripts live in [EXPERIMENTS.md](EXPERIMENTS.md).

Raw machine-readable run artifacts live under `bench/results/`.

## Queued backend-death check (Phase 2, Oct 29, 2026)

Killed a disposable CPU `llama.cpp` process with JSON and SSE requests queued behind an active stream. Both queued requests migrated to the healthy GPU backend; the committed CPU stream ended with a terminal error and no `[DONE]`. With the GPU disconnected from the test network, a second CPU kill returned `503` for queued work.

- **Artifacts:** [after-fix](../bench/results/2026-10-29-queued-kill-after-fix.json) · [before-fix](../bench/results/2026-10-29-queued-kill-before-fix.json)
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
- **Artifacts:** [raw results](../bench/results/2026-10-29-concurrent-gpu-cpu.json) · [metadata](../bench/results/2026-10-29-concurrent-gpu-cpu.metadata.json)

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

- **Artifacts:** [raw results](../bench/results/2026-10-25-durable-accounting-gpu.json) · [metadata](../bench/results/2026-10-25-durable-accounting-gpu.metadata.json) · [14 fault/durability checks](../bench/results/2026-10-25-phase1-final-verification.json)
- **Overhead:** `+16.53 ms` median first-content latency over direct inference (prompt counting, Redis admission + disk sync, proxying, and loopback vs bridge-IP transport).

## Key takeaways

1. **Durable accounting and failover work end-to-end.** Single-stream overhead is ~16.5 ms median TTFT, and queued requests cleanly fail over when a backend dies before response commitment.
2. **Sustainable capacity is still unmeasured.** Fixed-concurrency runs self-throttle as replies slow down. Open-loop capacity, queue depth, and recovery under sustained overload require `cmd/eval` runs with backend metrics captured alongside.
3. **Router counts assigned requests, not device speed.** The slower CPU stays occupied longer so the GPU naturally takes more traffic, but two concurrent samples cannot establish CPU tail latency.
4. **First-content vs gateway TTFT differ.** Client scripts stop at the first nonempty `delta.content`, whereas the gateway metric stops at the first complete nonterminal SSE event (which may be role-only).
