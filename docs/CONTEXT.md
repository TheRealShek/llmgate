# Inference gateway

Clients share one or more local `llama.cpp` backends through `llmgate`. The gateway decides who can send traffic, which backend handles each request, how long it may wait, and how usage is accounted for when work is interrupted.

## Language

**Backend** is a named `llama.cpp` inference server with a distinct normalized URL (1 to 16 configured via `GATEWAY_UPSTREAM_URL` or `GATEWAY_BACKENDS`).

**Slot** is one local concurrency unit representing an active chat request (including prompt preparation) inside a gateway process. `GATEWAY_BACKEND_SLOTS` should match the backend's `--parallel` setting.

**Prefill** is processing the prompt tokens before the first output token is generated. Uncached long prompts stall the GPU during prefill.

**Decode** is generating output tokens one at a time after prefill finishes.

**KV cache** stores computed attention keys and values for processed prompt tokens so repeated prefixes do not have to be re-prefilled.

**Prefix affinity** *(Planned, Phase 4)* routes requests sharing a prompt prefix to the backend most likely to still hold its KV cache.

**TTFT (time to first token)** measures latency from request start to first streamed response token. Client scripts (`bench/single_stream.py`) stop at the first nonempty `delta.content`; the gateway's internal TTFT metric stops at the first complete nonterminal SSE data event (which may be role-only).

**TPOT (time per output token)** is the elapsed decode time between consecutive output tokens.

**Open-loop evaluation** sends requests on a fixed schedule regardless of whether earlier replies slowed down or failed, exposing queue buildup instead of self-throttling like fixed-concurrency clients do.

**Schedule and projection** are the frozen `cmd/eval` input files under `bench/schedules/`. A schedule holds request bodies, arrival offsets, and deadlines; its projection strips bodies and hashes the schedule bytes (`schedule_sha256`) for safe offline re-scoring.

**Bounded admission** limits how many active requests and waiters can enter a backend. Local FIFO queues hold waiters up to `GATEWAY_BACKEND_QUEUE_CAPACITY` and `GATEWAY_BACKEND_QUEUE_TIMEOUT` before failing with `503`.

**Durable admission** persists a request's ownership record in Redis (`AOF always`, `noeviction`, `WAITAOF`) before inference starts, so a gateway crash recovers interrupted work with unknown counts rather than silently losing it.

**Lease** is the ownership lifetime (`GATEWAY_ACCOUNTING_LEASE_TIMEOUT`) during which a gateway owns an admitted request. The live owner retries known finals. An attempt that exits without a final, or loses its lease with a blank slot, is recovered as interrupted (`recovered = true`).

**Token bucket** is the Redis-backed per-key request-rate limit (`requests-per-min`). Rejected or canceled requests still consume their rate-limit credit.

**Daily quota** is the per-key input + output token allowance tracked in Redis with optional grace percentage (`GATEWAY_QUOTA_GRACE_PERCENT`). An admission canceled before generation refunds the reservation. Interrupted generations retain their reserved allowance when exact usage is unknown.

**Circuit breaker** is local per-backend failure tracking driven by real generation outcomes (not `/health` probes). After `GATEWAY_BACKEND_CIRCUIT_FAILURES` consecutive eligible failures, the circuit opens and blocks chat until a single cooldown trial succeeds.

**Response commitment** is the point where status headers or streamed body bytes have started leaving for the client. After commitment, a failed stream cannot retry on another backend and must terminate with an error event or aborted connection.

**Graceful drain** stops accepting new requests on shutdown and waits up to `GATEWAY_SHUTDOWN_TIMEOUT` for active requests to finish before forcing cancellation and running the bounded cleanup window (`GATEWAY_SHUTDOWN_CLEANUP_TIMEOUT`).

**Body-free scoring** evaluates saved `manifest.json` and `results.jsonl` artifacts offline (`cmd/eval score`) with zero network or model calls, separating artifact integrity, generator validity, and acceptance verdicts.
