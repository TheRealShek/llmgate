# llmgate

An OpenAI-compatible Go gateway for `llama.cpp`. It bounds waiting, enforces per-key request and token limits, and records best-effort usage per request.

**Phase 2 is complete for the tested local setup.** [Repeated GPU and mixed-backend runs](docs/BENCHMARKS.md#phase-2-overload-and-recovery) measured overload, failover and recovery. The next step is verifying prefix caching on one backend.

> **Not production-ready.** Single-host, private deployment.

## Request visualizer

Run the [visualizer](visualizer/) locally with Bun 1.4.5 or newer. From the repository root run
`cd visualizer && bun ci && bun run dev`, then open [the local app](http://127.0.0.1:5173).
Simulation works offline after installation. Press Play or choose a step to inspect a retry,
quota denial or cached API key. Run `bun test` and `bun run build` in the same directory.

Use **Repeat manual** to compare a predicted prefix match with the engine report.
**Busy favorite** and **Worth waiting** both queue on A. Inspect Router to
see why the shadow comparison recommends idle B for a small advantage and
waiting on A for a large one. Inspect A for predicted and actual prefill time.
**Queue fallback** shows
B winning when A already has a waiter. These are illustrative replays. Click
Router for the selection rule, Queue for the estimated and actual wait, and
a server for predicted and reported reuse. Scrub backward to see what was
known at selection.

For **Live**, generate a separate trace token with `openssl rand -hex 32`. Set
`GATEWAY_TRACE_TOKEN` in your private `deploy/.env` before the Compose quick start below.
Keep the gateway on loopback port 8080. Enter that token, a gateway API key and the served
model in Live. Send a prompt, then replay the captured steps without another model call.
Live requests spend real quota. The development server proxies both endpoints locally.
For live prefix predictions, use `GATEWAY_ROUTING_POLICY=prefix_affinity`
and a single slot per backend. Repeat a long text prompt with the same model
and API key, changing only the question after the first 512 user bytes.
Credentials and the latest trace stay in page memory. Remove the token and recreate the
gateway to turn off [trace subscriptions](docs/ARCHITECTURE.md#local-request-tracing).

## Known limitations

- **Best-effort usage logging:** Usage rows are written directly to Postgres after inference with a unique `request_id` per attempt (`:attempt-2` for retries). If the gateway crashes mid-request or Postgres is unavailable, usage rows can be lost and there is no replay or recovery queue.
- **No leases or crash recovery:** There are no Redis ownership leases, AOF disk-fsync admission guards, or background retention sweeps. Daily token reservations live in Redis (`reserve`/`settle`); uncertain outcomes keep the reserved allowance charged.
- **No admin HTTP API or instant revocation:** API keys are created with the `llmgate key-create` CLI. Revoking a key in Postgres takes effect after the auth cache TTL expires rather than canceling in-flight requests.

See [Architecture](docs/ARCHITECTURE.md) for the request flow, backend routing and configuration.

## Quick start

Requires Docker Engine, Compose 2.30+, Buildx, NVIDIA Container Toolkit, and the **GLM-Edge-4B-Chat Q6_K** GGUF on disk (normally `~/.cache/llmgate/models/glm-edge-4b-chat/ggml-model-Q6_K.gguf`).

```sh
cp deploy/.env.example deploy/.env && chmod 600 deploy/.env
# Set POSTGRES_PASSWORD and LLMGATE_MODEL_PATH in deploy/.env

docker compose --env-file deploy/.env -f deploy/docker-compose.yml config --quiet
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up --build -d --wait
```

Create a key and stream a test reply:

```sh
KEY_JSON="$(docker compose --env-file deploy/.env -f deploy/docker-compose.yml exec -T gateway \
  llmgate key-create -name compose-test -requests-per-min 60 -tokens-per-day 100000)"
export API_KEY="$(printf '%s' "$KEY_JSON" | python3 -c 'import json,sys; print(json.load(sys.stdin)["api_key"])')"
unset KEY_JSON

curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"glm-edge-4b-chat","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

Stop without removing Postgres/Redis volumes: `docker compose --env-file deploy/.env -f deploy/docker-compose.yml down`.
When upgrading, compare your overrides with the [configuration reference](docs/ARCHITECTURE.md#6-configuration). Removed settings are ignored. `GATEWAY_QUOTA_REDIS_TIMEOUT` now covers request credits and daily quotas.

## Eval and tests

Commit frozen schedules and Markdown summaries. Keep generated files in
`bench/results/`, which Git ignores. Back up any local runs you need before
cleaning ignored files. See [benchmarks](docs/BENCHMARKS.md) for verified
results and [experiments](docs/EXPERIMENTS.md) for exploratory runs.

Default smoke schedule: [two-caller-example.schedule.json](bench/schedules/two-caller-example.schedule.json). Client-only runs report `insufficient_evidence` until backend queue/slot/recovery evidence is captured alongside.

```sh
# Open-loop eval: project -> run -> score (pure stdlib, offline scoring)
schedule=bench/schedules/two-caller-example.schedule.json
out=bench/results/$(date +%F-%H%M%S)-example
go run ./cmd/eval project -schedule "$schedule" -out "$out/projection.json"
LLMGATE_API_KEY="$API_KEY" go run ./cmd/eval run -schedule "$schedule" -target http://127.0.0.1:8080 -out "$out" -max-workers 8 -connection-policy new_connection
go run ./cmd/eval score -projection "$out/projection.json" -manifest "$out/manifest.json" -results "$out/results.jsonl"

# Per-request latency diagnosis (single-request/low-rate only; trace subscribe/drain adds overhead)
diag=bench/results/$(date +%F-%H%M%S)-diag
GATEWAY_TRACE_TOKEN="$TRACE_TOKEN" LLMGATE_API_KEY="$API_KEY" \
  go run ./cmd/eval run -schedule "$schedule" -target http://127.0.0.1:8080 \
  -out "$diag" -max-workers 1 -trace
go run ./cmd/eval analyze -run-dir "$diag" -request-id "$REQ_ID"

# Go tests (set LLMGATE_TEST_DATABASE_URL / LLMGATE_TEST_REDIS_URL for integration tests)
go test ./... && go test -race ./... && go vet ./...
```

## Documentation

| Document | Purpose |
| --- | --- |
| [docs/SPEC.md](docs/SPEC.md) | Workload, service contract, acceptance criteria, six-phase roadmap |
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | Top-down design, package layout, request flow, decisions, config reference |
| [docs/CONTEXT.md](docs/CONTEXT.md) | Inference gateway glossary |
| [docs/BENCHMARKS.md](docs/BENCHMARKS.md) | Current verified baselines and key takeaways |
| [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md) | Dated historical run logs and reproduction commands |
