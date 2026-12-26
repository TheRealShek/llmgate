# llmgate

A team shares a local language model. When a burst of long prompts fills the
GPU, how long should a short chat request wait? If a backend dies after the
first words arrive, can the gateway recover without repeating the answer?

`llmgate` is an OpenAI-compatible Go gateway for llama.cpp. It bounds waiting,
enforces per-key request and token limits, and accounts for interrupted work.
Start with the [serving specification](docs/SPEC.md) for the
workload, failure contract and experiments.

**Phase 2 is in progress.** The [deployed backend-death check](docs/benchmarks.md#queued-backend-death-check-on-october-29-2026)
showed queued requests moving to a healthy backend and an interrupted stream
ending without replay. Sustainable capacity, recovery under sustained load
and the benefit of prefix affinity and KV-aware routing remain unmeasured.

> **Not production-ready.** This is a private, single-host deployment.

## Quick start

Follow the [Compose setup](docs/manual-testing.md#compose-deployment) for the
model, NVIDIA runtime, local credentials, and API-key creation. After preparing
`deploy/.env`, start the stack:

```sh
docker compose --env-file deploy/.env -f deploy/docker-compose.yml up --build -d --wait
```

In a client terminal with `API_KEY` set, stream a response from the documented
backend's `glm-edge-4b-chat` model:

```sh
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer $API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"glm-edge-4b-chat","messages":[{"role":"user","content":"Hello"}],"stream":true}'
```

## Architecture

```mermaid
flowchart LR
    Client["Client (API key)"] --> Pub["Public listener (:8080)"]
    Scraper["Prometheus scraper"] --> Metrics["GET /v1/metrics"]
    Op["Operator (admin token)"] -.->|"loopback only (optional)"| Admin["Admin listener (:8082)"]

    subgraph Gateway["llmgate (single Go process)"]
        Pub --> Flow["Auth, limits, routing, queues, proxy"]
        Metrics
        Admin
        Workers["Health probes + accounting writer"]
    end

    Flow -->|"1 to 16 named targets"| Backends["llama.cpp backends"]
    Flow --> Redis["Redis (limits, quotas, durable queue)"]
    Workers -->|"GET /health"| Backends
    Workers -->|"batch flush + recovery"| Postgres["Postgres (keys, usage)"]
    Workers <-->|"leases + AOF records"| Redis
    Flow -.->|"auth cache miss"| Postgres
    Admin -.-> Postgres
```

Models and chat require an API key. Health, readiness, and metrics are public.
The optional admin listener binds to loopback and requires a separate operator
token. See [architecture](docs/architecture.md) for package boundaries and
request-flow diagrams.

## Documentation

- [Setup, configuration, and testing](docs/manual-testing.md)
- [Architecture, package responsibilities, and code reading order](docs/architecture.md)
- [Design decisions](docs/decisions.md)
- [Benchmarks](docs/benchmarks.md)
- [Six-phase roadmap](docs/SPEC.md#six-phase-roadmap)
