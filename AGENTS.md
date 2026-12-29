# llmgate

I’m building `llmgate`, an OpenAI-compatible LLM gateway in Go for `llama.cpp`, to learn inference backend engineering.

Follow [docs/SPEC.md](docs/SPEC.md) as the source of truth and [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for current design and active decisions. Read and apply the `go-conventions` skill for all Go work. Also use the `learn-by-building` skill throughout.

## Workflow and code

- Before each milestone, explain the main tradeoff. I’ll decide which parts to code myself and which to delegate.
- Follow the current phase in [docs/SPEC.md](docs/SPEC.md). Do not implement later phases early or expand scope without agreement.
- Challenge mistaken designs with a concrete failure or tradeoff, and ask when an unresolved choice materially changes behavior, architecture, or scope.
- Do not commit or push unless explicitly requested. When a push is requested, push to `main` unless instructed otherwise.
- Keep one clear construction path with explicit dependencies and limits; update callers and tests instead of keeping obsolete constructors.
- Keep handler layers only when they own distinct behavior, and write comments that show how requests move through the system.
- Keep reusable errors in each package's `error.go`; HTTP handlers use `api.WriteError` for the shared response format.

## Evaluation harness

- Use `cmd/eval` and `internal/eval` for all new open-loop evaluations and offline scoring (`project`, `run`, `score`). Keep `internal/eval` pure Go stdlib with zero imports from gateway packages, and keep `Dockerfile` building only `./cmd/gateway`.
- Default smoke and development eval checks to [bench/schedules/two-caller-example.schedule.json](bench/schedules/two-caller-example.schedule.json). Keep ad-hoc experiment outputs separate from frozen baseline runs, and expand to larger or sustained workloads only when requested.
- Store frozen schedules and body-free projections under `bench/schedules/`, and dated run outputs (`manifest.json`, `results.jsonl`) under `bench/results/`. Never commit API keys, credentials, or secret-bearing outputs.
- Keep existing Python scripts under `bench/` unchanged for historical reproduction; do not add new eval runner logic to them.
- Keep versioned schema and scorer contracts aligned across `internal/eval`, [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), and [README.md](README.md). Client-only runs cannot certify backend queue-depth, slot, or recovery criteria.

## Documentation rules

Keep all project documentation up to date in the same change. Update affected sections of `README.md`, `docs/SPEC.md`, `docs/ARCHITECTURE.md`, `docs/CONTEXT.md`, `docs/BENCHMARKS.md`, and `docs/EXPERIMENTS.md` together.

- Keep [README.md](README.md) concise: status line, compact HLD Mermaid map, quick start, `cmd/eval` and test commands, and doc links. Put the config reference table in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#6-configuration).
- Keep docs binary and simple: state **current** behavior directly and label unbuilt work **Planned (Phase N)**. Replace outdated defaults and prose instead of layering old and new together; move dated/historical runs to [docs/EXPERIMENTS.md](docs/EXPERIMENTS.md).
- Keep [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) strictly top-down: high-level overview, package layout, state and trust boundaries, request/component deep dives in execution order, key design decisions, configuration reference, and planned work last. Update existing sections instead of appending chronological phase dumps.
- Keep Mermaid diagrams clean: use `flowchart` with `subgraph` grouping where it clarifies boundaries, quote labels containing parentheses or brackets, and avoid HTML tags. Distinguish background, miss, or cancellation paths with dashed arrows. Do not link current docs to archived files under `diagrams/` or `docs/images/`.
- Keep docs and code structurally aligned: sync package tables against `cmd/` and `internal/`, config defaults against `cmd/gateway/config*.go`, endpoint/status claims against handlers, and glossary terms in [docs/CONTEXT.md](docs/CONTEXT.md). Validate relative links, heading anchors, commands, and defaults before finishing; report checks that could not run.
