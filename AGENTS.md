# llmgate

I’m learning inference backend engineering by building an OpenAI-compatible Go gateway for `llama.cpp`.

- Follow the current phase in [SPEC](docs/SPEC.md) and the design in [Architecture](docs/ARCHITECTURE.md). Use `go-conventions` and `learn-by-building`.
- Explain the main tradeoff before each milestone. Let me choose what to code. Ask before expanding scope. Commit or push only on request. Default pushes to `main`.
- Add a setting only when a deployment, policy or experiment needs to vary it. Otherwise use a named constant or derive it.
- Keep one construction path with explicit limits. Put reusable errors in each package’s `error.go` and use `api.WriteError` for HTTP errors.
- Use `cmd/eval` and stdlib-only `internal/eval` for evaluations. Keep the gateway image separate and leave historical Python scripts unchanged.
- Start with the [two-caller schedule](bench/schedules/two-caller-example.schedule.json). Ask before larger runs. Commit frozen inputs in `bench/schedules/`. Keep projections and raw outputs local in dated directories under `bench/results/`. Summarize the setup, reproduction steps, results and limitations in `docs/EXPERIMENTS.md` or `docs/BENCHMARKS.md` for verified baselines.
- Update affected docs with the code. Keep diagrams exclusively in `docs/ARCHITECTURE.md` as inline Mermaid. Label planned work by phase. Check links, commands and defaults.
- Keep the [request visualizer](visualizer/) in sync in the same PR whenever gateway behavior changes what a request does or why. Update the safe live trace, offline scenarios, replay and tests together. Distinguish predictions from engine reports and show missing evidence honestly. Never trace prompts, digests, credentials or key IDs.
- Inspect the rendered map before and after visualizer changes. Preserve its fixed gateway outline, two backend lanes, existing wire paths, restrained colors and short labels. Prefer changing an existing node's state at the relevant step. Put explanations in its inspector and chronology in Trace. Avoid permanent panels, extra nodes and crossed wires for detail that fits there. Replay the affected flow and check for clipping and overlap.
