package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/therealshek/llmgate/internal/eval/analyze"
	"github.com/therealshek/llmgate/internal/eval/evidence"
	"github.com/therealshek/llmgate/internal/eval/generate"
	"github.com/therealshek/llmgate/internal/eval/runner"
	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/score"
	"github.com/therealshek/llmgate/internal/eval/tracecapture"
)

// main cancels the active command on shutdown and reports its final error.
func main() {
	// Pass shutdown signals to the running experiment.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := run(ctx, os.Args[1:])

	stop()

	// Keep diagnostics separate from reports on stdout.
	if err != nil {
		fmt.Fprintf(os.Stderr, "eval: %v\n", err)
		os.Exit(1)
	}
}

// run dispatches one evaluation command with its own flags.
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: eval <generate|project|run|score|analyze> [flags]")
	}

	switch args[0] {
	case "generate":
		return runGenerate(args[1:])
	case "project":
		return runProject(args[1:])
	case "run":
		return runEval(ctx, args[1:])
	case "score":
		return runScore(args[1:])
	case "analyze":
		return runAnalyze(args[1:])
	default:
		return fmt.Errorf("unknown subcommand %q (expected generate, project, run, score, or analyze)", args[0])
	}
}

// runGenerate writes a schedule and optionally derives a projection from the same bytes.
func runGenerate(args []string) error {
	// Resolve the workload and output paths before generating any requests.
	opts, err := parseGenerateFlags(args)
	if err != nil {
		return err
	}

	sched, err := generate.Generate(opts.config)
	if err != nil {
		return err
	}

	// Hash the exact bytes written to disk so both projection paths agree.
	raw, err := json.MarshalIndent(sched, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal schedule: %w", err)
	}

	raw = append(raw, '\n')
	if err := schema.WriteFileAtomically(opts.outPath, raw); err != nil {
		return err
	}

	sha := schema.SHA256Hex(raw)
	if opts.projectionOut != "" {
		parsed, err := schema.ParseSchedule(raw)
		if err != nil {
			return err
		}

		proj := schema.BuildProjection(parsed, sha)
		if err := schema.WriteJSON(opts.projectionOut, proj); err != nil {
			return err
		}
	}

	fmt.Printf("wrote schedule %s (profile=%s, seed=%d, schedule_sha256=%s, requests=%d)\n",
		opts.outPath, opts.config.Profile, opts.config.Seed, sha, len(sched.Requests))
	return nil
}

type generateOptions struct {
	config        generate.Config
	outPath       string
	projectionOut string
}

// parseGenerateFlags separates output paths from the workload sent to the generator.
func parseGenerateFlags(args []string) (generateOptions, error) {
	var opts generateOptions
	cfg := &opts.config
	fs := flag.NewFlagSet("generate", flag.ContinueOnError)

	// Choose the output files and identify the experiment.
	fs.StringVar(&opts.outPath, "out", "", "path to write generated schedule JSON")
	fs.StringVar(&opts.projectionOut, "projection-out", "",
		"optional path to write body-free projection JSON")

	fs.StringVar(&cfg.Profile, "profile", "", "schedule profile: sweep or overload")
	fs.Int64Var(&cfg.Seed, "seed", 0, "deterministic PRNG seed")
	fs.StringVar(&cfg.ExperimentID, "experiment-id", "", "optional experiment identifier")
	fs.StringVar(&cfg.Split, "split", generate.DefaultSplit, "dataset split label")

	// Set the arrival pattern and warm-up size.
	ratesRaw := fs.String("rates", "", "comma-separated target RPS values for sweep profile")
	fs.Float64Var(&cfg.CapacityRPS, "capacity-rps", 0,
		"baseline capacity RPS for overload profile (50/90/150/50%)")
	fs.DurationVar(&cfg.StepDuration, "step-duration", generate.DefaultStepDuration,
		"duration of each interval step")
	fs.IntVar(&cfg.WarmupCount, "warmup-count", 0, "number of sequential pre-t0 warm-up requests")

	// Give each caller its own output cap and latency deadlines.
	fs.StringVar(&cfg.Model, "model", generate.DefaultModel, "model name for chat completion payloads")
	fs.IntVar(&cfg.DevMaxTokens, "dev-max-tokens", generate.DefaultDevMaxTokens,
		"max_tokens for developer requests")
	fs.IntVar(&cfg.AssistantMaxTokens, "assistant-max-tokens", generate.DefaultAssistantMaxTokens,
		"max_tokens for assistant requests")

	fs.DurationVar(&cfg.TTFTDev, "ttft-dev", generate.DefaultTTFTDev,
		"TTFT deadline for developer requests")
	fs.DurationVar(&cfg.E2EDev, "e2e-dev", generate.DefaultE2EDev, "E2E deadline for developer requests")

	fs.DurationVar(&cfg.TTFTAssistant, "ttft-assistant", generate.DefaultTTFTAssistant,
		"TTFT deadline for assistant requests")
	fs.DurationVar(&cfg.E2EAssistant, "e2e-assistant", generate.DefaultE2EAssistant,
		"E2E deadline for assistant requests")

	// Bound late starts and the time allowed to finish outstanding work.
	cfg.DrainTimeout = fs.Duration("drain-timeout", generate.DefaultDrainTimeout,
		"post-window drain timeout")
	cfg.MaxStartDelay = fs.Duration("max-start-delay", generate.DefaultMaxStartDelay,
		"maximum allowed dispatch lag")

	if err := fs.Parse(args); err != nil {
		return generateOptions{}, err
	}

	if opts.outPath == "" {
		return generateOptions{}, fmt.Errorf("generate requires -out")
	}

	// Reject aliased paths before writing either output.
	if opts.projectionOut != "" {
		resolvedOut, err := resolveOutputPath(opts.outPath)
		if err != nil {
			return generateOptions{}, fmt.Errorf("resolve -out path: %w", err)
		}

		resolvedProj, err := resolveOutputPath(opts.projectionOut)
		if err != nil {
			return generateOptions{}, fmt.Errorf("resolve -projection-out path: %w", err)
		}

		if resolvedOut == resolvedProj {
			return generateOptions{}, fmt.Errorf("-out and -projection-out must be different paths (%s)", resolvedOut)
		}
	}

	// Only a sweep takes explicit rates. Overload uses a fraction of capacity.
	if cfg.Profile == generate.ProfileSweep {
		rates, err := generate.ParseRates(*ratesRaw)
		if err != nil {
			return generateOptions{}, err
		}

		cfg.Rates = rates
	}

	return opts, nil
}

// runProject removes request bodies while preserving the schedule digest for scoring.
func runProject(args []string) error {
	fs := flag.NewFlagSet("project", flag.ContinueOnError)
	schedulePath := fs.String("schedule", "", "path to schedule JSON")
	outPath := fs.String("out", "", "path to write body-free projection JSON")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *schedulePath == "" || *outPath == "" {
		return fmt.Errorf("project requires -schedule and -out")
	}

	// Bind the body-free projection to the original schedule bytes.
	schedule, sha, err := schema.LoadSchedule(*schedulePath)
	if err != nil {
		return err
	}

	proj := schema.BuildProjection(schedule, sha)
	if err := schema.WriteJSON(*outPath, proj); err != nil {
		return err
	}

	fmt.Printf("wrote projection %s (schedule_sha256=%s, requests=%d)\n", *outPath, sha, len(proj.Requests))
	return nil
}

// runEval loads a frozen schedule and runs it against the selected endpoint.
func runEval(ctx context.Context, args []string) error {
	opts, err := parseRunFlags(args)
	if err != nil {
		return err
	}

	// Validate the schedule before reading the credential.
	schedule, sha, err := schema.LoadSchedule(opts.schedulePath)
	if err != nil {
		return err
	}

	// Supply credentials only to the live runner.
	if opts.callerKeysEnv != "" {
		raw := os.Getenv(opts.callerKeysEnv)
		if json.Unmarshal([]byte(raw), &opts.config.CallerKeys) != nil || len(opts.config.CallerKeys) == 0 {
			return fmt.Errorf("-caller-keys-env requires a nonempty JSON object of caller credentials")
		}
	} else {
		opts.config.APIKey = os.Getenv(opts.apiKeyEnv)
	}

	if opts.trace {
		token := os.Getenv("GATEWAY_TRACE_TOKEN")
		if token == "" {
			return fmt.Errorf("-trace requires GATEWAY_TRACE_TOKEN to be set")
		}
		opts.config.TraceToken = token
	}
	result, err := runner.Run(ctx, schedule, sha, opts.config)
	if err != nil {
		return err
	}

	fmt.Printf("completed run %s (results=%d, peak_workers=%d, out=%s)\n",
		result.Manifest.RunID, result.Manifest.ResultCount, result.Manifest.PeakActiveWorkers, opts.config.OutputDir)
	return nil
}

type runOptions struct {
	config        runner.RunConfig
	schedulePath  string
	apiKeyEnv     string
	callerKeysEnv string
	trace         bool
}

// parseRunFlags keeps the credential variable name separate from the runner’s API key.
func parseRunFlags(args []string) (runOptions, error) {
	var opts runOptions
	cfg := &opts.config
	fs := flag.NewFlagSet("run", flag.ContinueOnError)

	// Select the target, schedule and destination for this run.
	fs.StringVar(&opts.schedulePath, "schedule", "", "path to schedule JSON")
	fs.StringVar(&cfg.TargetURL, "target", "", "target gateway or backend base URL")
	fs.StringVar(&cfg.OutputDir, "out", "", "directory to write manifest.json and results.jsonl")
	fs.StringVar(&opts.apiKeyEnv, "api-key-env", "LLMGATE_API_KEY",
		"env var containing optional Bearer API key")
	fs.StringVar(&opts.callerKeysEnv, "caller-keys-env", "",
		"env var mapping every schedule caller to a distinct API key as JSON (overrides -api-key-env)")
	fs.BoolVar(&opts.trace, "trace", false,
		"capture sanitized traces.jsonl using GATEWAY_TRACE_TOKEN (single-request/low-rate diagnostics)")

	// Bound concurrency and warm-up time before the first measured arrival.
	fs.StringVar(&cfg.ConnectionPolicy, "connection-policy", schema.ConnectionPolicyNewConnection,
		"new_connection or keep_alive")
	fs.IntVar(&cfg.MaxWorkers, "max-workers", 16, "number of pre-started concurrent workers")
	fs.DurationVar(&cfg.WarmupTimeout, "warmup-timeout", runner.DefaultWarmupTimeout,
		"timeout for each sequential warm-up request")

	// Record enough context to compare repeated runs.
	fs.StringVar(&cfg.RunID, "run-id", "", "optional run identifier")
	fs.StringVar(&cfg.RepeatID, "repeat-id", "", "optional repeat identifier")
	fs.StringVar(&cfg.Policy, "policy", "", "optional routing policy label")
	fs.IntVar(&cfg.ExecutionOrder, "execution-order", 0,
		"optional execution order within a paired comparison")

	fs.StringVar(&cfg.ColdWarmState, "cold-warm-state", "", "optional cold or warm state note")
	fs.StringVar(&cfg.ResetEvidence, "reset-evidence", "", "optional reset evidence note")

	fs.StringVar(&cfg.ModelRevision, "model-revision", "", "optional model digest or revision")
	fs.StringVar(&cfg.CodeRevision, "code-revision", "", "optional gateway code revision")
	fs.StringVar(&cfg.TemplateRevision, "template-revision", "", "optional chat template revision")

	// Collect optional backend evidence alongside the client results.
	fs.StringVar(&cfg.MetricsURL, "metrics-url", "",
		"optional Prometheus /v1/metrics URL for evidence.jsonl sidecar sampling")
	backendNames := fs.String("evidence-backends", "", "comma-separated backend names to retain in metrics evidence")
	slotsURL := fs.String("slots-url", "",
		"optional comma-separated llama.cpp /slots URLs for evidence.jsonl sidecar sampling")
	fs.DurationVar(&cfg.EvidenceInterval, "evidence-interval", evidence.DefaultInterval,
		"polling interval for sidecar evidence sampling")

	if err := fs.Parse(args); err != nil {
		return runOptions{}, err
	}

	if opts.schedulePath == "" || cfg.TargetURL == "" || cfg.OutputDir == "" {
		return runOptions{}, fmt.Errorf("run requires -schedule, -target, and -out")
	}

	if *backendNames != "" {
		if cfg.MetricsURL == "" {
			return runOptions{}, fmt.Errorf("-evidence-backends requires -metrics-url")
		}

		for name := range strings.SplitSeq(*backendNames, ",") {
			name = strings.TrimSpace(name)
			if name == "" || strings.ContainsAny(name, `"\`) || strings.ContainsAny(name, "\r\n") {
				return runOptions{}, fmt.Errorf("invalid evidence backend name")
			}

			cfg.EvidenceBackends = append(cfg.EvidenceBackends, name)
		}
	}

	cfg.SlotsURLs = evidence.ParseSlotsURLs(*slotsURL)

	return opts, nil
}

// runScore scores saved artifacts offline and publishes the report even if integrity fails.
func runScore(args []string) error {
	// Parse and validate required flags.
	fs := flag.NewFlagSet("score", flag.ContinueOnError)
	projectionPath := fs.String("projection", "", "path to body-free projection JSON")
	manifestPath := fs.String("manifest", "", "path to manifest.json")
	resultsPath := fs.String("results", "", "path to results.jsonl")

	format := fs.String("format", "text", "output format: text or json")
	outPath := fs.String("out", "", "optional path to write report atomically instead of stdout")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *projectionPath == "" || *manifestPath == "" || *resultsPath == "" {
		return fmt.Errorf("score requires -projection, -manifest, and -results")
	}

	// Load projection, manifest, and results with digest verification.
	proj, err := schema.LoadProjection(*projectionPath)
	if err != nil {
		return err
	}

	manifest, err := schema.LoadManifest(*manifestPath)
	if err != nil {
		return err
	}

	rows, resultsSHA, err := schema.LoadResults(*resultsPath)
	if err != nil {
		return err
	}

	// Score artifacts and emit the report to file or stdout.
	report := score.Score(proj, manifest, rows, resultsSHA)
	if *outPath != "" {
		switch *format {
		case "text":
			if err := schema.WriteFileAtomically(*outPath, []byte(score.FormatReportText(report))); err != nil {
				return err
			}
		case "json":
			if err := schema.WriteJSON(*outPath, report); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported format %q (expected text or json)", *format)
		}
	} else {
		switch *format {
		case "text":
			fmt.Print(score.FormatReportText(report))
		case "json":
			enc := json.NewEncoder(os.Stdout)
			enc.SetIndent("", "  ")
			if err := enc.Encode(report); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported format %q (expected text or json)", *format)
		}
	}

	// Exit non-zero when integrity checks failed.
	if report.Integrity.Status != score.VerdictPass {
		return fmt.Errorf("%w: %s", score.ErrIntegrityFailed, strings.Join(report.Integrity.Reasons, "; "))
	}
	return nil
}

// runAnalyze prints offline per-request timing breakdowns from a saved run directory to stdout.
func runAnalyze(args []string) error {
	fs := flag.NewFlagSet("analyze", flag.ContinueOnError)
	runDir := fs.String("run-dir", "", "run output directory containing manifest.json, results.jsonl, and optional traces.jsonl")
	requestID := fs.String("request-id", "", "optional single request ID to inspect")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if *runDir == "" {
		return fmt.Errorf("analyze requires -run-dir")
	}

	rows, resultsSHA, err := schema.LoadResults(filepath.Join(*runDir, "results.jsonl"))
	if err != nil {
		return err
	}

	opts := analyze.Options{
		ResultsSHA256: resultsSHA,
		RequestID:     *requestID,
	}
	manifestPath := filepath.Join(*runDir, "manifest.json")
	if _, err := os.Stat(manifestPath); err == nil {
		m, err := schema.LoadManifest(manifestPath)
		if err != nil {
			return err
		}
		opts.Manifest = &m
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat manifest %s: %w", manifestPath, err)
	}

	tracesPath := filepath.Join(*runDir, "traces.jsonl")
	if _, err := os.Stat(tracesPath); err == nil {
		traces, err := tracecapture.Load(tracesPath)
		if err != nil {
			return err
		}
		opts.Traces = traces
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat traces %s: %w", tracesPath, err)
	}

	entries, err := analyze.Build(rows, opts)
	if err != nil {
		return err
	}
	fmt.Print(analyze.FormatText(entries))
	return nil
}

// resolveOutputPath resolves symlinks on the nearest existing ancestor so missing subdirs cannot mask aliases.
func resolveOutputPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	cur := filepath.Clean(abs)

	var missing []string
	for {
		resolved, err := filepath.EvalSymlinks(cur)
		if err == nil {
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}

		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(abs), nil
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
	}
}
