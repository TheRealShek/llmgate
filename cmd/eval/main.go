package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/therealshek/llmgate/internal/eval/runner"
	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/score"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	err := run(ctx, os.Args[1:])

	stop()

	if err != nil {
		fmt.Fprintf(os.Stderr, "eval: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: eval <project|run|score> [flags]")
	}

	switch args[0] {
	case "project":
		return runProject(args[1:])
	case "run":
		return runEval(ctx, args[1:])
	case "score":
		return runScore(args[1:])
	default:
		return fmt.Errorf("unknown subcommand %q (expected project, run, or score)", args[0])
	}
}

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

func runEval(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	schedulePath := fs.String("schedule", "", "path to schedule JSON")
	targetURL := fs.String("target", "", "target gateway or backend base URL")
	outDir := fs.String("out", "", "directory to write manifest.json and results.jsonl")
	apiKeyEnv := fs.String("api-key-env", "LLMGATE_API_KEY", "env var containing optional Bearer API key")
	connectionPolicy := fs.String("connection-policy", schema.ConnectionPolicyNewConnection, "new_connection or keep_alive")
	maxWorkers := fs.Int("max-workers", 16, "number of pre-started concurrent workers")
	warmupTimeout := fs.Duration("warmup-timeout", runner.DefaultWarmupTimeout, "timeout for each sequential warm-up request")
	runID := fs.String("run-id", "", "optional run identifier")
	repeatID := fs.String("repeat-id", "", "optional repeat identifier")
	policy := fs.String("policy", "", "optional routing policy label")
	executionOrder := fs.Int("execution-order", 0, "optional execution order within a paired comparison")
	coldWarmState := fs.String("cold-warm-state", "", "optional cold or warm state note")
	resetEvidence := fs.String("reset-evidence", "", "optional reset evidence note")
	modelRevision := fs.String("model-revision", "", "optional model digest or revision")
	codeRevision := fs.String("code-revision", "", "optional gateway code revision")
	templateRevision := fs.String("template-revision", "", "optional chat template revision")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *schedulePath == "" || *targetURL == "" || *outDir == "" {
		return fmt.Errorf("run requires -schedule, -target, and -out")
	}

	schedule, sha, err := schema.LoadSchedule(*schedulePath)
	if err != nil {
		return err
	}

	cfg := runner.RunConfig{
		TargetURL:        *targetURL,
		APIKey:           os.Getenv(*apiKeyEnv),
		ConnectionPolicy: *connectionPolicy,
		MaxWorkers:       *maxWorkers,
		WarmupTimeout:    *warmupTimeout,
		RunID:            *runID,
		RepeatID:         *repeatID,
		Policy:           *policy,
		ExecutionOrder:   *executionOrder,
		ColdWarmState:    *coldWarmState,
		ResetEvidence:    *resetEvidence,
		ModelRevision:    *modelRevision,
		CodeRevision:     *codeRevision,
		TemplateRevision: *templateRevision,
		OutputDir:        *outDir,
	}

	result, err := runner.Run(ctx, schedule, sha, cfg)
	if err != nil {
		return err
	}

	fmt.Printf("completed run %s (results=%d, peak_workers=%d, out=%s)\n",
		result.Manifest.RunID, result.Manifest.ResultCount, result.Manifest.PeakActiveWorkers, *outDir)
	return nil
}

func runScore(args []string) error {
	// Phase 1: parse and validate required flags.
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

	// Phase 2: load projection, manifest, and results with digest verification.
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

	// Phase 3: score artifacts and emit the report to file or stdout.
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

	// Phase 4: exit non-zero when integrity checks failed.
	if report.Integrity.Status != score.VerdictPass {
		return fmt.Errorf("%w: %s", score.ErrIntegrityFailed, strings.Join(report.Integrity.Reasons, "; "))
	}
	return nil
}
