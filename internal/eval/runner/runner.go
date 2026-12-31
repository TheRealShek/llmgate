package runner

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/therealshek/llmgate/internal/eval/evidence"
	"github.com/therealshek/llmgate/internal/eval/parse"
	"github.com/therealshek/llmgate/internal/eval/schema"
	"github.com/therealshek/llmgate/internal/eval/tracecapture"
)

const (
	chatCompletionsPath = "/v1/chat/completions"

	defaultDialTimeout = 5 * time.Second
	defaultTLSTimeout  = 5 * time.Second

	// DefaultWarmupTimeout caps each sequential warm-up request before the measured window.
	DefaultWarmupTimeout = 60 * time.Second
)

// startEvidence is overridden only in package tests to inject startup failures.
var startEvidence = evidence.Start

// RunConfig configures one open-loop evaluation execution against a single target.
type RunConfig struct {
	TargetURL        string
	APIKey           string
	CallerKeys       map[string]string
	TraceToken       string
	ConnectionPolicy string
	MaxWorkers       int
	WarmupTimeout    time.Duration
	RunID            string
	RepeatID         string
	Policy           string
	ExecutionOrder   int
	ColdWarmState    string
	ResetEvidence    string
	ModelRevision    string
	CodeRevision     string
	TemplateRevision string
	Limits           parse.Limits
	OutputDir        string
	MetricsURL       string
	EvidenceBackends []string
	SlotsURLs        []string
	EvidenceInterval time.Duration

	// beforeRequestDo is a package-private hook used by tests to inject post-admission delays.
	beforeRequestDo func(id string)
}

// RunResult returns the manifest and rows produced by Run.
type RunResult struct {
	Manifest schema.Manifest
	Rows     []schema.ResultRow
}

// NormalizeAndValidate validates runner settings and fills default values.
func (c *RunConfig) NormalizeAndValidate() (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(c.TargetURL))
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%w: target_url must be a valid http or https URL", ErrInvalidConfig)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("%w: unsupported target scheme %q", ErrInvalidConfig, parsed.Scheme)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("%w: target_url must not contain credentials", ErrInvalidConfig)
	}

	// Build request URLs from scheme and host only so unexpected paths or queries cannot leak.
	baseURL := &url.URL{Scheme: parsed.Scheme, Host: parsed.Host}

	// Check how the runner will open connections and dispatch work.
	if c.ConnectionPolicy == "" {
		c.ConnectionPolicy = schema.ConnectionPolicyNewConnection
	}
	if c.ConnectionPolicy != schema.ConnectionPolicyNewConnection && c.ConnectionPolicy != schema.ConnectionPolicyKeepAlive {
		return nil, fmt.Errorf("%w: unsupported connection_policy %q", ErrInvalidConfig, c.ConnectionPolicy)
	}
	if c.MaxWorkers <= 0 {
		return nil, fmt.Errorf("%w: max_workers must be positive", ErrInvalidConfig)
	}
	if c.WarmupTimeout < 0 {
		return nil, fmt.Errorf("%w: warmup_timeout must be non-negative", ErrInvalidConfig)
	}
	if c.WarmupTimeout == 0 {
		c.WarmupTimeout = DefaultWarmupTimeout
	}
	if c.APIKey != "" && c.APIKey != strings.TrimSpace(c.APIKey) {
		return nil, fmt.Errorf("%w: api_key must not have leading or trailing whitespace", ErrInvalidConfig)
	}
	if c.TraceToken != "" && c.TraceToken != strings.TrimSpace(c.TraceToken) {
		return nil, fmt.Errorf("%w: trace_token must not have leading or trailing whitespace", ErrInvalidConfig)
	}
	if c.RunID == "" {
		c.RunID = newRunID()
	}
	c.Limits = c.Limits.Normalize()

	// Validate optional sampling before starting the workload.
	if c.MetricsURL != "" || len(c.SlotsURLs) > 0 {
		evCfg := evidence.Config{
			MetricsURL: c.MetricsURL,
			SlotsURLs:  c.SlotsURLs,
			Interval:   c.EvidenceInterval,
		}
		if err := evCfg.NormalizeAndValidate(); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		}
		c.MetricsURL = evCfg.MetricsURL
		c.SlotsURLs = evCfg.SlotsURLs
		c.EvidenceInterval = evCfg.Interval
	}

	return baseURL, nil
}

// Run executes schedule against a single target using bounded pre-started workers and a monotonic clock.
// When OutputDir is set, manifest.json and results.jsonl are written atomically before returning.
func Run(ctx context.Context, schedule schema.Schedule, scheduleSHA256 string, cfg RunConfig) (RunResult, error) {
	// Validate schedule and config, pre-resolve DNS, and build the HTTP client.
	if err := schedule.Validate(); err != nil {
		return RunResult{}, err
	}

	if cfg.CallerKeys != nil {
		if len(cfg.CallerKeys) != len(schedule.Callers) || cfg.APIKey != "" {
			return RunResult{}, fmt.Errorf("%w: supply one credential per caller", ErrInvalidConfig)
		}

		seen := make(map[string]bool, len(schedule.Callers))
		for caller := range schedule.Callers {
			key := cfg.CallerKeys[caller]
			invalid := strings.IndexFunc(key, func(r rune) bool { return r <= 32 || r >= 127 })
			if key == "" || invalid >= 0 || seen[key] {
				return RunResult{}, fmt.Errorf("%w: missing, invalid or duplicate caller credential", ErrInvalidConfig)
			}
			seen[key] = true
		}
	}

	baseURL, err := cfg.NormalizeAndValidate()
	if err != nil {
		return RunResult{}, err
	}

	endpointURL := baseURL.ResolveReference(&url.URL{Path: chatCompletionsPath}).String()
	warmupSHA := schema.WarmupDigest(schedule.Warmup)

	transport, err := newEvalTransport(ctx, baseURL, cfg.ConnectionPolicy, cfg.MaxWorkers)
	if err != nil {
		return RunResult{}, err
	}
	defer transport.CloseIdleConnections()

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// Keep opt-in trace subscriptions off the chat connection pool so max-workers=1 cannot deadlock.
	var traceClient *http.Client
	if cfg.OutputDir != "" && cfg.TraceToken != "" {
		traceTransport, err := newEvalTransport(ctx, baseURL, schema.ConnectionPolicyNewConnection, cfg.MaxWorkers)
		if err != nil {
			return RunResult{}, err
		}
		defer traceTransport.CloseIdleConnections()
		traceClient = &http.Client{
			Transport: traceTransport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	startedAtUTC := time.Now().UTC()
	manifest := schema.Manifest{
		ResultSchemaVersion: schema.ResultSchemaVersion,
		ScoringRuleVersion:  schema.ScoringRuleVersion,
		RunID:               cfg.RunID,
		ExperimentID:        schedule.ExperimentID,
		RepeatID:            cfg.RepeatID,
		Policy:              cfg.Policy,
		ExecutionOrder:      cfg.ExecutionOrder,
		Split:               schedule.Split,
		Seed:                schedule.Seed,
		ScheduleSHA256:      scheduleSHA256,
		WarmupSHA256:        warmupSHA,
		WarmupCount:         len(schedule.Warmup),
		TargetURL:           baseURL.String(),
		ConnectionPolicy:    cfg.ConnectionPolicy,
		MaxWorkers:          cfg.MaxWorkers,
		MeasuredWindowMS:    schedule.MeasuredWindowMS,
		DrainTimeoutMS:      schedule.DrainTimeoutMS,
		MaxStartDelayMS:     schedule.MaxStartDelayMS,
		ColdWarmState:       cfg.ColdWarmState,
		ResetEvidence:       cfg.ResetEvidence,
		ModelRevision:       cfg.ModelRevision,
		CodeRevision:        cfg.CodeRevision,
		TemplateRevision:    cfg.TemplateRevision,
		StartedAtUTC:        startedAtUTC.Format(time.RFC3339Nano),
		ScheduledCount:      len(schedule.Requests),
	}

	// Complete warm-up requests sequentially before establishing t0.
	warmupResults, err := runWarmup(ctx, client, endpointURL, cfg, schedule.Warmup)
	manifest.WarmupResults = warmupResults
	if err != nil {
		manifest.FinishedAtUTC = time.Now().UTC().Format(time.RFC3339Nano)
		manifest.ForcedTermination = ctx.Err() != nil
		warmupErr := fmt.Errorf("%w: %w", ErrWarmupFailed, err)
		if cfg.OutputDir != "" {
			if writeErr := schema.WriteJSON(filepath.Join(cfg.OutputDir, "manifest.json"), manifest); writeErr != nil {
				return RunResult{Manifest: manifest}, errors.Join(warmupErr, fmt.Errorf("write failed warmup manifest: %w", writeErr))
			}
		}
		return RunResult{Manifest: manifest}, warmupErr
	}
	manifest.WarmupCompleted = true

	// Prepare dispatch order, result sink, and pre-started workers with zero queue.
	plan := buildDispatchPlan(schedule.Requests)
	sink, err := newResultSink(cfg.OutputDir, len(schedule.Requests))
	if err != nil {
		return RunResult{Manifest: manifest}, err
	}
	defer sink.abort()

	var traceSink *tracecapture.Sink
	tracesPath := ""
	var traceCfg *traceHook
	if cfg.OutputDir != "" && cfg.TraceToken != "" {
		tracesPath = filepath.Join(cfg.OutputDir, "traces.jsonl")
		traceSink, err = tracecapture.NewSink(tracesPath)
		if err != nil {
			return RunResult{Manifest: manifest}, err
		}
		defer traceSink.Abort()
		traceCfg = &traceHook{
			client:  traceClient,
			baseURL: baseURL,
			sink:    traceSink,
		}
	}

	var activeWorkers atomic.Int64
	var peakWorkers atomic.Int64
	var t0 time.Time
	drainCutoffNS := (schedule.MeasuredWindowMS + schedule.DrainTimeoutMS) * schema.MSToNS
	var runCtx context.Context
	var cancelRun context.CancelFunc

	idle := make(chan chan dispatchJob, cfg.MaxWorkers)
	workerChans := make([]chan dispatchJob, cfg.MaxWorkers)
	var wg sync.WaitGroup
	wg.Add(cfg.MaxWorkers)
	for i := range cfg.MaxWorkers {
		ch := make(chan dispatchJob)
		workerChans[i] = ch
		go func(jobCh chan dispatchJob) {
			defer wg.Done()
			for {
				idle <- jobCh
				job, ok := <-jobCh
				if !ok {
					return
				}

				cur := activeWorkers.Add(1)
				updateMax(&peakWorkers, cur)

				row := executeRequest(runCtx, client, endpointURL, cfg, t0, drainCutoffNS, job, traceCfg)
				sink.record(job.index, row)
				activeWorkers.Add(-1)
			}
		}(ch)
	}
	workersClosed := false
	closeWorkers := func() {
		if workersClosed {
			return
		}
		workersClosed = true
		for _, ch := range workerChans {
			close(ch)
		}
		wg.Wait()
	}
	defer closeWorkers()

	// Wait for every worker to be ready before starting the clock.
	ready := make([]chan dispatchJob, cfg.MaxWorkers)
	for i := range cfg.MaxWorkers {
		ready[i] = <-idle
	}
	for _, ch := range ready {
		idle <- ch
	}

	// time.Now captures a monotonic clock reading shared across all relative offsets.
	t0 = time.Now()
	drainDeadline := t0.Add(time.Duration(drainCutoffNS))
	runCtx, cancelRun = context.WithDeadline(ctx, drainDeadline)
	defer cancelRun()

	// Start the optional HTTP-only sidecar sampler anchored to t0.
	var sampler *evidence.Sampler
	if cfg.OutputDir != "" && (cfg.MetricsURL != "" || len(cfg.SlotsURLs) > 0) {
		sampler, err = startEvidence(runCtx, t0, evidence.Config{
			RunID:        cfg.RunID,
			MetricsURL:   cfg.MetricsURL,
			BackendNames: cfg.EvidenceBackends,
			SlotsURLs:    cfg.SlotsURLs,
			Interval:     cfg.EvidenceInterval,
			OutputPath:   filepath.Join(cfg.OutputDir, "evidence.jsonl"),
		})
		if err != nil {
			return RunResult{Manifest: manifest}, err
		}
		defer sampler.Abort()
	}

	// Dispatch arrivals from monotonic t0 without buffering or catch-up bursts.
	maxStartDelayNS := schedule.MaxStartDelayMS * schema.MSToNS
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()

	for _, entry := range plan {
		req := schedule.Requests[entry.index]
		req.Stream = entry.stream
		scheduledNS := req.ArrivalMS * schema.MSToNS
		scheduledAt := t0.Add(time.Duration(scheduledNS))

		waitDuration := scheduledAt.Sub(time.Now())
		if waitDuration > 0 {
			if timer == nil {
				timer = time.NewTimer(waitDuration)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(waitDuration)
			}

			select {
			case <-timer.C:
			case <-runCtx.Done():
			}
		}

		if runCtx.Err() != nil {
			reason := schema.MissedStartSchedulerLate
			if ctx.Err() != nil || errors.Is(runCtx.Err(), context.Canceled) {
				reason = schema.MissedStartRunCanceled
			}
			sink.record(entry.index, missedStartRow(cfg.RunID, req, scheduledNS, reason))
			continue
		}

		dispatchNS := time.Since(t0).Nanoseconds()
		if dispatchNS-scheduledNS > maxStartDelayNS {
			sink.record(entry.index, missedStartRow(cfg.RunID, req, scheduledNS, schema.MissedStartSchedulerLate))
			continue
		}

		select {
		case workerCh := <-idle:
			workerCh <- dispatchJob{
				index:       entry.index,
				req:         req,
				scheduledNS: scheduledNS,
				dispatchNS:  dispatchNS,
			}
		default:
			sink.record(entry.index, missedStartRow(cfg.RunID, req, scheduledNS, schema.MissedStartWorkerExhausted))
		}
	}

	// Close the job channels and wait for active requests to finish or hit the drain deadline.
	closeWorkers()

	var samplerErr error
	if sampler != nil {
		samplerErr = sampler.Close()
	}

	var traceErr error
	if traceSink != nil {
		traceErr = traceSink.Finish(tracesPath)
	} else if cfg.OutputDir != "" {
		// Remove any stale sidecar before publishing new results so old traces cannot survive a failed cleanup.
		if err := os.Remove(filepath.Join(cfg.OutputDir, "traces.jsonl")); err != nil && !errors.Is(err, os.ErrNotExist) {
			return RunResult{Manifest: manifest, Rows: sink.rows}, errors.Join(samplerErr, fmt.Errorf("remove stale traces.jsonl: %w", err))
		}
	}

	manifest.FinishedAtUTC = time.Now().UTC().Format(time.RFC3339Nano)
	manifest.PeakActiveWorkers = int(peakWorkers.Load())
	manifest.ForcedTermination = ctx.Err() != nil

	resultsPath := ""
	if cfg.OutputDir != "" {
		resultsPath = filepath.Join(cfg.OutputDir, "results.jsonl")
	}
	resultCount, resultsSHA, err := sink.finish(resultsPath)
	if err != nil {
		return RunResult{Manifest: manifest, Rows: sink.rows}, errors.Join(samplerErr, traceErr, err)
	}
	manifest.ResultCount = resultCount
	manifest.ResultsSHA256 = resultsSHA

	if cfg.OutputDir != "" {
		if err := schema.WriteJSON(filepath.Join(cfg.OutputDir, "manifest.json"), manifest); err != nil {
			return RunResult{Manifest: manifest}, errors.Join(samplerErr, traceErr, err)
		}
	}
	if err := errors.Join(samplerErr, traceErr); err != nil {
		return RunResult{Manifest: manifest, Rows: sink.rows}, err
	}

	return RunResult{Manifest: manifest, Rows: sink.rows}, nil
}

type dispatchEntry struct {
	index     int
	arrivalMS int64
	stream    bool
}

type dispatchJob struct {
	index       int
	req         schema.ScheduledRequest
	scheduledNS int64
	dispatchNS  int64
}

// buildDispatchPlan sorts indices by arrival time while keeping schedule order for ties.
// It derives each request's stream flag before t0 so timed dispatch never unmarshals payloads.
func buildDispatchPlan(requests []schema.ScheduledRequest) []dispatchEntry {
	plan := make([]dispatchEntry, len(requests))
	for i, req := range requests {
		stream := req.Stream
		if parsed, err := schema.ParsePayloadStream(req.Payload); err == nil {
			stream = parsed
		}
		plan[i] = dispatchEntry{index: i, arrivalMS: req.ArrivalMS, stream: stream}
	}
	slices.SortStableFunc(plan, func(a, b dispatchEntry) int {
		if a.arrivalMS < b.arrivalMS {
			return -1
		}
		if a.arrivalMS > b.arrivalMS {
			return 1
		}
		return 0
	})

	return plan
}

// newEvalTransport pre-resolves the target host before t0 while preserving TLS ServerName and IP fallback.
func newEvalTransport(ctx context.Context, baseURL *url.URL, policy string, maxWorkers int) (*http.Transport, error) {
	host := baseURL.Hostname()
	port := baseURL.Port()
	if port == "" {
		if baseURL.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}

	// Resolve the backend before measuring any client latency.
	var dialAddrs []string
	if net.ParseIP(host) != nil {
		dialAddrs = []string{net.JoinHostPort(host, port)}
	} else {
		resolver := &net.Resolver{}
		resolveCtx, cancel := context.WithTimeout(ctx, defaultDialTimeout)
		addrs, err := resolver.LookupHost(resolveCtx, host)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("%w: resolve target host %q: %w", ErrInvalidConfig, host, err)
		}
		if len(addrs) == 0 {
			return nil, fmt.Errorf("%w: resolve target host %q: no addresses returned", ErrInvalidConfig, host)
		}

		dialAddrs = make([]string, len(addrs))
		for i, addr := range addrs {
			dialAddrs[i] = net.JoinHostPort(addr, port)
		}
	}

	// Keep the original host for TLS while dialing the resolved addresses.
	dialer := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: 30 * time.Second,
	}

	return &http.Transport{
		DialContext: func(dialCtx context.Context, network, _ string) (net.Conn, error) {
			return dialWithFallback(dialCtx, dialer.DialContext, network, dialAddrs)
		},
		TLSHandshakeTimeout: defaultTLSTimeout,
		DisableKeepAlives:   policy == schema.ConnectionPolicyNewConnection,
		MaxIdleConns:        maxWorkers,
		MaxIdleConnsPerHost: maxWorkers,
		MaxConnsPerHost:     maxWorkers,
		ForceAttemptHTTP2:   false,
	}, nil
}

// dialWithFallback attempts each pre-resolved IP address in order so a single dead address does not fail requests.
func dialWithFallback(
	ctx context.Context,
	dial func(context.Context, string, string) (net.Conn, error),
	network string,
	addrs []string,
) (net.Conn, error) {
	var errs []error
	for _, addr := range addrs {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}

		conn, err := dial(ctx, network, addr)
		if err == nil {
			return conn, nil
		}
		errs = append(errs, err)
	}

	return nil, errors.Join(errs...)
}

// credentials selects the caller's key and protects all run credentials from echoed metadata.
func (c RunConfig) credentials(caller string) (string, []string) {
	if c.CallerKeys == nil {
		return c.APIKey, []string{c.APIKey, c.TraceToken}
	}

	secrets := make([]string, 0, len(c.CallerKeys)+2)
	secrets = append(secrets, c.TraceToken)
	for _, key := range c.CallerKeys {
		secrets = append(secrets, key)
	}

	return c.CallerKeys[caller], secrets
}

// runWarmup executes warm-up requests sequentially before the measured timeline starts.
func runWarmup(ctx context.Context, client *http.Client, endpointURL string, cfg RunConfig, warmup []schema.WarmupRequest) ([]schema.WarmupResult, error) {
	if len(warmup) == 0 {
		return nil, nil
	}

	results := make([]schema.WarmupResult, 0, len(warmup))
	for _, w := range warmup {
		if err := ctx.Err(); err != nil {
			return results, err
		}

		key, secrets := cfg.credentials(w.Caller)

		stream, _ := schema.ParsePayloadStream(w.Payload)
		res := schema.WarmupResult{
			ID:     w.ID,
			Caller: w.Caller,
			Stream: stream,
		}
		start := time.Now()

		// Build the request with a dedicated per-warmup deadline.
		reqCtx, cancel := context.WithTimeout(ctx, cfg.WarmupTimeout)
		httpReq, err := newChatRequest(reqCtx, endpointURL, key, w.Payload)
		if err != nil {
			cancel()
			res.E2EMS = float64(time.Since(start).Nanoseconds()) / float64(schema.MSToNS)
			res.ClientStatus = schema.ClientStatusTransportError
			results = append(results, res)
			return results, fmt.Errorf("warmup %q build request: %w", w.ID, err)
		}

		// Send the warm-up request and classify transport failures.
		resp, err := client.Do(httpReq)
		if err != nil {
			kind := classifyTransportErr(reqCtx, err)
			cancel()
			res.E2EMS = float64(time.Since(start).Nanoseconds()) / float64(schema.MSToNS)
			switch kind {
			case "deadline_exceeded":
				res.ClientStatus = schema.ClientStatusTimeout
			case "canceled":
				res.ClientStatus = schema.ClientStatusCanceled
			default:
				res.ClientStatus = schema.ClientStatusTransportError
			}
			results = append(results, res)
			return results, fmt.Errorf("warmup %q request failed: %s", w.ID, kind)
		}

		// Parse the response body when HTTP 200 and capture compact metadata.
		status := resp.StatusCode
		res.HTTPStatus = &status
		res.RequestID = sanitizeRequestID(resp.Header.Get("X-Request-ID"), secrets...)

		var parsed parse.Response
		if resp.StatusCode == http.StatusOK {
			if stream {
				parsed = parse.SSEResponse(reqCtx, resp.Body, cfg.Limits, func() int64 { return 0 })
			} else {
				parsed = parse.JSONResponse(reqCtx, resp.Body, cfg.Limits)
			}
			res.PromptTokens = parsed.PromptTokens
			res.CompletionTokens = parsed.CompletionTokens
			res.Timings = parsed.Timings
			res.ClientStatus = parsed.ClientStatus
		} else {
			res.ClientStatus = schema.ClientStatusHTTPError
		}
		_ = resp.Body.Close()
		cancel()

		res.E2EMS = float64(time.Since(start).Nanoseconds()) / float64(schema.MSToNS)
		results = append(results, res)

		// Fail fast so the measured run never starts on an unwarmed target.
		if resp.StatusCode != http.StatusOK {
			return results, fmt.Errorf("warmup %q returned HTTP %d", w.ID, resp.StatusCode)
		}
		if parsed.ClientStatus != schema.ClientStatusOK {
			return results, fmt.Errorf("warmup %q failed: %s (%s)", w.ID, parsed.ClientStatus, parsed.ProtocolErrorKind)
		}
	}

	return results, nil
}

type traceHook struct {
	client  *http.Client
	baseURL *url.URL
	sink    *tracecapture.Sink
}

// executeRequest sends one POST without automatic replay and captures exact monotonic offsets.
func executeRequest(
	ctx context.Context,
	client *http.Client,
	endpointURL string,
	cfg RunConfig,
	t0 time.Time,
	drainCutoffNS int64,
	job dispatchJob,
	traceCfg *traceHook,
) schema.ResultRow {
	key, secrets := cfg.credentials(job.req.Caller)

	// Keep the scheduled arrival even if building the request fails.
	row := schema.ResultRow{
		RunID:        cfg.RunID,
		ID:           job.req.ID,
		Caller:       job.req.Caller,
		IntervalID:   job.req.IntervalID,
		Workload:     job.req.Workload,
		PrefixID:     job.req.PrefixID,
		PassageGroup: job.req.PassageGroup,
		Stream:       job.req.Stream,
		ScheduledNS:  job.scheduledNS,
		DispatchNS:   ptrInt64(job.dispatchNS),
	}

	if cfg.beforeRequestDo != nil {
		cfg.beforeRequestDo(job.req.ID)
	}

	httpReq, err := newChatRequest(ctx, endpointURL, key, job.req.Payload)
	if err != nil {
		if traceCfg != nil && traceCfg.sink != nil {
			traceCfg.sink.Record(tracecapture.Record{
				RunID:     cfg.RunID,
				ID:        job.req.ID,
				Status:    tracecapture.StatusUnavailable,
				ErrorKind: "build_request_error",
			})
		}
		endNS := time.Since(t0).Nanoseconds()
		row.ActualStartNS = ptrInt64(endNS)
		row.StartLagNS = ptrInt64(endNS - job.scheduledNS)
		row.EndNS = ptrInt64(endNS)
		row.ClientStatus = schema.ClientStatusTransportError
		row.TransportErrorKind = "build_request_error"
		return row
	}

	// Open an opt-in gateway trace subscription only after the POST is built.
	ticket := ""
	if traceCfg != nil && traceCfg.sink != nil && traceCfg.client != nil {
		sess, errRec := tracecapture.Subscribe(ctx, traceCfg.client, traceCfg.baseURL, cfg.TraceToken, key, cfg.RunID, job.req.ID)
		if sess != nil {
			ticket = sess.Ticket
			httpReq.Header.Set(tracecapture.TicketHeader, ticket)
			defer func() { traceCfg.sink.Record(sess.Wait()) }()
		} else {
			traceCfg.sink.Record(errRec)
		}
	}

	// Measure worker delay separately from connection and response time.
	actualStartNS := time.Since(t0).Nanoseconds()
	row.ActualStartNS = ptrInt64(actualStartNS)
	row.StartLagNS = ptrInt64(actualStartNS - job.scheduledNS)

	var wroteRequestNS atomic.Int64
	wroteRequestNS.Store(-1)
	var responseHeaderNS atomic.Int64
	responseHeaderNS.Store(-1)
	var connReused atomic.Int32
	connReused.Store(-1)

	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				connReused.Store(1)
			} else {
				connReused.Store(0)
			}
		},
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wroteRequestNS.CompareAndSwap(-1, max(time.Since(t0).Nanoseconds(), actualStartNS))
			}
		},
		GotFirstResponseByte: func() {
			responseHeaderNS.CompareAndSwap(-1, max(time.Since(t0).Nanoseconds(), actualStartNS))
		},
	}
	httpReq = httpReq.WithContext(httptrace.WithClientTrace(httpReq.Context(), trace))

	resp, err := client.Do(httpReq)
	if err != nil {
		applyTraceFields(&row, &wroteRequestNS, &responseHeaderNS, &connReused)
		row.EndNS = ptrInt64(floorEndNS(time.Since(t0).Nanoseconds(), actualStartNS, row))
		kind := classifyTransportErr(ctx, err)
		row.TransportErrorKind = kind
		switch kind {
		case "deadline_exceeded":
			row.ClientStatus = schema.ClientStatusTimeout
		case "canceled":
			row.ClientStatus = schema.ClientStatusCanceled
		default:
			row.ClientStatus = schema.ClientStatusTransportError
		}
		return row
	}
	defer func() { _ = resp.Body.Close() }()

	applyTraceFields(&row, &wroteRequestNS, &responseHeaderNS, &connReused)

	// Record safe response metadata before reading the body.
	status := resp.StatusCode
	row.HTTPStatus = &status
	secrets = append(secrets, ticket)
	row.RequestID = sanitizeRequestID(resp.Header.Get("X-Request-ID"), secrets...)
	row.RetryAfter = sanitizeRetryAfter(resp.Header.Get("Retry-After"), secrets...)

	if status != http.StatusOK {
		row.ErrorCode = redactIfSecret(parse.ErrorCode(resp.Body, cfg.Limits.MaxErrorBodyBytes), secrets...)
		row.EndNS = ptrInt64(floorEndNS(time.Since(t0).Nanoseconds(), actualStartNS, row))

		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			row.ClientStatus = schema.ClientStatusTimeout
			row.TransportErrorKind = "deadline_exceeded"
		} else if errors.Is(ctx.Err(), context.Canceled) {
			row.ClientStatus = schema.ClientStatusCanceled
			row.TransportErrorKind = "canceled"
		} else {
			row.ClientStatus = schema.ClientStatusHTTPError
		}
		return row
	}

	minEventNS := actualStartNS
	if row.ResponseHeaderNS != nil && *row.ResponseHeaderNS > minEventNS {
		minEventNS = *row.ResponseHeaderNS
	}

	// Use the requested response format to measure completion.
	var parsed parse.Response
	if job.req.Stream {
		parsed = parse.SSEResponse(ctx, resp.Body, cfg.Limits, func() int64 {
			return max(time.Since(t0).Nanoseconds(), minEventNS)
		})
	} else {
		parsed = parse.JSONResponse(ctx, resp.Body, cfg.Limits)
	}

	// Keep the end timestamp at or after every observed event.
	endNS := time.Since(t0).Nanoseconds()
	if parsed.LastTextNS != nil && endNS < *parsed.LastTextNS {
		endNS = *parsed.LastTextNS
	}
	row.EndNS = ptrInt64(floorEndNS(endNS, actualStartNS, row))
	row.ClientStatus = parsed.ClientStatus
	row.ProtocolErrorKind = parsed.ProtocolErrorKind
	row.TransportErrorKind = parsed.TransportErrorKind
	row.ErrorCode = redactIfSecret(parsed.ErrorCode, secrets...)
	row.FinishReason = redactIfSecret(parsed.FinishReason, secrets...)
	row.SawDone = parsed.SawDone
	row.SawNonemptyText = parsed.SawNonemptyText
	row.SawTerminalError = parsed.SawTerminalError
	row.FirstTextNS = parsed.FirstTextNS
	row.LastTextNS = parsed.LastTextNS
	row.ContentEventCount = parsed.ContentEventCount
	row.MaxContentGapNS = parsed.MaxContentGapNS
	row.PromptTokens = parsed.PromptTokens
	row.CompletionTokens = parsed.CompletionTokens
	row.Timings = parsed.Timings
	row.ResponseBytes = parsed.ResponseBytes

	// A buffered response that finishes parsing after the drain cutoff must be recorded as timed out.
	if row.ClientStatus == schema.ClientStatusOK && *row.EndNS > drainCutoffNS {
		row.ClientStatus = schema.ClientStatusTimeout
		row.TransportErrorKind = "deadline_exceeded"
	}

	return row
}

// noReplayBody hides Seek/GetBody so net/http cannot silently replay a POST on a stale connection.
type noReplayBody struct {
	r io.Reader
}

// Read streams the original payload without exposing a rewind operation.
func (b noReplayBody) Read(p []byte) (int, error) { return b.r.Read(p) }

// Close satisfies io.ReadCloser for the in-memory payload.
func (noReplayBody) Close() error { return nil }

// newChatRequest disables automatic replay so one arrival sends at most one POST.
func newChatRequest(ctx context.Context, endpointURL, apiKey string, payload []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL, noReplayBody{r: bytes.NewReader(payload)})
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(payload))
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	return req, nil
}

// missedStartRow records a scheduled arrival that never reached the network.
func missedStartRow(runID string, req schema.ScheduledRequest, scheduledNS int64, reason string) schema.ResultRow {
	return schema.ResultRow{
		RunID:             runID,
		ID:                req.ID,
		Caller:            req.Caller,
		IntervalID:        req.IntervalID,
		Workload:          req.Workload,
		PrefixID:          req.PrefixID,
		PassageGroup:      req.PassageGroup,
		Stream:            req.Stream,
		ScheduledNS:       scheduledNS,
		ClientStatus:      schema.ClientStatusMissedStart,
		MissedStartReason: reason,
	}
}

// classifyTransportErr distinguishes the run deadline from network timeouts.
func classifyTransportErr(ctx context.Context, err error) string {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return "canceled"
	}

	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "network_timeout"
	}

	return "transport_error"
}

// redactIfSecret drops a value that contains any configured secret.
func redactIfSecret(value string, secrets ...string) string {
	if value == "" {
		return ""
	}
	for _, secret := range secrets {
		if secret != "" && strings.Contains(value, secret) {
			return ""
		}
	}

	return value
}

// sanitizeRequestID keeps only short, safe identifiers for the result file.
func sanitizeRequestID(value string, secrets ...string) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 128 {
		return ""
	}
	for _, secret := range secrets {
		if secret != "" && strings.Contains(value, secret) {
			return ""
		}
	}
	for _, r := range value {
		isLower := r >= 'a' && r <= 'z'
		isUpper := r >= 'A' && r <= 'Z'
		isDigit := r >= '0' && r <= '9'
		if !isLower && !isUpper && !isDigit && r != '_' && r != '-' && r != '.' && r != ':' {
			return ""
		}
	}

	return value
}

// sanitizeRetryAfter accepts a delay or HTTP date without retaining arbitrary header text.
func sanitizeRetryAfter(value string, secrets ...string) string {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > 64 {
		return ""
	}
	for _, secret := range secrets {
		if secret != "" && strings.Contains(value, secret) {
			return ""
		}
	}
	if n, err := strconv.ParseInt(value, 10, 64); err == nil && n >= 0 {
		return value
	}
	if _, err := http.ParseTime(value); err == nil {
		return value
	}

	return ""
}

// updateMax keeps the highest observed value across concurrent workers.
func updateMax(target *atomic.Int64, value int64) {
	for {
		cur := target.Load()
		if value <= cur || target.CompareAndSwap(cur, value) {
			return
		}
	}
}

// applyTraceFields copies only the connection events observed before the row closed.
func applyTraceFields(row *schema.ResultRow, wroteRequestNS, responseHeaderNS *atomic.Int64, connReused *atomic.Int32) {
	if v := wroteRequestNS.Load(); v >= 0 {
		row.WroteRequestNS = ptrInt64(v)
	}
	if v := responseHeaderNS.Load(); v >= 0 {
		row.ResponseHeaderNS = ptrInt64(v)
	}
	switch connReused.Load() {
	case 0:
		reused := false
		row.ConnReused = &reused
	case 1:
		reused := true
		row.ConnReused = &reused
	}
}

// floorEndNS prevents a request from ending before its latest recorded network event.
func floorEndNS(endNS, actualStartNS int64, row schema.ResultRow) int64 {
	if endNS < actualStartNS {
		endNS = actualStartNS
	}
	if row.WroteRequestNS != nil && endNS < *row.WroteRequestNS {
		endNS = *row.WroteRequestNS
	}
	if row.ResponseHeaderNS != nil && endNS < *row.ResponseHeaderNS {
		endNS = *row.ResponseHeaderNS
	}
	return endNS
}

// resultSink streams rows directly to a sibling temp file when outputDir is set,
// avoiding unbounded in-memory []ResultRow buffering on long runs.
type resultSink struct {
	mu       sync.Mutex
	file     *os.File
	tmpName  string
	bw       *bufio.Writer
	hasher   hash.Hash
	enc      *json.Encoder
	count    int
	firstErr error
	rows     []schema.ResultRow
}

// newResultSink prepares indexed memory storage or a temporary JSONL file.
func newResultSink(outputDir string, expectedCount int) (*resultSink, error) {
	if outputDir == "" {
		return &resultSink{rows: make([]schema.ResultRow, expectedCount)}, nil
	}
	if err := os.MkdirAll(outputDir, 0o755); err != nil {
		return nil, fmt.Errorf("create dir %s: %w", outputDir, err)
	}

	tmp, err := os.CreateTemp(outputDir, ".results-*")
	if err != nil {
		return nil, fmt.Errorf("create temp results file in %s: %w", outputDir, err)
	}
	bw := bufio.NewWriter(tmp)
	hasher := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(bw, hasher))
	enc.SetEscapeHTML(false)

	return &resultSink{
		file:    tmp,
		tmpName: tmp.Name(),
		bw:      bw,
		hasher:  hasher,
		enc:     enc,
	}, nil
}

// record stores a worker result and preserves the first encoding error.
func (s *resultSink) record(index int, row schema.ResultRow) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		s.rows[index] = row
		return
	}
	if s.firstErr != nil {
		return
	}
	if err := s.enc.Encode(row); err != nil {
		s.firstErr = fmt.Errorf("stream result row %q: %w", row.ID, err)
		return
	}
	s.count++
}

// finish returns the result count and digest after publishing any file output.
func (s *resultSink) finish(finalPath string) (int, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// In-memory runs hash the same JSONL representation as file runs.
	if s.file == nil {
		jsonlBytes, err := schema.MarshalJSONL(s.rows)
		if err != nil {
			return 0, "", err
		}
		return len(s.rows), schema.SHA256Hex(jsonlBytes), nil
	}

	// Publish the temporary file only after every buffered row reaches disk.
	tmp := s.file
	tmpName := s.tmpName
	s.file = nil

	if s.firstErr != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return 0, "", s.firstErr
	}
	if err := s.bw.Flush(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return 0, "", fmt.Errorf("flush %s: %w", tmpName, err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return 0, "", fmt.Errorf("close %s: %w", tmpName, err)
	}
	if err := os.Chmod(tmpName, 0o644); err != nil {
		_ = os.Remove(tmpName)
		return 0, "", fmt.Errorf("chmod %s: %w", tmpName, err)
	}
	if err := os.Rename(tmpName, finalPath); err != nil {
		_ = os.Remove(tmpName)
		return 0, "", fmt.Errorf("rename %s to %s: %w", tmpName, finalPath, err)
	}

	return s.count, hex.EncodeToString(s.hasher.Sum(nil)), nil
}

// abort discards unpublished output after a failed run.
func (s *resultSink) abort() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.file == nil {
		return
	}
	_ = s.file.Close()
	_ = os.Remove(s.tmpName)
	s.file = nil
}

func ptrInt64(v int64) *int64 { return &v }

// newRunID combines a timestamp with a random suffix for concurrent runs.
func newRunID() string {
	var raw [4]byte
	_, _ = rand.Read(raw[:])
	return strconv.FormatInt(time.Now().UTC().UnixNano(), 36) + "-" + hex.EncodeToString(raw[:])
}
