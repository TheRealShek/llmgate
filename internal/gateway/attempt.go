package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/therealshek/llmgate/internal/api"
	"github.com/therealshek/llmgate/internal/auth"
	"github.com/therealshek/llmgate/internal/metrics"
	"github.com/therealshek/llmgate/internal/proxy"
	"github.com/therealshek/llmgate/internal/quota"
	"github.com/therealshek/llmgate/internal/requestlog"
	"github.com/therealshek/llmgate/internal/router"
	"github.com/therealshek/llmgate/internal/store"
	"github.com/therealshek/llmgate/internal/trace"
	"github.com/therealshek/llmgate/internal/usage"
)

type attemptOptions struct {
	prefix     *router.Prefix
	number     int
	excluded   string
	started    time.Time
	waitBudget *router.QueueWaitBudget
}

type attemptResult struct {
	backend      string
	failure      int
	retryable    bool
	admissionErr error
	countingErr  error
}

// forward keeps validation and the request-rate charge outside the attempt loop.
// Each attempt owns a new queue assignment, token reservation, and request ID.
func (h *chatHandler) forward(w http.ResponseWriter, r *http.Request, body []byte, chat chatRequest) {
	delivery := newDeliveryWriter(w, r, h.streamErrorTimeout)
	excluded := ""
	lastFailure := 0

	var waitBudget router.QueueWaitBudget

	// Both attempts use the same digest, even if the first backend fails.
	var prefix *router.Prefix
	if h.prefixAffinity {
		key, _ := auth.Identity(r.Context())
		prefix = chatPrefix(chat.fields, key.ID, time.Now().Add(prefixTimeout))
		detail := "skipped"
		if prefix != nil {
			detail = "hashed"
		}
		trace.Emit(r.Context(), trace.Event{Stage: "prefix", Detail: detail, Value: routingPrefixBytes})
	}

	// Reuse the queue wait budget across both selections.
	for number := 1; number <= h.maxAttempts; number++ {
		trace.Emit(r.Context(), trace.Event{Stage: "attempt", Value: int64(number), Backend: excluded})
		options := attemptOptions{number: number, excluded: excluded, waitBudget: &waitBudget, prefix: prefix}
		if number > 1 {
			options.started = time.Now()
		}

		result := h.attempt(delivery, r, body, chat, options)
		if r.Context().Err() != nil {
			delivery.finishCancellation(r.Context())
			return
		}

		reroutePhase := ""
		if errors.Is(result.admissionErr, router.ErrBackendUnavailable) {
			reroutePhase = "queue"
		} else if errors.Is(result.countingErr, quota.ErrCountingBackendUnavailable) {
			reroutePhase = "prompt_count"
		}

		// A failed selection can switch backends only before the client sees a response.
		if reroutePhase != "" && number < h.maxAttempts && !delivery.committed.Load() {
			excluded = result.backend
			requestlog.Logger(r.Context()).WarnContext(r.Context(), "rerouting chat before inference",
				"backend", excluded, "phase", reroutePhase, "attempt", number+1)

			continue
		}

		if result.countingErr != nil {
			requestlog.Logger(r.Context()).WarnContext(r.Context(), "prompt counting backend unavailable", "backend", result.backend)
			writeQuotaError(delivery, result.countingErr)

			return
		}

		if result.admissionErr != nil {
			if errors.Is(result.admissionErr, router.ErrBackendUnavailable) {
				metrics.NoBackend(r.Context())
			}

			if lastFailure == 0 {
				writeAdmissionError(delivery, result.admissionErr)
			} else {
				writeProxyFailure(delivery, lastFailure)
			}

			return
		}

		if result.failure == 0 {
			return
		}

		lastFailure = result.failure
		// Once proxying starts, only a retryable failure can justify another generation.
		if !result.retryable || delivery.committed.Load() || number == h.maxAttempts {
			if !delivery.final.Load() {
				writeProxyFailure(delivery, lastFailure)
			}

			return
		}

		excluded = result.backend
		requestlog.Logger(r.Context()).WarnContext(
			r.Context(), "attempting chat failover", "backend", excluded, "attempt", number+1,
		)
	}
}

// attempt owns one backend assignment from queue admission through outcome recording.
func (h *chatHandler) attempt(
	w *deliveryWriter,
	r *http.Request,
	body []byte,
	chat chatRequest,
	options attemptOptions,
) (result attemptResult) {
	// Include queue time in admission metrics even when no slot is granted.
	waitStarted := time.Now()

	name, assignment, err := h.routing.AcquireWithPrefix(
		r.Context(), options.excluded, options.waitBudget, options.prefix,
	)
	elapsed := time.Since(waitStarted)
	if h.prefixAffinity && name != "" {
		metrics.PrefixRoute(r.Context(), options.prefix != nil && options.prefix.Preferred)
	}

	metrics.Admission(r.Context(), name, elapsed, err)

	if err != nil {
		return attemptResult{backend: name, admissionErr: err}
	}

	prefill, advice := assignment.Forecast()
	if advice != "" {
		metrics.ShadowChoice(r.Context(), name, advice)
	}
	if predicted, first := assignment.FirstWaitEstimate(); first {
		metrics.FirstWait(r.Context(), name, predicted, elapsed)
	}

	trace.Emit(r.Context(), trace.Event{Stage: "slot", Backend: name, Value: elapsed.Microseconds()})
	// Early exits release here too, but only report the first release.
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		assignment.Release()
		trace.Emit(r.Context(), trace.Event{Stage: "release", Backend: name})
	}
	defer release()

	result.backend = name
	target := h.backends[name]
	metrics.SelectBackend(r.Context(), name)

	upstream := target.NonStreaming
	if chat.stream {
		upstream = target.Streaming
	}

	if upstream == nil {
		_ = api.WriteError(w, http.StatusNotImplemented, api.Error{
			Message: "streaming chat is not configured",
			Type:    "server_error",
			Code:    "streaming_not_supported",
		})

		return result
	}

	if r.Context().Err() != nil {
		return result
	}

	// Require an authenticated key before reserving tokens.
	key, ok := auth.Identity(r.Context())
	if !ok || target.Quota == nil {
		writeQuotaError(w, quota.ErrUnavailable)
		return result
	}

	admission, err := target.Quota.Admit(r.Context(), key, body)
	if r.Context().Err() != nil {
		admission.Permit.Release(r.Context())
		return result
	}

	if err != nil {
		if errors.Is(err, quota.ErrCountingBackendUnavailable) {
			// Counting failed before reservation; release this slot before selecting
			// an alternate, including when a grant raced backend failure detection.
			trace.Emit(r.Context(), trace.Event{Stage: "count_error", Backend: name})
			result.countingErr = err
			return result
		}

		if !errors.Is(err, quota.ErrInvalidRequest) {
			if _, ok := errors.AsType[*quota.Exhausted](err); !ok {
				requestlog.Logger(r.Context()).WarnContext(r.Context(), "token quota admission failed", "key_id", key.ID)
			}
		}

		writeQuotaError(w, err)

		return result
	}

	// Rebuild each attempt from the validated client payload. The previous backend's
	// capped output allowance must not become the next attempt's requested cap.
	requestCtx, cancelRequest := context.WithCancel(r.Context())
	defer cancelRequest()

	captureCtx, outcome := proxy.NewAttempt(requestCtx, options.number < h.maxAttempts && len(h.backends) > 1)
	request := r.Clone(captureCtx)
	request.Body = io.NopCloser(bytes.NewReader(admission.Body))
	request.ContentLength = int64(len(admission.Body))
	request.TransferEncoding = nil
	// Only this admitted body may be sent. Clear any inherited replay of the
	// uncapped client payload.
	request.GetBody = nil

	var model string

	_ = json.Unmarshal(chat.fields["model"], &model)

	// Create a response observer with a unique request ID for this attempt.
	observation, err := target.Usage.Observe(w, request, usage.Request{
		Model:     model,
		Streaming: chat.stream,
		Attempt:   options.number,
		StartedAt: options.started,
		FirstData: func(at time.Time) {
			metrics.FirstData(request.Context(), at)
			trace.Emit(request.Context(), trace.Event{Stage: "first"})
		},
	})
	if err != nil {
		admission.Permit.Release(request.Context())
		if r.Context().Err() != nil {
			return result
		}

		requestlog.Logger(r.Context()).ErrorContext(r.Context(), "usage observer setup failed", "key_id", key.ID)
		_ = api.WriteError(w, http.StatusServiceUnavailable, api.Error{
			Message: "usage recording unavailable",
			Type:    "server_error",
			Code:    "usage_unavailable",
		})

		return result
	}

	finishInference := metrics.BeginInference(request.Context(), chat.stream)
	returned := false

	defer func() {
		recovered := recover()

		if (recovered == nil || recovered == http.ErrAbortHandler) && w.failed.Load() {
			recovered = http.ErrAbortHandler
		}

		// SSE can carry a terminal error after response commitment. JSON must abort
		// an incomplete body; writing a second JSON error would corrupt the response.
		// Non-success responses may carry an encoded error body. Never append SSE to it.
		streamResponse := chat.stream && outcome.UpstreamStatus() < 300
		incomplete := recovered == nil && returned && streamResponse && !observation.StreamTerminated()

		aborted := recovered == http.ErrAbortHandler || incomplete
		if aborted && streamResponse && w.final.Load() && request.Context().Err() == nil {
			contentType, _, _ := mime.ParseMediaType(w.Header().Get("Content-Type"))
			if contentType == "text/event-stream" {
				returned = false
				recovered = http.ErrAbortHandler
				if w.terminalError(request.Context()) {
					recovered = nil
				}
			}
		}

		// Classify before releasing the slot so queued work sees an opened circuit.
		finishCtx := request.Context()
		if w.failed.Load() {
			// Canceling the upstream after a failed flush must not mask interrupted delivery.
			finishCtx = r.Context()
			returned = false
		}

		record := observation.Finish(finishCtx, returned)
		sample := observation.EngineSample()
		var actual time.Duration
		// Ignore empty and implausibly long engine reports before duration conversion.
		hasInput := sample != nil && (sample.Cached > 0 || sample.Evaluated > 0)
		if hasInput && sample.PrefillMS > 0 && sample.PrefillMS < float64(time.Hour/time.Millisecond) {
			actual = time.Duration(sample.PrefillMS * float64(time.Millisecond))
		}
		if status := outcome.UpstreamStatus(); status >= 200 {
			record.HTTPStatus = status
		}

		if finishCtx.Err() == nil {
			successStatus := record.HTTPStatus >= 200 && record.HTTPStatus < 300
			backendError := observation.BackendError() || record.Status == store.UsageFailed
			prematureEOF := incomplete && !observation.DeliveryFailed()

			// A failed downstream flush can cancel a pending upstream read.
			transportFailed := request.Context().Err() == nil && outcome.BackendFailed()
			switch {
			case transportFailed || record.HTTPStatus >= 500,
				successStatus && (backendError || prematureEOF):
				assignment.RecordOutcome(router.InferenceFailed)
			case record.Status == store.UsageCompleted:
				if actual > 0 && assignment.PrefixPrediction() != "" {
					assignment.RecordPrefill(actual, sample.Cached >= sample.Evaluated)
				}
				assignment.RecordOutcome(router.InferenceSucceeded)
			}
		}

		finishInference()
		trace.Emit(request.Context(), trace.Event{
			Stage:  "result",
			Detail: string(record.Status),
			Value:  int64(record.HTTPStatus),
		})
		release()

		if record.Status == store.UsageCompleted {
			if prefill > 0 && actual > 0 {
				metrics.PrefillEstimate(finishCtx, name, prefill, actual)
			}
			metrics.CompletedInference(finishCtx, name, record.PromptTokens, record.CompletionTokens, sample, assignment.PrefixPrediction())
			report := trace.Event{Stage: "reuse", Backend: name, Detail: "unavailable"}
			if hasInput {
				report.Detail = "reported"
				report.Value = sample.Cached
				report.Extra = sample.Evaluated
			}
			trace.Emit(request.Context(), report)
			if assignment.PrefixPrediction() != "" {
				trace.Emit(request.Context(), trace.Event{Stage: "prefill_actual", Backend: name, Value: actual.Microseconds()})
			}
		}

		// Classify first, then stop the completed attempt independently of the client.
		// Cancellation does not acknowledge that remote GPU work has already stopped.
		cancelRequest()

		// Best-effort usage log in Postgres; settle the Redis reservation from the observed outcome.
		target.Usage.Write(request.Context(), record)
		admission.Permit.Finish(request.Context(), record)

		if recovered != nil {
			panic(recovered)
		}
	}()

	// Observe only bytes accepted by the downstream writer.
	defer w.watch(request.Context(), cancelRequest)()
	if request.Context().Err() == nil {
		trace.Emit(request.Context(), trace.Event{Stage: "generate", Backend: name})
		upstream.ServeHTTP(observation.Writer(), request)
	}

	returned = true
	result.failure, result.retryable = outcome.Failure()
	result.retryable = result.retryable && request.Context().Err() == nil

	return result
}

// writeProxyFailure sends the final upstream failure when no retry remains.
func writeProxyFailure(w http.ResponseWriter, status int) {
	_ = api.WriteError(w, status, api.Error{
		Message: "upstream request failed",
		Type:    "server_error",
		Code:    "upstream_error",
	})
}

// deliveryWriter observes commitment without buffering responses. Even an
// informational header or explicit flush prevents retry. ReverseProxy may flush
// on a timer, but stops pending flushes before returning, so watch can safely
// clear the attempt callbacks after ServeHTTP returns.
type deliveryWriter struct {
	http.ResponseWriter
	committed atomic.Bool
	requestID string
	final     atomic.Bool
	failed    atomic.Bool
	timeout   time.Duration
	start     func() (func(), error)
	cancel    context.CancelFunc
}

func newDeliveryWriter(w http.ResponseWriter, r *http.Request, timeout time.Duration) *deliveryWriter {
	return &deliveryWriter{ResponseWriter: w, requestID: requestlog.ID(r.Context()), timeout: timeout}
}

// watch binds delivery only while proxying. Join each cancellation callback
// before clearing its deadline so it cannot affect a later write or request.
func (w *deliveryWriter) watch(ctx context.Context, cancel context.CancelFunc) func() {
	w.cancel = cancel
	w.start = func() (func(), error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		finish, err := w.deadline(ctx)
		if errors.Is(err, http.ErrNotSupported) {
			return func() {}, nil
		}
		if err != nil {
			w.fail()
		}

		return finish, err
	}

	return func() {
		w.start = nil
		w.cancel = nil
	}
}

// deadline bounds one client operation and returns a function that clears its deadline.
func (w *deliveryWriter) deadline(ctx context.Context) (func(), error) {
	controller := http.NewResponseController(w.ResponseWriter)
	if w.timeout <= 0 {
		return nil, http.ErrNotSupported
	}

	if err := controller.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
		return nil, err
	}

	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = controller.SetWriteDeadline(time.Now())
	})

	return func() {
		if !stop() {
			<-done
		}
		_ = controller.SetWriteDeadline(time.Time{})
	}, nil
}

// finishCancellation aborts the connection if delivery failed before cancellation.
func (w *deliveryWriter) finishCancellation(_ context.Context) {
	if w.failed.Load() {
		panic(http.ErrAbortHandler)
	}
}

// terminalError bypasses the observer and shares one budget across both operations.
func (w *deliveryWriter) terminalError(ctx context.Context) bool {
	finish, err := w.deadline(ctx)
	if err != nil {
		return false
	}
	defer finish()

	event := "\n\nevent: error\n" +
		`data: {"error":{"message":"upstream stream interrupted","type":"server_error","code":"upstream_error"}}` + "\n\n"

	_, err = io.WriteString(w.ResponseWriter, event)
	return err == nil && http.NewResponseController(w.ResponseWriter).Flush() == nil
}

// ReverseProxy ignores flush errors. Cancel the upstream read and prevent a
// second blocked operation after either kind of downstream failure.
func (w *deliveryWriter) fail() {
	w.failed.Store(true)
	if w.cancel != nil {
		w.cancel()
	}
}

// begin refuses further writes after a delivery failure and starts the current write budget.
func (w *deliveryWriter) begin() (func(), error) {
	if w.failed.Load() {
		return nil, io.ErrClosedPipe
	}

	if w.start == nil {
		return func() {}, nil
	}

	return w.start()
}

// Unwrap lets response controllers reach the underlying connection.
func (w *deliveryWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// WriteHeader disables retries even for informational responses.
func (w *deliveryWriter) WriteHeader(status int) {
	finish, err := w.begin()
	if err != nil {
		return
	}
	defer finish()

	w.commit(status)
}

// commit blocks replay on the first header, including an informational response.
func (w *deliveryWriter) commit(status int) {
	w.committed.Store(true)

	if (status >= 200 || status == http.StatusSwitchingProtocols) && !w.final.Swap(true) {
		// ReverseProxy clears the header map after forwarding informational responses.
		// Restore the gateway identity when the final response is committed.
		if w.requestID != "" {
			w.Header().Set("X-Request-ID", w.requestID)
		}
	}

	w.ResponseWriter.WriteHeader(status)
}

// Write commits an implicit success before forwarding the first body bytes.
func (w *deliveryWriter) Write(data []byte) (int, error) {
	finish, err := w.begin()
	if err != nil {
		return 0, err
	}
	defer finish()

	if !w.final.Load() {
		w.commit(http.StatusOK)
	}

	n, err := w.ResponseWriter.Write(data)
	if err != nil {
		w.fail()
	}

	return n, err
}

// FlushError commits headers before flushing and propagates delivery failures.
func (w *deliveryWriter) FlushError() error {
	finish, err := w.begin()
	if err != nil {
		return err
	}
	defer finish()

	if !w.final.Load() {
		w.commit(http.StatusOK)
	}

	err = http.NewResponseController(w.ResponseWriter).Flush()
	if err != nil {
		w.fail()
	}

	return err
}

// Flush supports handlers that only recognize http.Flusher.
func (w *deliveryWriter) Flush() { _ = w.FlushError() }
