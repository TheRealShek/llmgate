package parse

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/therealshek/llmgate/internal/eval/schema"
)

func TestErrorCode(t *testing.T) {
	cases := []struct {
		name string
		body string
		max  int64
		want string
	}{
		{name: "valid code", body: `{"error":{"message":"secret text","type":"rate_limit_error","code":"queue_full"}}`, max: 1024, want: "queue_full"},
		{name: "missing code", body: `{"error":{"message":"raw detail"}}`, max: 1024, want: ""},
		{name: "unsafe characters dropped", body: `{"error":{"code":"bad code; rm -rf"}}`, max: 1024, want: ""},
		{name: "exceeds max bytes", body: `{"error":{"code":"queue_full"}}`, max: 10, want: ""},
		{name: "non-json body", body: `<html>503</html>`, max: 1024, want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ErrorCode(strings.NewReader(tc.body), tc.max); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestJSONResponse(t *testing.T) {
	// Ensures usage is never synthesized from llama.cpp timings.
	noUsage := `{
		"choices": [{"message": {"content": "hello"}, "finish_reason": "stop"}],
		"timings": {"prompt_n": 12, "cache_n": 4, "predicted_n": 5, "predicted_per_second": 50.0}
	}`
	res := JSONResponse(context.Background(), strings.NewReader(noUsage), DefaultLimits())
	if res.ClientStatus != schema.ClientStatusOK || !res.SawNonemptyText || res.FinishReason != "stop" {
		t.Fatalf("unexpected ok result: %+v", res)
	}
	if res.PromptTokens != nil || res.CompletionTokens != nil {
		t.Fatalf("expected nil usage when backend omitted usage, got prompt=%v completion=%v", res.PromptTokens, res.CompletionTokens)
	}
	if res.Timings == nil || res.Timings.PredictedN == nil || *res.Timings.PredictedN != 5 || res.Timings.CacheN == nil || *res.Timings.CacheN != 4 {
		t.Fatalf("expected timings preserved separately: %+v", res.Timings)
	}

	tooBig := JSONResponse(context.Background(), strings.NewReader(noUsage), Limits{MaxResponseBytes: 16})
	if tooBig.ClientStatus != schema.ClientStatusProtocolError || tooBig.ProtocolErrorKind != "response_too_large" {
		t.Fatalf("expected response_too_large, got %+v", tooBig)
	}

	multi := `{
		"choices": [
			{"index": 0, "message": {"content": "partial"}, "finish_reason": "length"},
			{"index": 1, "message": {"content": ""}, "finish_reason": "stop"}
		]
	}`
	multiRes := JSONResponse(context.Background(), strings.NewReader(multi), DefaultLimits())
	if multiRes.ClientStatus != schema.ClientStatusProtocolError || multiRes.ProtocolErrorKind != "multiple_choices" {
		t.Fatalf("expected multiple_choices, got %+v", multiRes)
	}

	badFinish := `{"choices": [{"message": {"content": "ok"}, "finish_reason": "lg_secret_key"}]}`
	badFinishRes := JSONResponse(context.Background(), strings.NewReader(badFinish), DefaultLimits())
	if badFinishRes.ClientStatus != schema.ClientStatusProtocolError || badFinishRes.ProtocolErrorKind != "invalid_finish_reason" || badFinishRes.FinishReason != "" {
		t.Fatalf("expected invalid_finish_reason with empty FinishReason, got %+v", badFinishRes)
	}
}

func TestSSEResponse(t *testing.T) {
	makeClock := func(step int64) func() int64 {
		var t int64
		return func() int64 {
			t += step
			return t
		}
	}

	t.Run("valid stream with BOM, CRLF, role-only delta, multiline data, usage-only event", func(t *testing.T) {
		stream := "\xef\xbb\xbf: keepalive\r\n\r\n" +
			"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\r\n\r\n" +
			"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\r\n" +
			"data: \"finish_reason\":null}]}\r\n\r\n" +
			"data: {\"choices\":[{\"delta\":{\"content\":\" there\"},\"finish_reason\":\"stop\"}]}\r\n\r\n" +
			"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":3},\"timings\":{\"prompt_n\":10,\"cache_n\":6,\"predicted_n\":3}}\r\n\r\n" +
			"data: [DONE]\r\n\r\n"

		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(100))
		if res.ClientStatus != schema.ClientStatusOK || !res.SawDone || !res.SawNonemptyText || res.FinishReason != "stop" {
			t.Fatalf("unexpected SSE result: %+v", res)
		}
		if res.ContentEventCount != 2 || res.FirstTextNS == nil || *res.FirstTextNS != 100 || res.LastTextNS == nil || *res.LastTextNS != 200 {
			t.Fatalf("unexpected content event timing: %+v", res)
		}
		if res.MaxContentGapNS == nil || *res.MaxContentGapNS != 100 {
			t.Fatalf("expected max gap 100ns, got %v", res.MaxContentGapNS)
		}
		if res.PromptTokens == nil || *res.PromptTokens != 10 || res.CompletionTokens == nil || *res.CompletionTokens != 3 {
			t.Fatalf("unexpected usage: prompt=%v completion=%v", res.PromptTokens, res.CompletionTokens)
		}
		if res.Timings == nil || res.Timings.CacheN == nil || *res.Timings.CacheN != 6 {
			t.Fatalf("unexpected timings: %+v", res.Timings)
		}
	})

	t.Run("bare CR line endings parse identically", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\r\rdata: [DONE]\r\r"
		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(25))
		if res.ClientStatus != schema.ClientStatusOK || !res.SawDone || !res.SawNonemptyText || res.FinishReason != "stop" {
			t.Fatalf("unexpected bare CR result: %+v", res)
		}
	})

	t.Run("event error after text and finish_reason length stays failure with finish_reason preserved", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"length\"}]}\n\n" +
			"event: error\n" +
			"data: {\"error\":{\"code\":\"upstream_error\",\"message\":\"dropped\"}}\n\n" +
			"data: [DONE]\n\n"

		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(50))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "terminal_error" {
			t.Fatalf("expected terminal_error, got %+v", res)
		}
		if !res.SawTerminalError || !res.SawNonemptyText || res.FinishReason != "length" || res.ErrorCode != "upstream_error" {
			t.Fatalf("lost failure metadata: %+v", res)
		}
	})

	t.Run("missing DONE fails", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "missing_done" {
			t.Fatalf("expected missing_done, got %+v", res)
		}
	})

	t.Run("truncated trailing line fails", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}"
		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "truncated_line" {
			t.Fatalf("expected truncated_line, got %+v", res)
		}
	})

	t.Run("oversized line fails", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"1234567890\"}}]}\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), Limits{MaxSSELineBytes: 12}, makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "line_too_large" {
			t.Fatalf("expected line_too_large, got %+v", res)
		}
	})

	t.Run("oversized response fails", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"1234567890\"}}]}\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), Limits{MaxResponseBytes: 12}, makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "response_too_large" {
			t.Fatalf("expected response_too_large, got %+v", res)
		}
	})

	t.Run("oversized event fails", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"1234567890\"}}]}\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), Limits{MaxSSEEventBytes: 12}, makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "event_too_large" {
			t.Fatalf("expected event_too_large, got %+v", res)
		}
	})

	t.Run("conflicting finish reasons fail", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"length\"}]}\n\n" +
			"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
			"data: [DONE]\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "conflicting_finish_reason" {
			t.Fatalf("expected conflicting_finish_reason, got %+v", res)
		}
	})

	t.Run("multiple choices in one SSE event fail", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}},{\"index\":1,\"delta\":{\"content\":\"alt\"}}]}\n\n" +
			"data: [DONE]\n\n"
		res := SSEResponse(context.Background(), strings.NewReader(stream), DefaultLimits(), makeClock(10))
		if res.ClientStatus != schema.ClientStatusProtocolError || res.ProtocolErrorKind != "multiple_choices" {
			t.Fatalf("expected multiple_choices, got %+v", res)
		}
	})

	t.Run("bare CR DONE on open pipe returns without waiting for EOF", func(t *testing.T) {
		pr, pw := io.Pipe()
		defer func() { _ = pw.Close() }()

		doneCh := make(chan Response, 1)
		go func() {
			doneCh <- SSEResponse(context.Background(), pr, DefaultLimits(), makeClock(10))
		}()

		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\r\rdata: [DONE]\r\r"
		if _, err := io.WriteString(pw, stream); err != nil {
			t.Fatalf("write stream: %v", err)
		}

		select {
		case res := <-doneCh:
			if res.ClientStatus != schema.ClientStatusOK || !res.SawDone || !res.SawNonemptyText || res.FinishReason != "stop" {
				t.Fatalf("unexpected bare CR pipe result: %+v", res)
			}
			if res.ResponseBytes != int64(len(stream)) {
				t.Fatalf("ResponseBytes=%d, want %d", res.ResponseBytes, len(stream))
			}
		case <-time.After(time.Second):
			t.Fatal("SSEResponse blocked waiting for EOF or newline after bare-CR [DONE]")
		}
	})

	t.Run("trailing bytes after DONE do not trigger response_too_large", func(t *testing.T) {
		valid := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
		trailing := strings.Repeat("x", 1024)

		pr, pw := io.Pipe()
		defer func() { _ = pw.Close() }()

		doneCh := make(chan Response, 1)
		go func() {
			doneCh <- SSEResponse(context.Background(), pr, Limits{MaxResponseBytes: int64(len(valid))}, makeClock(10))
		}()

		if _, err := io.WriteString(pw, valid+trailing); err != nil {
			t.Fatalf("write stream: %v", err)
		}

		select {
		case res := <-doneCh:
			if res.ClientStatus != schema.ClientStatusOK || !res.SawDone {
				t.Fatalf("expected ok after [DONE] with trailing bytes, got %+v", res)
			}
			if res.ResponseBytes != int64(len(valid)) {
				t.Fatalf("ResponseBytes=%d, want %d", res.ResponseBytes, len(valid))
			}
		case <-time.After(time.Second):
			t.Fatal("SSEResponse blocked after [DONE] with trailing bytes")
		}
	})

	t.Run("CRLF DONE enforces exact MaxResponseBytes boundary", func(t *testing.T) {
		stream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n"

		exact := SSEResponse(context.Background(), strings.NewReader(stream), Limits{MaxResponseBytes: int64(len(stream))}, makeClock(10))
		if exact.ClientStatus != schema.ClientStatusOK || !exact.SawDone {
			t.Fatalf("expected ok at exact CRLF limit, got %+v", exact)
		}
		if exact.ResponseBytes != int64(len(stream)) {
			t.Fatalf("ResponseBytes=%d, want %d", exact.ResponseBytes, len(stream))
		}

		over := SSEResponse(context.Background(), strings.NewReader(stream), Limits{MaxResponseBytes: int64(len(stream) - 1)}, makeClock(10))
		if over.ClientStatus != schema.ClientStatusProtocolError || over.ProtocolErrorKind != "response_too_large" {
			t.Fatalf("expected response_too_large one byte over CRLF limit, got %+v", over)
		}
	})
}
