"""Check streaming measurements and benchmark CLI modes without inference servers."""

import contextlib
import io
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import unittest
from unittest import mock

import single_stream


class SingleStreamTests(unittest.TestCase):
    def test_measure_retains_request_id_and_completion(self):
        body = io.BytesIO(
            b'data: {"choices":[{"delta":{"content":"ready"}}]}\n\n'
            b'data: {"choices":[{"finish_reason":"stop"}],'
            b'"timings":{"predicted_n":1,"predicted_per_second":12}}\n\n'
            b'data: [DONE]\n\n'
        )
        body.status = 200
        body.headers = {"X-Request-ID": "measured-request"}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body) as open_request:
            result = single_stream.measure("http://gateway", "private-key", timeout=120)
        self.assertEqual(result["request_id"], "measured-request")
        self.assertEqual(result["completion_tokens"], 1)
        self.assertEqual(result["finish_reason"], "stop")
        self.assertEqual(open_request.call_args.kwargs["timeout"], 120)
        self.assertNotIn("private-key", json.dumps(result))

    def test_completion_throughput_uses_final_usage(self):
        body = io.BytesIO(
            b'data: {"choices":[{"delta":{"content":"ready"}}],'
            b'"timings":{"predicted_n":2},"usage":{"completion_tokens":3}}\n\n'
            b'data: [DONE]\n\n'
        )
        body.status = 200
        body.headers = {}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body):
            result = single_stream.measure("http://gateway")
        self.assertEqual(result["completion_tokens"], 3)

    def test_terminal_error_is_not_success(self):
        body = io.BytesIO(
            b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
            b'event: error\ndata: {"error":{"message":"interrupted"}}\n\n'
            b'data: [DONE]\n\n'
        )
        body.status = 200
        body.headers = {}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body):
            with self.assertRaisesRegex(RuntimeError, "terminal error"):
                single_stream.measure("http://gateway")

    def test_missing_done_is_not_success(self):
        body = io.BytesIO(b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n')
        body.status = 200
        body.headers = {}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body):
            with self.assertRaisesRegex(RuntimeError, "did not complete"):
                single_stream.measure("http://gateway")

    def test_gateway_only_warms_both_backends_and_preserves_failures(self):
        success = {"request_id": "request", "ttft_ms": 10, "total_ms": 100,
                   "backend_decode_tps": 20, "completion_tokens": 2, "finish_reason": "length"}
        output = io.StringIO()
        with (
            mock.patch("sys.argv", ["single_stream.py", "--gateway-only",
                       "--warmups-per-path", "2", "--requests-per-path", "2",
                       "--max-tokens", "32"]),
            mock.patch.dict("os.environ", {"API_KEY": "private-key"}),
            mock.patch.object(single_stream, "PAYLOAD", single_stream.PAYLOAD.copy()),
            mock.patch.object(single_stream, "measure",
                              side_effect=[success, success, success, RuntimeError("incomplete")]) as measure,
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            status = single_stream.main()
        report = json.loads(output.getvalue())
        self.assertEqual(status, 1)
        self.assertEqual(len(report["warmups"]), 2)
        self.assertEqual(report["payload"]["max_tokens"], 32)
        self.assertEqual(report["summaries"][0]["failures"], 1)
        self.assertAlmostEqual(report["known_completion_tokens_per_second"] *
                               report["measured_elapsed_seconds"], 2)
        self.assertTrue(all(call.args[0] == "http://127.0.0.1:8080" for call in measure.call_args_list))
        self.assertNotIn("private-key", output.getvalue())

    def test_original_direct_and_paired_modes(self):
        sample = {"ttft_ms": 10, "total_ms": 100, "backend_decode_tps": 20,
                  "completion_tokens": 2, "finish_reason": "stop"}
        for options, paths in [(["--direct-only"], ["direct"]), ([], ["direct", "gateway"])]:
            output = io.StringIO()
            with (
                self.subTest(options=options),
                mock.patch("sys.argv", ["single_stream.py", "--requests-per-path", "1", *options]),
                mock.patch.dict("os.environ", {"API_KEY": "private-key"}),
                mock.patch.object(single_stream, "PAYLOAD", single_stream.PAYLOAD.copy()),
                mock.patch.object(single_stream, "measure", return_value=sample),
                contextlib.redirect_stdout(output),
                contextlib.redirect_stderr(io.StringIO()),
            ):
                self.assertEqual(single_stream.main(), 0)
            report = json.loads(output.getvalue())
            self.assertEqual([row["path"] for row in report["results"]], paths)
            self.assertEqual(report["warmups_per_path"], 1)
            self.assertEqual(len(report["warmups"]), len(paths))

    def test_concurrent_http_requests_keep_failures_and_bound_workers(self):
        lock = threading.Lock()
        barrier = threading.Barrier(2, timeout=3)
        state = {"active": 0, "peak": 0, "requests": 0}

        class Backend(BaseHTTPRequestHandler):
            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                with lock:
                    state["active"] += 1
                    state["requests"] += 1
                    number = state["requests"]
                    state["peak"] = max(state["peak"], state["active"])
                try:
                    barrier.wait()
                finally:
                    with lock:
                        state["active"] -= 1
                status = 429 if number % 3 == 0 else 200
                self.send_response(status)
                self.send_header("X-Request-ID", f"request-{number}")
                self.send_header("Retry-After", "1")
                self.end_headers()
                if status == 429:
                    self.wfile.write(b'{"error":{"code":"queue_full"}}')
                else:
                    self.wfile.write(
                        b'data: {"choices":[{"delta":{"content":"ready"}}],'
                        b'"timings":{"predicted_n":2,"predicted_per_second":20}}\n\n'
                    )
                    if number != 5:
                        self.wfile.write(b'data: [DONE]\n\n')

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Backend)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_port}"
            rows, elapsed = single_stream.run_requests([("gateway", base)], 8, 2,
                                                       "private-key", 3)
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
        self.assertEqual(state, {"active": 0, "peak": 2, "requests": 8})
        self.assertEqual(len({row["request_id"] for row in rows}), 8)
        self.assertEqual([row["pair"] for row in rows], list(range(1, 9)))
        self.assertGreater(elapsed, 0)
        summary = single_stream.summarize("gateway", rows)
        self.assertEqual(summary["successes"], 5)
        self.assertEqual(summary["failures"], 3)
        self.assertEqual(summary["rejections_429"], 2)
        self.assertEqual(summary["http_status_counts"], {"200": 6, "429": 2})
        self.assertIsNotNone(summary["failure_total_ms"])
        rejected = [row for row in rows if row["http_status"] == 429]
        self.assertTrue(all(row["retry_after"] == "1" for row in rejected))
        self.assertTrue(all(row["total_ms"] >= 0 for row in rows))
        self.assertNotIn("private-key", json.dumps(rows))

    def test_failed_warmup_skips_measurement_and_returns_a_report(self):
        error = single_stream.MeasurementError({"error": "HTTPError: HTTP 503",
                                                "http_status": 503, "request_id": "warmup",
                                                "total_ms": 5, "ttft_ms": None})
        output = io.StringIO()
        with (
            mock.patch("sys.argv", ["single_stream.py", "--gateway-only", "--concurrency", "2"]),
            mock.patch.dict("os.environ", {"API_KEY": "private-key"}),
            mock.patch.object(single_stream, "PAYLOAD", single_stream.PAYLOAD.copy()),
            mock.patch.object(single_stream, "measure", side_effect=error) as measure,
            contextlib.redirect_stdout(output),
            contextlib.redirect_stderr(io.StringIO()),
        ):
            self.assertEqual(single_stream.main(), 1)
        report = json.loads(output.getvalue())
        self.assertTrue(report["measured_run_skipped"])
        self.assertEqual(report["results"], [])
        self.assertEqual(report["warmups"][0]["http_status"], 503)
        self.assertIsNone(report["successful_requests_per_second"])
        measure.assert_called_once()

    def test_network_failures_do_not_expose_exception_text(self):
        with mock.patch.object(single_stream.urllib.request, "urlopen",
                               side_effect=TimeoutError("private-key")):
            with self.assertRaises(single_stream.MeasurementError) as captured:
                single_stream.measure("http://gateway", "private-key")
        sample = captured.exception.sample
        self.assertEqual(sample["error"], "TimeoutError")
        self.assertIsNone(sample["http_status"])
        self.assertIsNone(sample["request_id"])
        self.assertGreaterEqual(sample["total_ms"], 0)
        self.assertNotIn("private-key", json.dumps(sample))

    def test_sequential_pair_order_remains_alternating(self):
        sample = {"ttft_ms": 10, "total_ms": 100, "backend_decode_tps": 20,
                  "completion_tokens": 2, "finish_reason": "stop"}
        with mock.patch.object(single_stream, "measure", return_value=sample) as measure:
            rows, _ = single_stream.run_requests([("direct", "http://direct"),
                                                  ("gateway", "http://gateway")],
                                                 2, 1, "private-key", 60)
        self.assertEqual([row["path"] for row in rows],
                         ["direct", "gateway", "gateway", "direct"])
        self.assertEqual([call.args[1] for call in measure.call_args_list],
                         [None, "private-key", "private-key", None])

    def test_invalid_or_conflicting_options(self):
        for args in [["--gateway-only", "--direct-only"], ["--max-tokens", "0"],
                     ["--warmups-per-path", "0"], ["--timeout", "nan"], ["--timeout", "inf"], ["--concurrency", "0"],
                     ["--concurrency", "257"], ["--concurrency", "2"]]:
            with self.subTest(args=args), mock.patch("sys.argv", ["single_stream.py", *args]):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exited:
                    single_stream.main()
                self.assertEqual(exited.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
