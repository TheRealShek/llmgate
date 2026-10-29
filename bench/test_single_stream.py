"""Check streaming measurements and benchmark CLI modes without inference servers."""

import contextlib
import io
import json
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
        body.headers = {"X-Request-ID": "measured-request"}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body) as open_request:
            result = single_stream.measure("http://gateway", "private-key", timeout=120)
        self.assertEqual(result["request_id"], "measured-request")
        self.assertEqual(result["completion_tokens"], 1)
        self.assertEqual(result["finish_reason"], "stop")
        self.assertEqual(open_request.call_args.kwargs["timeout"], 120)
        self.assertNotIn("private-key", json.dumps(result))

    def test_terminal_error_is_not_success(self):
        body = io.BytesIO(
            b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n'
            b'event: error\ndata: {"error":{"message":"interrupted"}}\n\n'
            b'data: [DONE]\n\n'
        )
        body.headers = {}
        with mock.patch.object(single_stream.urllib.request, "urlopen", return_value=body):
            with self.assertRaisesRegex(RuntimeError, "terminal error"):
                single_stream.measure("http://gateway")

    def test_missing_done_is_not_success(self):
        body = io.BytesIO(b'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n')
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

    def test_invalid_or_conflicting_options(self):
        for args in [["--gateway-only", "--direct-only"], ["--max-tokens", "0"],
                     ["--warmups-per-path", "0"], ["--timeout", "nan"], ["--timeout", "inf"]]:
            with self.subTest(args=args), mock.patch("sys.argv", ["single_stream.py", *args]):
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exited:
                    single_stream.main()
                self.assertEqual(exited.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
