"""Measure streaming requests with bounded, closed-loop client concurrency."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import json
import math
import os
import statistics
import sys
import time
import urllib.error
import urllib.request


PAYLOAD = {
    "model": "glm-edge-4b-chat",
    "messages": [{
        "role": "user",
        "content": "Explain why a gateway needs timeouts in three short sentences.",
    }],
    "stream": True,
    "stream_options": {"include_usage": True},
    "max_tokens": 128,
    "temperature": 0,
}
TARGETS = [
    ("direct", "http://127.0.0.1:8081"),
    ("gateway", "http://127.0.0.1:8080"),
]


class MeasurementError(RuntimeError):
    """Retain response identity and elapsed time when a request fails."""

    def __init__(self, sample):
        super().__init__(sample["error"])
        self.sample = sample


def measure(base, api_key=None, timeout=60):
    headers = {"Content-Type": "application/json"}
    if api_key is not None:
        headers["Authorization"] = "Bearer " + api_key

    request = urllib.request.Request(
        base + "/v1/chat/completions",
        data=json.dumps(PAYLOAD).encode(),
        headers=headers,
    )
    started = time.perf_counter()
    first_token = None
    timings = {}
    usage = {}
    done = False
    finish_reason = None
    sample = {"request_id": None, "http_status": None}

    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            sample.update(request_id=response.headers.get("X-Request-ID"),
                          http_status=response.status)
            for line in response:
                if not line.startswith(b"data:"):
                    continue

                data = line[5:].strip()
                if data == b"[DONE]":
                    done = True
                    break

                event = json.loads(data)
                if "error" in event:
                    raise RuntimeError("Backend sent a terminal error event")
                for choice in event.get("choices", []):
                    if choice.get("delta", {}).get("content") and first_token is None:
                        first_token = time.perf_counter()
                    if choice.get("finish_reason") is not None:
                        finish_reason = choice["finish_reason"]
                timings.update(event.get("timings", {}))
                usage.update(event.get("usage") or {})

        if first_token is None or not done:
            raise RuntimeError("Stream did not complete with text and [DONE]")
    except Exception as error:
        if isinstance(error, urllib.error.HTTPError):
            sample.update(request_id=error.headers.get("X-Request-ID"),
                          http_status=error.code,
                          retry_after=error.headers.get("Retry-After"))
            error.close()
            sample["error"] = "HTTPError: HTTP " + str(error.code)
        elif type(error) is RuntimeError:
            sample["error"] = str(error)
        else:
            # Exception text can contain URLs or response fragments. Keep only the type.
            sample["error"] = type(error).__name__
        sample.update(total_ms=(time.perf_counter() - started) * 1000,
                      ttft_ms=None if first_token is None else (first_token - started) * 1000)
        raise MeasurementError(sample) from error

    sample.update(
        ttft_ms=(first_token - started) * 1000,
        total_ms=(time.perf_counter() - started) * 1000,
        backend_decode_tps=timings.get("predicted_per_second"),
        completion_tokens=usage.get("completion_tokens", timings.get("predicted_n")),
        finish_reason=finish_reason,
    )
    return sample


def run_sample(number, name, base, api_key, timeout, started):
    row = {"pair": number, "path": name,
           "started_offset_ms": (time.perf_counter() - started) * 1000}
    try:
        row.update(measure(base, api_key if name == "gateway" else None, timeout))
    except MeasurementError as error:
        row.update(error.sample)
    except Exception as error:
        row.update(error=type(error).__name__,
                   total_ms=(time.perf_counter() - started) * 1000 - row["started_offset_ms"])
    row["finished_offset_ms"] = (time.perf_counter() - started) * 1000
    return row


def run_requests(targets, count, concurrency, api_key, timeout):
    """Keep at most concurrency futures submitted; join all workers before returning."""
    started = time.perf_counter()
    jobs = iter((number, name, base, api_key, timeout, started)
                for number in range(1, count + 1)
                for name, base in (targets if number % 2 else list(reversed(targets))))
    results = []
    if concurrency == 1:
        for job in jobs:
            results.append(run_sample(*job))
    else:
        worker_count = min(concurrency, count * len(targets))
        with ThreadPoolExecutor(max_workers=worker_count) as workers:
            pending = set()
            for _ in range(worker_count):
                pending.add(workers.submit(run_sample, *next(jobs)))
            while pending:
                finished, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in finished:
                    results.append(future.result())
                    job = next(jobs, None)
                    if job is not None:
                        pending.add(workers.submit(run_sample, *job))
    elapsed = time.perf_counter() - started
    if concurrency > 1:
        results.sort(key=lambda row: (row["pair"], row["path"]))
    return results, elapsed


def summarize(name, results):
    rows = [row for row in results if row["path"] == name]
    successes = [row for row in rows if "error" not in row]
    status_counts = {}
    for row in rows:
        status = str(row.get("http_status") or "none")
        status_counts[status] = status_counts.get(status, 0) + 1
    summary = {
        "path": name,
        "requests": len(rows),
        "successes": len(successes),
        "failures": len(rows) - len(successes),
        "http_status_counts": status_counts,
        "rejections_429": sum(row.get("http_status") == 429 for row in rows),
        "completion_tokens": sorted({
            row["completion_tokens"] for row in successes
            if row["completion_tokens"] is not None
        }),
        "finish_reasons": sorted({
            row["finish_reason"] for row in successes
            if row["finish_reason"] is not None
        }),
    }
    for field in ["ttft_ms", "total_ms", "backend_decode_tps", "failure_total_ms"]:
        if field == "failure_total_ms":
            values = sorted(row["total_ms"] for row in rows
                            if "error" in row and row.get("total_ms") is not None)
        else:
            values = sorted(row[field] for row in successes if row[field] is not None)
        summary[field] = {
            "median": statistics.median(values),
            "p95_nearest_rank": values[math.ceil(len(values) * 0.95) - 1],
            "p99_nearest_rank": values[math.ceil(len(values) * 0.99) - 1],
            "min": min(values),
            "max": max(values),
        } if values else None
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--model",
        default=PAYLOAD["model"],
        help="Model ID advertised by /v1/models",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--direct-only", action="store_true",
        help="Measure only llama.cpp, without a gateway or API key",
    )
    mode.add_argument(
        "--gateway-only", action="store_true",
        help="Measure only the gateway; retain request IDs for usage attribution",
    )
    parser.add_argument(
        "--concurrency", type=int, default=1,
        help="Concurrent clients, 1 to 256; above one requires a single target mode",
    )
    parser.add_argument(
        "--max-tokens", type=int, default=128,
        help="Output-token cap per request (default: %(default)s)",
    )
    parser.add_argument(
        "--timeout", type=float, default=60,
        help="Socket-operation timeout in seconds, not a total deadline (default: %(default)s)",
    )
    parser.add_argument(
        "--warmups-per-path", type=int, default=1,
        help="Excluded warm-ups per path; use two for two healthy idle backends",
    )
    parser.add_argument(
        "--requests-per-path", type=int, default=50,
        help="Measured requests per path, excluding warm-ups (default: 50)",
    )
    parser.add_argument(
        "--direct-url", default=TARGETS[0][1],
        help="Direct backend base URL (default: %(default)s)",
    )
    parser.add_argument(
        "--gateway-url", default=TARGETS[1][1],
        help="Gateway base URL (default: %(default)s)",
    )
    args = parser.parse_args()
    if not 1 <= args.concurrency <= 256:
        parser.error("--concurrency must be between 1 and 256")
    if args.concurrency > 1 and not (args.gateway_only or args.direct_only):
        parser.error("Concurrent runs require --gateway-only or --direct-only to avoid shared-load comparisons")
    if args.requests_per_path < 1:
        parser.error("--requests-per-path must be positive")
    if args.max_tokens < 1 or args.warmups_per_path < 1:
        parser.error("--max-tokens and --warmups-per-path must be positive")
    if not math.isfinite(args.timeout) or args.timeout <= 0:
        parser.error("--timeout must be finite and positive")
    PAYLOAD["model"] = args.model
    PAYLOAD["max_tokens"] = args.max_tokens
    targets = [] if args.gateway_only else [("direct", args.direct_url.rstrip("/"))]
    if not args.direct_only:
        targets.append(("gateway", args.gateway_url.rstrip("/")))
    api_key = os.environ.get("API_KEY")
    if not args.direct_only and not api_key:
        parser.error("Set API_KEY to an active gateway key before benchmarking")

    warmups = []
    warmup_started = time.perf_counter()
    for number in range(1, args.warmups_per_path + 1):
        for name, base in targets:
            row = run_sample(number, name, base, api_key, args.timeout, warmup_started)
            warmups.append(row)
            print("Warm-up:", name, row, file=sys.stderr, flush=True)

    warmup_failed = any("error" in row for row in warmups)
    if warmup_failed:
        results, elapsed = [], 0.0
        print("Warm-up failed; measured run skipped", file=sys.stderr, flush=True)
    else:
        results, elapsed = run_requests(targets, args.requests_per_path,
                                       args.concurrency, api_key, args.timeout)
    failures = sum("error" in row for row in results)
    print(f"{len(results)} requests, {failures} failures", file=sys.stderr, flush=True)

    successful = [row for row in results if "error" not in row]
    known_tokens = [row["completion_tokens"] for row in successful
                    if row.get("completion_tokens") is not None]
    report = {
        "payload": PAYLOAD,
        "concurrency": args.concurrency,
        "effective_concurrency": min(args.concurrency, len(results)),
        "load_model": "closed_loop",
        "measured_elapsed_seconds": elapsed,
        "successful_requests_per_second": len(successful) / elapsed if elapsed else None,
        "known_completion_tokens_per_second": sum(known_tokens) / elapsed if elapsed else None,
        "successful_requests_without_token_counts": len(successful) - len(known_tokens),
        "gateway_authentication": None if args.direct_only else "bearer_api_key",
        "targets": dict(targets),
        "warmups_per_path": args.warmups_per_path,
        "socket_timeout_seconds": args.timeout,
        "warmups": warmups,
        "measured_run_skipped": warmup_failed,
        "results": results,
        "summaries": [summarize(name, results) for name, _ in targets],
    }
    print(json.dumps(report, indent=2))
    return 1 if warmup_failed or any("error" in row for row in results) else 0


if __name__ == "__main__":
    sys.exit(main())
