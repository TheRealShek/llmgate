"""Kill a disposable CPU backend with queued chats, using a separately owned GPU server.

Requires the isolated GPU-reuse Compose topology documented in manual testing.
Only a backend-cpu container labeled with --project and restart=no may be killed.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import threading
import time
import urllib.error
import urllib.request


PROMPT = "Count upwards, one integer per line, starting at 1. Continue to at least 200. Do not add commentary."


def command(args):
    result = subprocess.run(args, capture_output=True, text=True, timeout=90)
    if result.returncode:
        raise RuntimeError("Command failed: " + args[0])
    return result.stdout.strip()


def inspect(container):
    return json.loads(command(["docker", "inspect", container]))[0]


def kill_cpu(container, project):
    info = inspect(container)
    labels = info["Config"]["Labels"]
    if (labels.get("com.docker.compose.project") != project or
            labels.get("com.docker.compose.service") != "backend-cpu" or
            info["HostConfig"]["RestartPolicy"]["Name"] != "no"):
        raise RuntimeError("Refusing to kill a container outside the disposable CPU service")
    command(["docker", "kill", "--signal", "KILL", container])
    return inspect(container)["State"]["ExitCode"]


def until(description, predicate, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.1)
    raise RuntimeError("Timed out: " + description)


class Chat:
    def __init__(self, name, base, secret, streaming, max_tokens):
        self.name = name
        self.base = base
        self.secret = secret
        self.streaming = streaming
        self.max_tokens = max_tokens
        self.first_content = threading.Event()
        self.done = threading.Event()
        self.cancel = threading.Event()
        self.result = {"name": name, "streaming": streaming, "max_tokens": max_tokens,
                       "request_id": None, "http_status": None,
                       "done_marker": False, "terminal_error": False,
                       "client_canceled": False}
        self.thread = threading.Thread(target=self.run, name=name)

    def start(self):
        self.thread.start()
        return self

    def run(self):
        started = time.monotonic()
        payload = {"model": "glm-edge-4b-chat", "messages": [{"role": "user", "content": PROMPT}],
                   "stream": self.streaming, "max_tokens": self.max_tokens, "temperature": 0}
        if self.streaming:
            payload["stream_options"] = {"include_usage": True}
        request = urllib.request.Request(
            self.base + "/v1/chat/completions", data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json", "Authorization": "Bearer " + self.secret})
        try:
            with urllib.request.urlopen(request, timeout=45) as response:
                self.result.update(request_id=response.headers.get("X-Request-ID"),
                                   http_status=response.status)
                if not self.streaming:
                    body = json.load(response)
                    self.result["has_choices"] = bool(body.get("choices"))
                    self.result["usage"] = body.get("usage")
                else:
                    for line in response:
                        if self.cancel.is_set():
                            self.result["client_canceled"] = True
                            break
                        if not line.startswith(b"data:"):
                            continue
                        data = line[5:].strip()
                        if data == b"[DONE]":
                            self.result["done_marker"] = True
                            break
                        event = json.loads(data)
                        if event.get("error"):
                            self.result["terminal_error"] = True
                        if any(choice.get("delta", {}).get("content") for choice in event.get("choices", [])):
                            self.first_content.set()
        except urllib.error.HTTPError as error:
            self.result.update(http_status=error.code,
                               request_id=error.headers.get("X-Request-ID"))
            error.close()
        except Exception as error:
            self.result["transport_error"] = type(error).__name__
        finally:
            self.result["elapsed_ms"] = (time.monotonic() - started) * 1000
            self.done.set()

    def finish(self):
        if not self.done.wait(25):
            raise RuntimeError("Request did not finish: " + self.name)
        self.thread.join()
        return self.result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--env-file", required=True)
    parser.add_argument("-f", "--compose-file", action="append", required=True)
    parser.add_argument("--gpu-container", default="llmgate-learning-backend-1")
    parser.add_argument("--gateway-url", default="http://127.0.0.1:18092")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    compose = ["docker", "compose", "-p", args.project, "--env-file", args.env_file]
    for filename in args.compose_file:
        compose += ["-f", filename]
    cpu = command(compose + ["ps", "-q", "backend-cpu"])
    gateway = command(compose + ["ps", "-q", "gateway"])
    postgres = command(compose + ["ps", "-q", "postgres"])
    redis = command(compose + ["ps", "-q", "redis"])
    network = args.project + "_default"
    gateway_info = inspect(gateway)
    assert set(gateway_info["NetworkSettings"]["Networks"]) == {network}, "Storage network is not isolated"
    assert inspect(args.gpu_container)["Config"]["Labels"].get("com.docker.compose.project") != args.project
    assert network in inspect(args.gpu_container)["NetworkSettings"]["Networks"]
    settings = dict(item.split("=", 1) for item in gateway_info["Config"]["Env"])
    backends = json.loads(settings["GATEWAY_BACKENDS"])
    assert [backend["name"] for backend in backends] == ["backend-cpu", "backend-gpu"], "CPU must be first for controlled queue placement"
    assert backends[1]["url"] == "http://reused-gpu:8080"
    secret = json.loads(command(compose + ["exec", "-T", "gateway", "llmgate", "key-create",
                                         "-name", "queued-kill-check", "-requests-per-min", "6000",
                                         "-tokens-per-day", "1000000"]))
    chats = []
    report = {"started_at_utc": datetime.now(timezone.utc).isoformat(),
              "project": args.project, "checks": {}, "snapshots": {}, "events": []}
    for name in ["internal/backend/registry.go", "internal/router/router.go", "internal/router/circuit.go",
                 "internal/queue/queue.go", "internal/gateway/attempt.go", "internal/quota/counter.go",
                 "internal/quota/error.go", "bench/queued_failover_check.py"]:
        report.setdefault("source_sha256", {})[name] = hashlib.sha256(Path(name).read_bytes()).hexdigest()
    report["source_commit"] = command(["git", "rev-parse", "HEAD"])
    report["source_uncommitted"] = True
    report["test_settings"] = {name: settings.get(name) for name in [
        "GATEWAY_BACKENDS", "GATEWAY_BACKEND_QUEUE_TIMEOUT", "GATEWAY_BACKEND_HEALTH_INTERVAL",
        "GATEWAY_BACKEND_HEALTH_FAILURES", "GATEWAY_BACKEND_HEALTH_SUCCESSES", "GATEWAY_READINESS_TIMEOUT",
        "GATEWAY_UPSTREAM_TIMEOUT", "GATEWAY_UPSTREAM_HEADER_TIMEOUT", "GATEWAY_QUOTA_COUNT_TIMEOUT",
        "GATEWAY_QUOTA_REDIS_TIMEOUT"]}
    report["containers"] = {}
    for name, container in [("gateway", gateway), ("cpu", cpu), ("gpu", args.gpu_container)]:
        info = inspect(container)
        report["containers"][name] = {"image": info["Image"], "command": info["Config"]["Cmd"],
                                      "device_requests": info["HostConfig"]["DeviceRequests"]}

    def new_chat(name, streaming=False, tokens=8):
        chat = Chat(name, args.gateway_url, secret["api_key"], streaming, tokens)
        chats.append(chat)
        return chat.start()

    def snapshot():
        with urllib.request.urlopen(args.gateway_url + "/v1/metrics", timeout=3) as response:
            lines = response.read().decode().splitlines()
        return {line.rsplit(" ", 1)[0]: float(line.rsplit(" ", 1)[1]) for line in lines
                if line.startswith(("gateway_queue_depth{", "gateway_active_streams{", "gateway_rejected_total{"))}

    def metric(state, family, backend):
        return state[f'{family}{{backend="{backend}"}}']

    def queued(cpu_count, gpu_count):
        state = snapshot()
        return (metric(state, "gateway_queue_depth", "backend-cpu") == cpu_count and
                metric(state, "gateway_queue_depth", "backend-gpu") == gpu_count)

    def health(name, healthy):
        logs = subprocess.run(["docker", "logs", gateway], capture_output=True, text=True, check=True)
        states = []
        for line in (logs.stdout + logs.stderr).splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("msg") == "backend health changed" and event.get("backend") == name:
                states.append(event["healthy"])
        return bool(states) and states[-1] == healthy

    def gpu_network(connect):
        attached = network in inspect(args.gpu_container)["NetworkSettings"]["Networks"]
        if connect and not attached:
            command(["docker", "network", "connect", "--alias", "reused-gpu", network, args.gpu_container])
        elif not connect and attached:
            command(["docker", "network", "disconnect", network, args.gpu_container])

    def cpu_kill(label):
        report["events"].append({"event": label, "at_utc": datetime.now(timezone.utc).isoformat(),
                                  "exit_code": kill_cpu(cpu, args.project)})
        assert report["events"][-1]["exit_code"] == 137

    def complete(chat):
        result = chat.finish()
        assert result["http_status"] == 200 and not result.get("transport_error") and not result["terminal_error"], result["name"]
        assert result["done_marker"] if chat.streaming else result["has_choices"]
        return result

    try:
        until("both backends healthy", lambda: health("backend-cpu", True) and health("backend-gpu", True))
        warmup_one = new_chat("warmup-one", tokens=4)
        complete(warmup_one)
        warmup_two = new_chat("warmup-two", tokens=4)
        complete(warmup_two)
        warmup_routes = {}

        def warmups_delivered():
            nonlocal warmup_routes
            sql = ("SELECT COALESCE(json_agg(row_to_json(x)), '[]'::json) FROM "
                   "(SELECT request_id,backend FROM usage WHERE key_id=" + str(int(secret["id"])) + ") x;")
            rows = json.loads(command(["docker", "exec", postgres, "psql", "-U", "llmgate", "-d", "llmgate", "-At", "-c", sql]))
            warmup_routes = {row["request_id"]: row["backend"] for row in rows}
            return warmup_two.result["request_id"] in warmup_routes

        until("warm-up backend attribution", warmups_delivered)
        assert set(warmup_routes.values()) == {"backend-cpu", "backend-gpu"}
        if warmup_routes[warmup_two.result["request_id"]] == "backend-cpu":
            request = urllib.request.Request(args.gateway_url + "/v1/models",
                                             headers={"Authorization": "Bearer " + secret["api_key"]})
            with urllib.request.urlopen(request, timeout=5) as response:
                assert response.status == 200
                response.read()
        report["warmup_backends"] = warmup_routes
        active_cpu = new_chat("active-cpu-killed", True, 512)
        assert active_cpu.first_content.wait(20), "CPU inference never started"
        active_gpu = new_chat("active-gpu-canceled", True, 512)
        assert active_gpu.first_content.wait(20), "GPU inference never started"
        queued_json = new_chat("queued-json-rerouted")
        until("JSON queued on CPU", lambda: queued(1, 0))
        filler = new_chat("gpu-queue-filler")
        until("GPU queue balanced", lambda: queued(1, 1))
        queued_sse = new_chat("queued-sse-rerouted", True)
        until("JSON and SSE queued on CPU", lambda: queued(2, 1))
        report["snapshots"]["before_cpu_kill"] = snapshot()
        cpu_kill("CPU SIGKILL with JSON/SSE queued")
        until("both CPU waiters moved to GPU", lambda: queued(0, 3))
        report["snapshots"]["after_reroute_before_gpu_release"] = snapshot()
        active_gpu.cancel.set()
        active_gpu.finish()
        complete(filler)
        complete(queued_json)
        complete(queued_sse)
        killed = active_cpu.finish()
        assert killed["terminal_error"] and not killed["done_marker"]
        report["checks"]["queued_json_and_sse_move_to_gpu"] = "passed"
        report["checks"]["committed_cpu_stream_ends_with_error"] = "passed"
        print("Real CPU kill: queued JSON/SSE completed on GPU; committed CPU stream ended with error", flush=True)

        command(["docker", "start", cpu])
        until("CPU recovers", lambda: health("backend-cpu", True))
        gpu_network(False)
        until("GPU unavailable only to test gateway", lambda: health("backend-gpu", False))
        all_active = new_chat("active-cpu-all-unavailable", True, 512)
        assert all_active.first_content.wait(20), "Recovered CPU did not serve inference"
        all_queued = new_chat("queued-all-unavailable")
        until("request queued behind CPU", lambda: queued(1, 0))
        report["snapshots"]["before_all_unavailable"] = snapshot()
        cpu_kill("CPU SIGKILL with no reachable alternate")
        unavailable = all_queued.finish()
        assert unavailable["http_status"] == 503
        all_active.finish()
        until("all waiters removed", lambda: queued(0, 0))
        report["checks"]["all_unavailable_queued_request_returns_503"] = "passed"
        print("No reachable backend: queued request returned 503 and left the queue", flush=True)

        gpu_network(True)
        # Observe this outage before accepting a later healthy recovery epoch.
        until("CPU probe observes second kill", lambda: health("backend-cpu", False))
        command(["docker", "start", cpu])
        until("both backends recover", lambda: health("backend-cpu", True) and health("backend-gpu", True))
        complete(new_chat("recovery-one"))
        complete(new_chat("recovery-two"))
        key_id = int(secret["id"])
        sql = ("SELECT COALESCE(json_agg(row_to_json(x)), '[]'::json) FROM ("
               "SELECT u.request_id,u.backend,u.streaming,u.status,u.recovered,u.prompt_tokens,u.completion_tokens,"
               "a.reserved_prompt_tokens,a.reserved_output_tokens FROM usage u "
               "JOIN inference_admissions a USING(request_id) WHERE u.key_id=" + str(key_id) + " ORDER BY u.id) x;")
        rows = []

        def delivered():
            nonlocal rows
            rows = json.loads(command(["docker", "exec", postgres, "psql", "-U", "llmgate", "-d", "llmgate", "-At", "-c", sql]))
            return len(rows) == 10

        until("all final usage delivered", delivered)
        by_id = {row["request_id"]: row for row in rows}
        for chat in [queued_json, queued_sse]:
            identity = chat.result["request_id"]
            assert identity not in by_id
            record = by_id[identity + ":attempt-2"]
            assert record["backend"] == "backend-gpu" and record["status"] == "completed"
        assert all_queued.result["request_id"] not in by_id
        assert all_queued.result["request_id"] + ":attempt-2" not in by_id
        for chat in [active_cpu, all_active]:
            record = by_id[chat.result["request_id"]]
            assert record["backend"] == "backend-cpu" and record["status"] == "interrupted"
            assert record["prompt_tokens"] is None and record["completion_tokens"] is None
        recovery = [by_id[chat.result["request_id"]] for chat in chats if chat.name.startswith("recovery-")]
        assert {row["backend"] for row in recovery} == {"backend-gpu", "backend-cpu"}
        assert all(row["status"] == "completed" for row in recovery)
        expected = sum((row["prompt_tokens"] + row["completion_tokens"])
                       if row["prompt_tokens"] is not None else
                       (row["reserved_prompt_tokens"] + row["reserved_output_tokens"]) for row in rows)
        used = int(command(["docker", "exec", redis, "redis-cli", "HGET", f"llmgate:tokens:v1:{key_id}", "used"]))
        assert used == expected, "Quota charging differs from known usage plus uncertain reservations"
        final = snapshot()
        assert all(metric(final, family, backend) == 0 for family in ["gateway_queue_depth", "gateway_active_streams"]
                   for backend in ["backend-cpu", "backend-gpu"])
        for container in [cpu, args.gpu_container]:
            slots = json.loads(command(["docker", "exec", container, "curl", "-fsS", "http://127.0.0.1:8080/slots"]))
            assert slots and all(not slot["is_processing"] for slot in slots)
        report.update(usage_records=rows, expected_quota_tokens=expected, redis_charged_tokens=used)
        report["snapshots"]["final"] = final
        report["checks"].update(accounting_only_on_generating_backend="passed",
                                 conservative_unknown_usage_charging="passed", recovery="passed",
                                 queues_streams_and_backend_slots_idle="passed")
        report["passed"] = True
        print("Accounting, conservative charging, recovery on both devices, and idle cleanup: PASS", flush=True)
    except Exception as error:
        report["passed"] = False
        report["failure"] = type(error).__name__ + ": " + str(error)
    finally:
        for chat in chats:
            chat.cancel.set()
        for chat in chats:
            chat.thread.join(timeout=3)
        cleanup_errors = []
        try:
            gpu_network(True)
            if not inspect(cpu)["State"]["Running"]:
                command(["docker", "start", cpu])
        except Exception as error:
            cleanup_errors.append(type(error).__name__)
        if any(chat.thread.is_alive() for chat in chats):
            cleanup_errors.append("request threads still active")
        if cleanup_errors:
            report["passed"] = False
            report["failure"] = "Cleanup incomplete: " + ", ".join(cleanup_errors)
        report["requests"] = [chat.result for chat in chats]
        report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
        Path(args.output).write_text(json.dumps(report, indent=2) + "\n")
    if not report["passed"]:
        raise SystemExit(report["failure"])


if __name__ == "__main__":
    main()
