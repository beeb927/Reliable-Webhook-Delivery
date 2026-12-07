"""Measure healthy batch delivery latency behind a failing webhook with one worker."""
import argparse
from collections import Counter
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile
from threading import Lock, Thread
from time import monotonic
from uuid import uuid4

from live_recovery import SECRET, receive_port, request, stop, wait_for


def run_trial(args, jar):
    lock = Lock()
    received = []

    class Receiver(BaseHTTPRequestHandler):
        def log_message(self, format, *values):
            pass

        def do_POST(self):
            delivery_id = self.headers.get("X-Webhook-Id", "")
            body = self.rfile.read(int(self.headers["Content-Length"]))
            signature = "sha256=" + hmac.new(
                SECRET.encode(), f"{delivery_id}.".encode() + body, hashlib.sha256).hexdigest()
            valid = hmac.compare_digest(signature, self.headers.get("X-Webhook-Signature", ""))
            event_type = json.loads(body)["type"]
            status = (503 if event_type == "fail" else 204) if valid else 401
            with lock:
                received.append((delivery_id, status, monotonic()))
            self.send_response(status)
            self.end_headers()

    with tempfile.TemporaryDirectory() as folder, HTTPServer(("127.0.0.1", 0), Receiver) as receiver:
        thread = Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        port = receive_port()
        api = f"http://127.0.0.1:{port}/events"
        env = os.environ | {
            "WEBHOOK_SECRET": SECRET,
            "WEBHOOK_TARGET_URL": f"http://127.0.0.1:{receiver.server_port}/webhooks",
            "WEBHOOK_DB_URL": "jdbc:h2:file:" + (Path(folder) / "deliveries").as_posix() + ";WRITE_DELAY=0",
            "RABBIT_HOST": "127.0.0.1",
            "WEBHOOK_WORKERS": "1",
        }

        def submit(event_type, index):
            status, result = request(api, {"type": event_type, "index": index})
            assert status == 202, status
            return result["deliveryId"]

        def history(delivery_id):
            status, result = request(f"{api}/{delivery_id}")
            assert status == 200, status
            return result

        try:
            with (Path(folder) / "app.log").open("w+") as log:
                app = subprocess.Popen([
                    args.java, "-jar", jar, "--server.address=127.0.0.1",
                    f"--server.port={port}", f"--spring.rabbitmq.port={args.amqp_port}",
                    "--webhook.initial-retry-delay=1s",
                ], env=env, stdout=log, stderr=subprocess.STDOUT)
                try:
                    wait_for(lambda: request(f"{api}/{uuid4()}")[0] == 404, "HTTP API did not start")
                    failed_id = submit("fail", 0)
                    wait_for(lambda: len(history(failed_id)["attempts"]) >= 1, "Initial failure was not recorded")
                    assert history(failed_id)["status"] == "QUEUED"

                    started = monotonic()
                    healthy_ids = {submit("healthy", index) for index in range(args.events)}
                    assert len(healthy_ids) == args.events
                    wait_for(lambda: history(failed_id)["status"] == "FAILED", "Retry budget did not exhaust")

                    def all_delivered():
                        return all(history(delivery_id)["status"] == "DELIVERED" for delivery_id in healthy_ids)

                    wait_for(all_delivered, "Not all healthy events were delivered")
                    attempts = history(failed_id)["attempts"]
                    assert [attempt["httpStatus"] for attempt in attempts] == [503, 503, 503]
                    with lock:
                        healthy = [item for item in received if item[0] in healthy_ids]
                        failures = [item for item in received if item[0] == failed_id]
                        assert Counter((delivery_id, status) for delivery_id, status, _ in healthy) == Counter(
                            {(delivery_id, 204): 1 for delivery_id in healthy_ids})
                        assert [status for _, status, _ in failures] == [503, 503, 503]
                        last_healthy = max(timestamp for _, _, timestamp in healthy)
                        return round(last_healthy - started, 3), last_healthy < failures[-1][2]
                except Exception:
                    log.seek(0)
                    print(log.read())
                    raise
                finally:
                    if app.poll() is None:
                        stop(app)
        finally:
            receiver.shutdown()
            thread.join()


def benchmark(args):
    samples = {"blocking": [], "scheduled": []}
    completed_before_final_retry = {"blocking": 0, "scheduled": 0}
    jars = {"blocking": args.baseline_jar, "scheduled": args.jar}
    for trial in range(args.trials):
        order = ("blocking", "scheduled") if trial % 2 == 0 else ("scheduled", "blocking")
        for name in order:
            elapsed, before = run_trial(args, jars[name])
            samples[name].append(elapsed)
            completed_before_final_retry[name] += before
            print(f"Trial {trial + 1}, {name} retries: {elapsed:.3f}s, {args.events}/{args.events} verified", flush=True)
    medians = {name: median(values) for name, values in samples.items()}
    result = {
        "workers": 1, "healthy_events_per_trial": args.events, "failing_events_per_trial": 1,
        "trials_per_version": args.trials, "retry_delays_seconds": [1, 2],
        "samples_seconds": samples, "median_seconds": medians,
        "time_reduction_pct": round(100 * (1 - medians["scheduled"] / medians["blocking"]), 1),
        "trials_where_healthy_batch_finished_before_final_failed_attempt": completed_before_final_retry,
    }
    print(json.dumps(result, indent=2))
    if args.output:
        Path(args.output).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--jar", default="target/reliable-webhook-delivery-0.6.0.jar")
    parser.add_argument("--baseline-jar", required=True)
    parser.add_argument("--amqp-port", default=5672, type=int)
    parser.add_argument("--events", default=20, type=int)
    parser.add_argument("--trials", default=3, type=int)
    parser.add_argument("--output")
    options = parser.parse_args()
    if min(options.events, options.trials) < 1:
        parser.error("events and trials must be positive")
    benchmark(options)
