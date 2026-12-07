"""Compare one and four workers against a dedicated local RabbitMQ broker."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from statistics import median
import subprocess
import tempfile
from threading import Event, Lock, Thread
from time import monotonic, sleep
from uuid import uuid4

from live_recovery import SECRET, receive_port, request, stop, wait_for


def run_trial(args, workers):
    gate = Event()
    lock = Lock()
    arrivals = []
    senders = 16

    class Receiver(BaseHTTPRequestHandler):
        def log_message(self, format, *values):
            pass

        def do_POST(self):
            delivery_id = self.headers.get("X-Webhook-Id", "")
            body = self.rfile.read(int(self.headers["Content-Length"]))
            signed = f"{delivery_id}.".encode() + body
            expected = "sha256=" + hmac.new(SECRET.encode(), signed, hashlib.sha256).hexdigest()
            valid = hmac.compare_digest(expected, self.headers.get("X-Webhook-Signature", ""))
            if not gate.wait(timeout=15):
                self.send_error(503)
                return
            sleep(args.latency_ms / 1000)
            with lock:
                arrivals.append((delivery_id, valid, monotonic()))
            self.send_response(204 if valid else 401)
            self.end_headers()

    with tempfile.TemporaryDirectory() as folder, ThreadingHTTPServer(("127.0.0.1", 0), Receiver) as receiver:
        thread = Thread(target=receiver.serve_forever, daemon=True)
        thread.start()
        api_port = receive_port()
        api = f"http://127.0.0.1:{api_port}/events"
        env = os.environ | {
            "WEBHOOK_SECRET": SECRET,
            "WEBHOOK_TARGET_URL": f"http://127.0.0.1:{receiver.server_port}/webhooks",
            "WEBHOOK_DB_URL": "jdbc:h2:file:" + (Path(folder) / "deliveries").as_posix() + ";WRITE_DELAY=0",
            "RABBIT_HOST": "127.0.0.1",
            "WEBHOOK_WORKERS": str(workers),
        }

        def submit(index):
            return request(api, {"type": "worker.benchmark", "index": index},
                           **{"Idempotency-Key": f"{run_id}-{index}"})

        def read(delivery_id):
            return request(f"{api}/{delivery_id}")

        run_id = uuid4()
        try:
            with (Path(folder) / "app.log").open("w+") as log, ThreadPoolExecutor(max_workers=senders) as pool:
                app = subprocess.Popen([
                    args.java, "-jar", args.jar, "--server.address=127.0.0.1",
                    f"--server.port={api_port}", f"--spring.rabbitmq.port={args.amqp_port}",
                ], env=env, stdout=log, stderr=subprocess.STDOUT)
                try:
                    wait_for(lambda: read(uuid4())[0] == 404, "HTTP API did not start")
                    accepted = list(pool.map(submit, range(args.events)))
                    assert all(status == 202 for status, _ in accepted), accepted
                    ids = {result["deliveryId"] for _, result in accepted}
                    assert len(ids) == args.events

                    started = monotonic()
                    gate.set()

                    def arrived():
                        with lock:
                            return len({delivery_id for delivery_id, valid, _ in arrivals if valid}) == args.events

                    timeout = max(60, args.events * args.latency_ms / 1000 * 2)
                    wait_for(arrived, f"Only {len(arrivals)} requests reached the receiver", timeout=timeout)

                    def recorded():
                        results = pool.map(read, ids)
                        return all(status == 200 and result["status"] == "DELIVERED"
                                   and [attempt["httpStatus"] for attempt in result["attempts"]] == [204]
                                   for status, result in results)

                    wait_for(recorded, "Some successful deliveries were not recorded")
                    with lock:
                        actual = Counter((delivery_id, valid) for delivery_id, valid, _ in arrivals)
                        assert actual == Counter({(delivery_id, True): 1 for delivery_id in ids}), actual
                        return max(completed for _, _, completed in arrivals) - started
                except Exception:
                    log.seek(0)
                    print(log.read())
                    raise
                finally:
                    gate.set()
                    if app.poll() is None:
                        stop(app)
        finally:
            receiver.shutdown()
            thread.join()


def benchmark(args):
    result = {
        "events_per_trial": args.events,
        "receiver_delay_ms": args.latency_ms,
        "trials_per_configuration": args.trials,
        "samples_seconds": {"1": [], "4": []},
    }
    for trial in range(args.trials):
        order = (1, 4) if trial % 2 == 0 else (4, 1)
        for workers in order:
            elapsed = run_trial(args, workers)
            result["samples_seconds"][str(workers)].append(round(elapsed, 3))
            print(f"Trial {trial + 1}, {workers} worker(s): {elapsed:.3f}s, {args.events}/{args.events} verified",
                  flush=True)
    samples = result["samples_seconds"]
    one, four = median(samples["1"]), median(samples["4"])
    result["median_seconds"] = {"1": one, "4": four}
    result["speedup"] = round(one / four, 2)
    result["time_reduction_pct"] = round(100 * (1 - four / one), 1)
    print(json.dumps(result, indent=2))
    if args.output:
        Path(args.output).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--jar", default="target/reliable-webhook-delivery-0.6.0.jar")
    parser.add_argument("--amqp-port", default=5672, type=int)
    parser.add_argument("--events", default=80, type=int)
    parser.add_argument("--latency-ms", default=100, type=int)
    parser.add_argument("--trials", default=3, type=int)
    parser.add_argument("--output")
    options = parser.parse_args()
    if min(options.events, options.latency_ms, options.trials) < 1:
        parser.error("events, latency-ms and trials must be positive")
    benchmark(options)
