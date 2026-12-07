"""Run a local recovery check with the packaged app and a dedicated RabbitMQ broker."""
import argparse
import base64
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import hashlib
import hmac
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
import re
from pathlib import Path
import socket
import subprocess
import tempfile
from threading import Thread
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

SECRET = "local-integration-test"


def receive_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def request(url, payload=None, **headers):
    data = json.dumps(payload).encode() if payload is not None else None
    if data is not None:
        headers["Content-Type"] = "application/json"
    try:
        with urlopen(Request(url, data=data, headers=headers), timeout=8) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, {}


def wait_for(check, message, timeout=35):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except URLError:
            pass
        sleep(0.2)
    raise AssertionError(message)


def metrics(api):
    endpoint = api.removesuffix("/events") + "/actuator/prometheus"
    with urlopen(endpoint, timeout=8) as response:
        samples = {}
        for line in response.read().decode().splitlines():
            if line.startswith("webhook_"):
                name, value = line.split(maxsplit=1)
                samples[re.sub(r",}", "}", name)] = float(value)
        return samples


def expect_metrics(api, *, queued, delivered, failed, pending, waiting, succeeded_attempts, failed_attempts):
    samples = metrics(api)
    actual = dict(samples)
    oldest = actual.pop("webhook_queue_oldest_seconds")
    assert oldest > 0 if queued else oldest == 0, samples
    expected = {
        'webhook_deliveries{status="queued"}': queued,
        'webhook_deliveries{status="delivered"}': delivered,
        'webhook_deliveries{status="failed"}': failed,
        "webhook_outbox_pending": pending,
        "webhook_retries_waiting": waiting,
        'webhook_attempts_recorded{outcome="succeeded"}': succeeded_attempts,
        'webhook_attempts_recorded{outcome="failed"}': failed_attempts,
    }
    assert actual == expected, (actual, expected)


def stop(process):
    process.terminate()
    process.wait(timeout=15)


def broker_reachable(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=1):
            return True
    except OSError:
        return False


def check_broker_outage(args, api, app, start, log, hits):
    def submit_distinct(index):
        return request(api, {"type": "broker.outage", "index": index},
                       **{"Idempotency-Key": f"{run_key}-{index}"})

    run_key = str(uuid4())
    subprocess.run(args.broker_stop, check=True, timeout=35)
    try:
        wait_for(lambda: not broker_reachable(args.amqp_port), "RabbitMQ was still reachable")
        with ThreadPoolExecutor(max_workers=16) as pool:
            responses = list(pool.map(submit_distinct, range(100)))
        assert all(status == 202 for status, _ in responses), "Some submissions were not accepted"
        ids = {body["deliveryId"] for _, body in responses}
        assert len(ids) == 100, ids

        # Kill before any broker publication can succeed, then reopen the same file database.
        app.kill()
        app.wait(timeout=10)
        app = start(log)
        try:
            wait_for(lambda: request(api + "/" + next(iter(ids)))[0] == 200,
                     "The app did not recover its database while RabbitMQ was offline")

            def read(delivery_id):
                return request(f"{api}/{delivery_id}")

            with ThreadPoolExecutor(max_workers=16) as pool:
                pending = list(pool.map(read, ids))
            assert all(status == 200 and body["status"] == "QUEUED" and not body["attempts"]
                       for status, body in pending), "The restarted app did not retain all queued events"

            expect_metrics(api, queued=100, delivered=1, failed=0, pending=100, waiting=0,
                           succeeded_attempts=1, failed_attempts=3)

            subprocess.run(args.broker_start, check=True, timeout=35)
            wait_for(lambda: broker_reachable(args.amqp_port), "RabbitMQ did not return")
            wait_for(lambda: len({delivery_id for delivery_id, signed in hits
                                 if delivery_id in ids and signed}) == len(ids),
                     "The outbox did not drain all accepted events", timeout=60)

            def complete():
                with ThreadPoolExecutor(max_workers=16) as pool:
                    results = list(pool.map(read, ids))
                return all(status == 200 and body["status"] == "DELIVERED"
                           and [attempt["httpStatus"] for attempt in body["attempts"]] == [204]
                           for status, body in results)

            wait_for(complete, "Delivery history did not record all 100 successes")
            actual = Counter((delivery_id, signed) for delivery_id, signed in hits if delivery_id in ids)
            assert actual == Counter({(delivery_id, True): 1 for delivery_id in ids}), actual
            expect_metrics(api, queued=0, delivered=101, failed=0, pending=0, waiting=0,
                           succeeded_attempts=101, failed_attempts=3)
            print("PASS: Prometheus matched 100 pending events during the broker outage and zero after recovery")
            print("PASS: 100/100 distinct events accepted while RabbitMQ was offline,")
            print("      retained through a forced app restart, and delivered after broker recovery")
            return app
        except Exception:
            if app.poll() is None:
                stop(app)
            raise
    finally:
        if not broker_reachable(args.amqp_port):
            subprocess.run(args.broker_start, check=True, timeout=35)


def validate(args):
    with tempfile.TemporaryDirectory() as folder:
        app_port, receiver_port = receive_port(), receive_port()
        while app_port == receiver_port:
            receiver_port = receive_port()
        api = f"http://127.0.0.1:{app_port}/events"
        env = os.environ | {
            "WEBHOOK_SECRET": SECRET,
            "WEBHOOK_TARGET_URL": f"http://127.0.0.1:{receiver_port}/webhooks",
            "WEBHOOK_DB_URL": "jdbc:h2:file:" + (Path(folder) / "deliveries").as_posix() + ";WRITE_DELAY=0",
            "RABBIT_HOST": "127.0.0.1",
        }

        def start(log):
            return subprocess.Popen([
                args.java, "-jar", args.jar, "--server.address=127.0.0.1",
                f"--server.port={app_port}", f"--spring.rabbitmq.port={args.amqp_port}",
                "--webhook.initial-retry-delay=1s",
            ], env=env, stdout=log, stderr=subprocess.STDOUT)

        key = str(uuid4())
        payload = {"type": "order.created", "id": 927}

        def submit(_):
            return request(api, payload, **{"Idempotency-Key": key})

        hits = []

        class Receiver(BaseHTTPRequestHandler):
            def do_POST(self):
                delivery_id = self.headers.get("X-Webhook-Id", "")
                body = self.rfile.read(int(self.headers["Content-Length"]))
                digest = hmac.new(SECRET.encode(), delivery_id.encode() + b"." + body,
                                  hashlib.sha256).hexdigest()
                signed = hmac.compare_digest("sha256=" + digest, self.headers.get("X-Webhook-Signature", ""))
                hits.append((delivery_id, signed))
                self.send_response(204 if signed else 401)
                self.end_headers()

        auth = base64.b64encode(b"webhook:webhook-demo").decode()
        queue_url = f"http://127.0.0.1:{args.management_port}/api/queues/%2F/webhook.failed"

        def dead_letters():
            status, queue = request(queue_url, Authorization="Basic " + auth)
            assert status in (200, 404), status
            return queue.get("messages_ready")

        with (Path(folder) / "app.log").open("w+") as log:
            app = start(log)
            receiver = None
            thread = None
            try:
                wait_for(lambda: request(api + "/" + str(uuid4()))[0] == 404, "HTTP API did not start")
                expect_metrics(api, queued=0, delivered=0, failed=0, pending=0, waiting=0,
                               succeeded_attempts=0, failed_attempts=0)
                def baseline_ready():
                    count = dead_letters()
                    return (count,) if count is not None else None

                baseline, = wait_for(baseline_ready, "RabbitMQ did not report a dead-letter baseline")
                with ThreadPoolExecutor(max_workers=16) as pool:
                    results = list(pool.map(submit, range(100)))
                assert all(status == 202 for status, _ in results), results
                ids = {body["deliveryId"] for _, body in results}
                assert len(ids) == 1, ids
                delivery_id = ids.pop()
                delivery_url = api + "/" + delivery_id

                def history(state):
                    status, body = request(delivery_url)
                    return body["attempts"] if status == 200 and body["status"] == state else None

                wait_for(lambda: metrics(api)["webhook_retries_waiting"] == 1,
                         "Scheduled retry was not visible in Prometheus")
                failures = wait_for(lambda: history("FAILED"), "Outage did not produce FAILED")
                assert len(failures) == 3 and all(a["transportError"] for a in failures), failures
                wait_for(lambda: dead_letters() == baseline + 1, "RabbitMQ did not record one dead letter")
                expect_metrics(api, queued=0, delivered=0, failed=1, pending=0, waiting=0,
                               succeeded_attempts=0, failed_attempts=3)
                stop(app)
                app = start(log)
                retained = wait_for(lambda: history("FAILED"), "Attempt history disappeared after restart")
                assert retained == failures
                expect_metrics(api, queued=0, delivered=0, failed=1, pending=0, waiting=0,
                               succeeded_attempts=0, failed_attempts=3)
                assert submit(None)[1]["deliveryId"] == delivery_id

                receiver = HTTPServer(("127.0.0.1", receiver_port), Receiver)
                thread = Thread(target=receiver.serve_forever, daemon=True)
                thread.start()
                assert request(delivery_url + "/replay", {})[0] == 202
                final = wait_for(lambda: history("DELIVERED"), "Replay did not reach DELIVERED")
                assert final[:3] == failures and len(final) == 4, final
                assert final[-1]["cycle"] == 2 and final[-1]["attempt"] == 1 and final[-1]["httpStatus"] == 204, final
                assert hits == [(delivery_id, True)], hits
                expect_metrics(api, queued=0, delivered=1, failed=0, pending=0, waiting=0,
                               succeeded_attempts=1, failed_attempts=3)
                print("PASS: eight Prometheus series verified across idle, retry, failure, restart, and replay")
                print("PASS: 100 concurrent submissions (16 workers) -> 1 delivery ID")
                print("PASS: 3 failed HTTP attempts -> 1 RabbitMQ dead letter")
                print("PASS: 3 failed attempts retained through app restart -> replay succeeded on attempt 1")
                if args.broker_stop:
                    app = check_broker_outage(args, api, app, start, log, hits)
            except Exception:
                log.seek(0)
                print(log.read())
                raise
            finally:
                if app.poll() is None:
                    stop(app)
                if receiver is not None:
                    receiver.shutdown()
                    receiver.server_close()
                    thread.join()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--java", default="java")
    parser.add_argument("--jar", default="target/reliable-webhook-delivery-0.6.0.jar")
    parser.add_argument("--amqp-port", default=5672, type=int)
    parser.add_argument("--management-port", default=15672, type=int)
    parser.add_argument("--broker-stop", nargs="+", help="Command to stop the dedicated test broker")
    parser.add_argument("--broker-start", nargs="+", help="Command to start the dedicated test broker")
    args = parser.parse_args()
    if bool(args.broker_stop) != bool(args.broker_start):
        parser.error("--broker-stop and --broker-start must be supplied together")
    validate(args)
