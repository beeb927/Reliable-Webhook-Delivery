"""Verify the provisioned Grafana dashboard during a dedicated broker outage."""
import argparse
import base64
from concurrent.futures import ThreadPoolExecutor
from getpass import getpass
import os
import subprocess
from urllib.parse import urlencode
from uuid import uuid4

from live_recovery import request, wait_for


def check(args):
    api = args.app.rstrip("/") + "/events"
    grafana = args.grafana.rstrip("/")
    password = os.environ.get("GRAFANA_ADMIN_PASSWORD")
    if password is None:
        password = getpass("Grafana password: ")
    token = base64.b64encode(f"{args.user}:{password}".encode()).decode()
    auth = {"Authorization": f"Basic {token}"}

    def query(expression):
        path = "/api/datasources/proxy/uid/webhook-prometheus/api/v1/query"
        status, reply = request(grafana + path + "?" + urlencode({"query": expression}), **auth)
        assert status == 200 and reply["status"] == "success", (status, reply)
        values = reply["data"]["result"]
        return [float(point["value"][1]) for point in values]

    status, response = request(grafana + "/api/dashboards/uid/webhook-delivery", **auth)
    assert status == 200, "Could not load the provisioned dashboard"
    panels = response["dashboard"]["panels"]
    assert len(panels) == 6
    for panel in panels:
        expression = panel["targets"][0]["expr"]
        wait_for(lambda: query(expression), f"Panel had no data: {panel['title']}")

    queued = 'webhook_deliveries{status="queued"}'
    delivered = 'webhook_deliveries{status="delivered"}'
    pending = "webhook_outbox_pending"
    assert query(queued) == [0] and query(pending) == [0], "Use an idle, dedicated demo stack"
    previous_delivered, = query(delivered)
    run_id = uuid4()

    def submit(index):
        status, reply = request(api, {"type": "monitoring.demo", "index": index},
                                **{"Idempotency-Key": f"{run_id}-{index}"})
        assert status == 202, status
        return reply["deliveryId"]

    subprocess.run(args.broker_stop, check=True, timeout=40)
    try:
        with ThreadPoolExecutor(max_workers=16) as pool:
            ids = set(pool.map(submit, range(100)))
        assert len(ids) == 100
        wait_for(lambda: query(pending) == [100] and query(queued) == [100],
                 "Grafana did not observe the 100-event backlog")
        assert query(delivered) == [previous_delivered]
        print("PASS: Grafana queried 100 queued deliveries and 100 pending publications during the outage", flush=True)
    finally:
        subprocess.run(args.broker_start, check=True, timeout=40)

    wait_for(lambda: query(pending) == [0] and query(queued) == [0]
             and query(delivered) == [previous_delivered + 100],
             "Grafana did not observe all 100 deliveries after recovery", timeout=70)
    assert query(f"max_over_time({queued}[5m])") == [100]
    print("PASS: Grafana queried zero backlog and 100 newly delivered events after recovery")
    print("PASS: All six dashboard panels queried live Prometheus data through Grafana")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app", default="http://127.0.0.1:8080")
    parser.add_argument("--grafana", default="http://127.0.0.1:3000")
    parser.add_argument("--user", default="admin")
    parser.add_argument("--broker-stop", nargs="+", required=True)
    parser.add_argument("--broker-start", nargs="+", required=True)
    check(parser.parse_args())
