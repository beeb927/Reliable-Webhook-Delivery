# Reliable Webhook Delivery Service

Java 21, Spring Boot, RabbitMQ, H2, Docker Compose, Prometheus, and Grafana. The service accepts JSON events,
dispatches them asynchronously, and sends signed HTTP requests to a configured receiver.
It keeps delivery history through application restarts and lets an operator replay failed events.

[![Java build and recovery checks](https://github.com/beeb927/Reliable-Webhook-Delivery/actions/workflows/build.yml/badge.svg?branch=main)](https://github.com/beeb927/Reliable-Webhook-Delivery/actions/workflows/build.yml?query=branch%3Amain)

## Broker outage and recovery

![Recovery walkthrough based on GitHub Actions logs. The API accepts 100 events while RabbitMQ is offline, all 100 stay queued across a forced app restart, and all 100 reach the receiver after RabbitMQ returns.](docs/webhook-recovery-demo.gif)

During the live recovery check, the API accepted **100 events** while RabbitMQ
was offline. All 100 stayed queued after the test force-stopped and restarted
the app with the broker still offline. After the broker returned, the outbox
drained and the test verified one signed request per event ID. The separate
monitoring job confirmed the backlog went from **100 to zero** in Grafana.

[View the passing CI run](https://github.com/beeb927/Reliable-Webhook-Delivery/actions/runs/49235350157) · [Reproduce the recovery test](#reproduce-the-recovery-test) · [View Grafana screenshots](#grafana-dashboard) · [Run Grafana locally](#five-minute-outage-demo) · [View the CI workflow](.github/workflows/build.yml)

## Grafana dashboard

![Grafana Webhook Delivery Operations dashboard after RabbitMQ recovery, showing zero queued deliveries and the delivery count rising to 100.](docs/grafana-recovery.png)

These captures show the running dashboard during a [passing GitHub Actions run](https://github.com/beeb927/Reliable-Webhook-Delivery/actions/runs/49242073563). While RabbitMQ was offline, the dashboard showed **100 queued deliveries** and **100 awaiting publication**. After recovery, both returned to **zero** and the delivery count rose to **100**.

<details>
<summary>View the dashboard during the outage</summary>

![Grafana dashboard during the RabbitMQ outage, showing 100 queued deliveries and 100 awaiting publication.](docs/grafana-outage.png)

</details>

## Five-minute outage demo

For a quick preview, see the [Grafana screenshots](#grafana-dashboard). For the interactive dashboard, start Docker Desktop and run the commands below in PowerShell. If you already have the repo, open its folder and run just the Compose command. Python 3 is needed for the outage check.

```powershell
git clone https://github.com/beeb927/reliable-webhook-delivery.git
cd reliable-webhook-delivery
docker compose --profile monitoring up --build -d --wait
```

Once Compose finishes starting the containers, open the [local Grafana dashboard](http://localhost:3000/d/webhook-delivery) on the same computer. If the browser reports that localhost refused to connect, run `docker compose --profile monitoring ps` from the repo folder and confirm that Grafana is running and port 3000 is published.
Sign in as `admin` with the local demo password `webhook-demo-grafana`, or set
`GRAFANA_ADMIN_PASSWORD` before the first Grafana start to choose a different
password. The profile provisions the dashboard and data source and scrapes the
application every two seconds. Grafana and Prometheus are published on localhost.

With an idle demo stack, run the monitoring check. It stops that stack's RabbitMQ
container, submits 100 distinct events, waits for Grafana to show the backlog, then
restarts the broker and verifies all 100 deliveries in Grafana. It prompts for the
Grafana password when the environment variable is unset.

```powershell
python demo/monitoring_check.py --broker-stop docker compose stop rabbitmq --broker-start docker compose start rabbitmq
```

Run `docker compose --profile monitoring down` when finished.

The local test used RabbitMQ 4.0.5, Prometheus 3.8.1 and Grafana 12.3.3. All six
panels rendered in Chromium. Grafana reported 100 queued events and 100 pending
publications while RabbitMQ was stopped, then zero queued and 100 new successful
deliveries after recovery. Compose config and Prometheus config were validated
separately from the live run of the components.

## Run locally

Extract the project, open PowerShell beside `compose.yaml`, and start the stack with Docker Desktop running.

```powershell
docker compose up --build -d
docker compose logs -f app receiver
```

From a second PowerShell window, submit an event and inspect its history.

```powershell
$api = 'http://localhost:8080/events'
$body = '{"type":"order.created","orderId":927}'
$key = @{ 'Idempotency-Key' = [guid]::NewGuid().ToString() }
$event = Invoke-RestMethod -Uri $api -Method Post -ContentType 'application/json' -Headers $key -Body $body
$id = $event.deliveryId
Invoke-RestMethod -Uri "$api/$id" | ConvertTo-Json -Depth 5
```

Repeat the POST with the same key and payload to get the same ID. Using that key with a
different payload returns HTTP 409. Submitting without a key creates a separate delivery.

## Run with multiple delivery workers

One worker is the default. Set `WEBHOOK_WORKERS` to change the number of
RabbitMQ consumers. Each consumer handles one delivery at a time. With multiple
workers, distinct events can complete in a different order than they were submitted.

```powershell
$env:WEBHOOK_WORKERS = '4'
docker compose up --build -d
```

## Compare delivery speed

Build the application with `mvn verify`, then point the benchmark at a dedicated RabbitMQ
instance on localhost. It runs three trials each with one and four workers. Each trial
submits 80 distinct events to a fresh application database and uses a receiver that
waits 100 ms before responding. The timer starts when the receiver is released after
all submissions have been accepted and ends at the last receiver completion. Each
trial verifies all 80 signatures, one receipt per delivery ID, and 80 successful
records in the database.

```powershell
python demo/worker_benchmark.py
```

On a local RabbitMQ 4.0.5 broker, median batch delivery time fell from **8.907 s** with one worker to **2.659 s** with four workers, a **70.1%** reduction. Across the six trials, all 480 deliveries produced one signed receipt and one recorded successful attempt per ID. The raw timings are in [worker_benchmark_results.json](demo/worker_benchmark_results.json). These measurements use the 100 ms receiver delay and describe this test workload.

## Measure the effect of scheduled retries

The retry benchmark compares v4 and v5 on the same local broker with one worker.
It waits for the first HTTP 503 from one failing event, then starts the timer
and submits 20 healthy events. The timer stops at the last healthy receipt.
Both versions use 1-second and 2-second retry delays. Each trial checks that
the failing event made three attempts and that the 20 healthy events each
produced one signed receipt.

Build v4 separately with `mvn verify` to get the baseline JAR. From the v5 project
folder, build v5 and run the comparison with the path to your v4 JAR.

```powershell
python demo/retry_benchmark.py --baseline-jar "C:/path/to/reliable-webhook-delivery-0.4.0.jar"
```

On local RabbitMQ 4.0.5, median delivery time for the healthy batch fell from **3.029 s** to **0.419 s**, an **86.2% reduction**. The healthy batch finished before the final failed attempt in 3 of 3 scheduled-retry trials and 0 of 3 blocking-retry trials. See the [raw retry timings](demo/retry_benchmark_results.json).

## Demonstrate outage and recovery

1. Run `docker compose stop receiver`, generate a fresh key, and run the submission commands again. Copy the new delivery ID. Repeat the POST with the same key and body to see it return that same ID.
2. Check `GET /events/{id}` until the status is `FAILED`. Expect three transport failures in delivery cycle 1. Inspect `webhook.failed` in the [RabbitMQ dashboard](http://localhost:15672) using the local credentials `webhook` and `webhook-demo`.
3. Run `docker compose restart app` with the receiver still stopped. Query the same record again to see that its attempt history was retained.
4. Run `docker compose start receiver` and replay the event after the receiver starts.

```powershell
Invoke-RestMethod -Uri "$api/$id/replay" -Method Post
Invoke-RestMethod -Uri "$api/$id" | ConvertTo-Json -Depth 5
```

The replay keeps the delivery ID and creates delivery cycle 2. The history should show
the three previous failures and one successful HTTP 204. Allow time for the worker to
process each request before checking the result. `docker compose down` stops the stack
while keeping its named volumes for the broker and delivery database.

## Delivery behavior

| Route | Behavior |
| --- | --- |
| `POST /events` | Accepts a JSON object up to 64 KiB after serialization and returns HTTP 202 once the delivery is saved. |
| `GET /events/{id}` | Returns the delivery state, current cycle, and all recorded attempts. |
| `POST /events/{id}/replay` | Schedules another cycle for a failed delivery. Active and delivered records return HTTP 409. |

A unique database key resolves concurrent duplicate submissions. The delivery row also
acts as an outbox entry. A periodic publisher sends pending entries to RabbitMQ and
clears the flag only after a positive broker confirmation with no return. This lets the API
accept and retain an event while the broker is unavailable.

The consumer uses the delivery ID, cycle, and completed-attempt count to ignore stale broker messages. It signs the
exact HTTP body with HMAC-SHA256 over the ID, an ASCII period, and the request body. The
recipient receives the ID in `X-Webhook-Id` and the signature in `X-Webhook-Signature`.

Network errors and HTTP 408, 429, and 5xx responses receive up to two retries.
The worker records the result and the next eligible time in the same transaction,
then acknowledges the current message and returns to the queue. The publisher
checks for due retries alongside new submissions. Minimum delays are 500 ms
and 1 second by default. Set `WEBHOOK_INITIAL_RETRY_DELAY` to change the first
delay. The second delay is twice the first, and the next publisher poll can
add time to either delay.

Other non-2xx results fail on the first attempt. Each attempt records the HTTP
status or transport error. A failed cycle is recoverable from the database even
if an old dead letter has been removed.

The default H2 URL and the Compose database URL set `WRITE_DELAY=0` so commits are
flushed without the default write delay. The API still returns HTTP 202 once the
record is committed, including while RabbitMQ is offline.

This is a local, single-receiver demo with a file-backed database and localhost ports.
Delivery is at least once. If a receiver processes a request but the worker exits before
committing the result, the receiver can see the same delivery ID again. Receivers
should deduplicate on that ID when performing side effects. The dead-letter queue
stores references to deliveries, and replay leaves the original dead-letter entry available for inspection.

## Observe backlog and recovery

The application exposes health at `/actuator/health` and metrics at
`/actuator/prometheus`. From PowerShell on the host, filter the scrape to the
delivery-specific metrics.

```powershell
(Invoke-WebRequest http://localhost:8080/actuator/prometheus).Content -split "`n" |
    Select-String '^webhook_'
```

| Metric | Interpretation |
| --- | --- |
| `webhook_deliveries{status=...}` | Current database count of queued, delivered, and failed events. |
| `webhook_outbox_pending` | Queued events that still need broker confirmation for their next attempt. This includes scheduled retries. |
| `webhook_retries_waiting` | Retries whose scheduled time is still in the future. |
| `webhook_queue_oldest_seconds` | Seconds since the oldest queued event was first submitted, or zero when the queue is empty. |
| `webhook_attempts_recorded{outcome=...}` | Successful and failed attempt counts from the persistent history, including attempts before replay. |

The eight delivery-specific time series use only fixed status and outcome labels.
Values are read from the database and remain available across app restarts.
In the live broker-outage test, the scrape reported 100 queued and pending events
after restart, then zero pending events once all 100 were delivered. The same test
cross-checks the recorded failed attempt count before and after replay.

## Reproduce the recovery test

The [GitHub Actions workflow](.github/workflows/build.yml) runs Maven tests and the live receiver and broker recovery check with four workers. A separate Compose job verifies the RabbitMQ backlog and recovery in Grafana. See the [passing workflow run](https://github.com/beeb927/Reliable-Webhook-Delivery/actions/runs/47936450972).

To reproduce the live check, run the following from the repository root in PowerShell with **JDK 21, Maven, Python 3, and Docker Desktop**. Stop the Compose demo first so the test can bind RabbitMQ's local management port. The dedicated test broker uses ports 5672 and 15672.

```powershell
mvn --batch-mode verify
docker run -d --name webhook-test-broker -p 127.0.0.1:5672:5672 -p 127.0.0.1:15672:15672 -e RABBITMQ_DEFAULT_USER=webhook -e RABBITMQ_DEFAULT_PASS=webhook-demo rabbitmq:4.1-management
```

Run `docker exec webhook-test-broker rabbitmq-diagnostics -q check_port_connectivity` and wait for it to succeed. Then run the same four-worker recovery check as CI.

```powershell
$env:WEBHOOK_WORKERS = '4'
python demo/live_recovery.py --broker-stop docker stop webhook-test-broker --broker-start docker start webhook-test-broker
Remove-Item Env:WEBHOOK_WORKERS
docker stop webhook-test-broker
docker rm webhook-test-broker
```

The script starts and restarts the packaged application, checks the dead-letter count and replay after a receiver outage, and verifies all 100 IDs, signatures and delivery histories after the broker outage. Maven's integration tests separately run the HTTP API with file-backed H2, an HTTP receiver and a controllable broker to exercise publisher confirmations, duplicate and stale messages, and permanent HTTP failures.

### Observed results

| Scenario | Verified result |
| --- | --- |
| 100 same-key API requests submitted by 16 concurrent workers | All returned HTTP 202 and the same delivery ID. |
| Receiver offline | Three outbound HTTP attempts failed and RabbitMQ recorded one dead letter. |
| App restart and replay | All three failed attempts remained visible. Replay succeeded with signed HTTP 204 on its first attempt. |
| 100 distinct events submitted with RabbitMQ offline | 100 returned HTTP 202. All 100 were still queued after a forced app restart. |
| RabbitMQ restarted after the outage | 100 of 100 events delivered successfully, with one signed HTTP request per ID observed in the test. |

These are reliability checks on a local test workload. They do not measure throughput or production uptime.
