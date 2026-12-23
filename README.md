# PaySentinel

[![CI](https://github.com/sujeetv-125/PaySentinel/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/sujeetv-125/PaySentinel/actions/workflows/ci.yml)

Reliability layer for payment-gateway webhooks with self-healing reconciliation.

## Architecture

```mermaid
flowchart LR
    GW["Gateway<br/>Razorpay or simulator"]
    M["Merchant backend"]
    subgraph PS["PaySentinel"]
        API["API<br/>POST /webhooks/razorpay"]
        W["Worker x N<br/>state machine"]
        D["Delivery worker x N"]
        R["Reconciler"]
        DB[("PostgreSQL<br/>events, payments, transitions,<br/>outbox, repairs")]
    end
    GW -->|"signed webhook"| API
    API -->|"persist, then 200"| DB
    DB -->|"claim event, SKIP LOCKED"| W
    W -->|"state + outbox in one transaction"| DB
    DB -->|"claim outbox row"| D
    D -->|"signed POST + idempotency key"| M
    R -->|"poll payments API"| GW
    R -->|"synthetic events"| DB
```

There is no message broker. PostgreSQL is the event log, the system of record and the queue.

1. **Ingest** (`POST /webhooks/razorpay`): verify the HMAC signature on the raw request body, insert the event with `ON CONFLICT DO NOTHING`, and return 200 only after the insert has committed. A database error returns 503, so the gateway retries.
2. **Process** (worker, any number of replicas): claim one unprocessed event with `FOR UPDATE SKIP LOCKED`, take a per-payment advisory lock, apply the event to the state machine, and write the transition row, the outbox row and `processed_at` in the same transaction.
3. **Deliver** (delivery worker, any number of replicas): POST each outbox row to the merchant, signed with HMAC and carrying an idempotency key. Failures are retried with jittered exponential backoff (1 s base, 60 s cap). After 6 attempts the row is marked `dead` and waits for manual replay.
4. **Reconcile** (every 30 s): poll the gateway API, compare with local state, and insert synthetic events for payments whose webhooks never arrived or whose state is behind. Those events go through steps 2 and 3 like any other.

## Guarantees

"Effectively-once" here means at-least-once delivery plus an idempotency key that the receiver deduplicates on. It is not exactly-once transport.

| Guarantee | Mechanism | Checked by |
|---|---|---|
| An acknowledged event is never lost | 200 is returned only after the event row commits; a DB failure returns 503 so the gateway retries | webhook tests; load check L2 (every acked id is in the DB) |
| Duplicate webhooks have no extra effect | `UNIQUE (gateway, gateway_event_id)` with `ON CONFLICT DO NOTHING` | webhook tests; chaos (30% injected duplicates); load (about 30% re-sends), L5 |
| Forged or tampered payloads are rejected | HMAC-SHA256 over the raw request bytes | webhook tests |
| Out-of-order events converge to one state | rank-based state machine (created < authorized < captured < refunded); failed plus paid becomes `conflict`, which is absorbing | unit tests and Hypothesis property tests; chaos I1 |
| Concurrent workers cannot corrupt one payment | per-payment advisory lock plus `SKIP LOCKED` | concurrency tests |
| A worker crash loses nothing | event processing is one transaction; a crash rolls back and the event is retried | chaos with `kill -9` every 4 s; I2 |
| Every state change gets an outbox row | the outbox insert is in the same transaction as the state change; key is `gateway:payment_id:v<version>` | chaos I3 and I4 |
| The merchant sees each change at most once as an effect | at-least-once delivery plus idempotency key | chaos I4, I5, I6; load L5 |
| Missed webhooks are repaired | reconciler polls the gateway API and inserts synthetic events | chaos with 20% drops and an 8 s outage; the run without the reconciler fails |
| Failed deliveries can be recovered | dead-letter state, `/outbox/replay-dead`, `/outbox/{id}/replay` | API tests (not exercised in the dashboard UI) |

Measured results are in [Chaos testing](#chaos-testing) (invariants I1 to I6) and [Load testing](#load-testing) (checks L1 to L5).

## Limits

- **Simulator, not real Razorpay.** All fault testing ran against the bundled simulator, which I wrote from Razorpay's documented behaviour. The system has not seen real Razorpay traffic, and real payload fields or API edge cases may differ.
- **"0 duplicate effects" is measured at the merchant mock**, which deduplicates on the idempotency key. A real merchant must do the same, because delivery is at-least-once.
- **No authentication** on the dashboard, `/repairs`, `/outbox` and the replay endpoints. Run locally or behind a network boundary, or add auth before exposing it.
- **Default secrets are development values** (`dev_webhook_secret`, `dev_merchant_secret`). Set real ones through the environment.
- **One PostgreSQL instance** is the single point of failure. There is no replication or failover, and losing the database loses the event log.
- **The reconciler only sees what the gateway API lists.** It looks back 24 h by default and polls at 5 req/s. An event missed for longer than that is not repaired automatically.
- **Dead letters need a human.** After 6 failed attempts a delivery waits for replay. A `conflict` payment state is surfaced but not resolved automatically.
- **Delivery order is not guaranteed** across versions of one payment. Each payload carries its `version`, so a consumer can ignore stale updates.
- **Throughput numbers are from one 8-core machine** with the load generator on the same box. Adding workers made latency worse there, so no general scaling claim is made.
- **Metrics:** webhook counters live in the app process and reset on restart. The DB-derived gauges do not.
- **CI** runs the test suite and a 200-payment chaos smoke test. The larger runs in this README were done locally.

## Quickstart

```bash
git clone https://github.com/sujeetv-125/PaySentinel.git
cd PaySentinel
docker compose up --build -d
curl localhost:8000/health
```

Open the dashboard at http://localhost:8000/dashboard.

Python setup for the tests and scripts (Docker uses 3.12; CI uses 3.12):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

| Goal | Command |
|---|---|
| Run tests | `docker compose stop worker delivery reconciler && python -m pytest -q` (needs the `db` container) |
| Chaos run | `python scripts/chaos_run.py --payments 1000 --seed 7` (starts and restarts services and **truncates the pipeline tables**; it refuses non-local databases) |
| Load run | `python scripts/load_run.py --users 40 --rate-per-user 5 --duration 60` |
| Grafana and Prometheus | `docker compose --profile monitoring up -d prometheus grafana`, then http://localhost:3000 and http://localhost:9090 |

Ports: app 8000, Postgres 5433, merchant mock 9000, simulator 9100.

## Run locally

```bash
docker compose up --build
curl localhost:8000/health
```

## Run tests

```bash
docker compose up -d db
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pytest
```

## Migrations

Migrations are plain `.sql` files in `app/migrations/`. They are applied in filename order on app startup, each exactly once. To add a new migration, create `app/migrations/002_something.sql`.

## Webhook ingestion

```bash
python scripts/send_webhook.py --count 50 --concurrency 20
```

## Worker

```bash
docker compose up --build            # starts app, db and worker
docker compose up -d --scale worker=3 # runs 3 workers
```

`GET /payments/{id}` returns the current payment state and transition timeline.

## Concurrency design

- Webhook ingestion: `UNIQUE (gateway, gateway_event_id)` + `INSERT ... ON CONFLICT DO NOTHING` makes duplicate ingestion safe under concurrency.
- Workers claim events with `FOR UPDATE SKIP LOCKED`, so workers never wait on each other for events.
- Per-payment work is serialized with `pg_advisory_xact_lock` keyed on `gateway:payment_id` (covers payments that do not exist yet), plus `SELECT ... FOR UPDATE` on the payment row.
- No deadlock: a transaction holds one event lock and waits for at most one advisory lock; `SKIP LOCKED` means nobody waits on event locks.
- Isolation level is the default `READ COMMITTED`. Correctness comes from locks and `UNIQUE` constraints; `SERIALIZABLE` was not needed and would add retry errors.
- `payment_transitions.event_id` is `UNIQUE`, so the database refuses to apply the same event twice even if a bug bypassed the locks.
- The state machine's final state depends only on the set of events, not their order; this is checked with Hypothesis property tests, including against the real database with concurrent workers.

## Delivery

- Outbox rows are written in the same transaction as the payment state change.
- Delivery is at-least-once with an idempotency key; the merchant deduplicates by key so effects happen once.
- Requests are HMAC-SHA256 signed over `"{timestamp}.{body}"` with a timestamp tolerance window.
- Failed deliveries retry with exponential backoff and jitter.
- After `DELIVERY_MAX_ATTEMPTS`, a row is marked `dead` (the DLQ).
- Dead rows can be replayed via `POST /outbox/{id}/replay` or `POST /outbox/replay-dead`.
- Per-payment ordering blocks later pending events while an earlier event for the same payment is still `pending`.
- The payload includes `"version"` so a merchant can ignore out-of-order replays.
- The `/outbox` and `/admin` endpoints are unauthenticated and for development only.

## Simulator

- Standalone FastAPI app (`simulator.main:app`) imitating Razorpay with in-memory state, signed webhooks, and `/v1/payments` gateway endpoints.
- Fault knobs (`POST /sim/config`): `drop_rate`, `duplicate_rate`, `max_delay_ms`, `max_retries`, `rate_limit_per_sec` (plus `retry_backoff_ms`, `target_url`, `webhook_secret`).
- Endpoints: `GET /health`, `GET /sim/config`, `POST /sim/config`, `POST /sim/run`, `GET /sim/stats`, `GET /sim/truth`, `POST /sim/reset`, `GET /v1/payments`, `GET /v1/payments/{payment_id}`.
- Invariant checked by `scripts/compare_truth.py`: every mismatch with the gateway must be explained by an actually-lost event.

```bash
curl -X POST localhost:9100/sim/reset
curl -X POST localhost:9100/sim/config -H 'content-type: application/json' -d '{"duplicate_rate":0.3,"max_delay_ms":1500}'
curl -X POST localhost:9100/sim/run -H 'content-type: application/json' -d '{"payments":200}'
python scripts/compare_truth.py
```

## Reconciler

- Polls the gateway payments API (`GET /v1/payments`) over a lookback window and compares gateway status against PaySentinel's `payments` table to detect missed or stale payments.
- Never updates the `payments` table directly; instead, it inserts synthetic events (`source = 'reconciler'`) so repairs flow through the same code path (state machine, advisory lock, transition audit log, and outbox) as real webhooks.
- Uses a deterministic unique `gateway_event_id` (`reconcile:{payment_id}:{status}`) so repeated reconciliation passes are idempotent.
- Applies a grace period (`RECONCILE_MIN_AGE_SECONDS`) by querying up to `now - RECONCILE_MIN_AGE_SECONDS` so it avoids racing webhooks that are still in flight.
- Skips payments in this order: unknown/unmapped gateway status (such as `created`), payments with unprocessed events in `events`, matching state, `conflict` states (or transitions that would conflict), and payments where PaySentinel is already ahead of the gateway.
- Handles gateway rate limits with both a client-side request throttle (`RECONCILE_MAX_RPS`) and `429` retry handling using the `Retry-After` header (giving up with `GatewayRateLimited` after too many retries).
- Records each newly requested repair in the `repairs` table (linked to its synthetic `event_id` with `kind`, `state_before`, and `gateway_status`), exposed via `GET /repairs/stats` and `GET /repairs?limit=50`.
- Run as a background service (opt-in Compose profile): `docker compose --profile reconcile up -d reconciler`.
- Run a single pass: `docker compose run --rm reconciler python -m app.reconciler --once`.
- Note: the real Razorpay production API requires authentication; the local simulator does not (auth is not implemented).

## Chaos testing

- Faults injected: dropped gateway webhooks, duplicate webhooks, delayed delivery, gateway rate limiting (429), merchant 500 failures, merchant acknowledgement loss, periodic `SIGKILL` crashes of `worker` and `delivery`, and a temporary `app` outage.
- Invariants checked:
  - `I1`: PaySentinel state matches gateway truth for every payment.
  - `I2`: No unprocessed events remain in `events`.
  - `I3`: All outbox deliveries completed (`pending == 0`, `dead == 0`, `delivered > 0`).
  - `I4`: Merchant received idempotency keys equal the run's outbox keys.
  - `I5`: No duplicate merchant effects (fulfilments `<= 1`, and `== 1` for every `captured` payment).
  - `I6`: Merchant final state (highest `version`) equals gateway truth for every payment.
- How to run:
  ```bash
  python scripts/chaos_run.py
  ```
  It scales workers itself (default `--workers 3` and `--delivery-workers 2`) and also accepts `--sim-max-retries` (default `1`).
- Run order matters: reconciler and workers are stopped, the simulator is reset, and each run wipes the pipeline tables (`events`, `payments`, `payment_transitions`, `outbox`, `repairs`) while leaving `schema_migrations` intact. This is meant only for a local/test database (the script refuses hosts other than `localhost`, `127.0.0.1`, or `db`), and the same `--seed` can now be re-run reproducibly.
- Reports are written to `reports/chaos_report.md` and `reports/chaos_report.json`.
- `--skip-reconciler` runs a negative control without the reconciler, which must FAIL.
- Latest result: (fill in after running)

## Observability

Start Prometheus and Grafana (opt-in Compose profile):

```bash
docker compose --profile monitoring up -d prometheus grafana
```

- Prometheus: http://localhost:9090 (scrapes `app:8000/metrics` every 5s)
- Grafana: http://localhost:3000 (anonymous viewer enabled; admin password `admin`), dashboard **PaySentinel**

| Metric | Meaning |
| --- | --- |
| `paysentinel_webhook_requests_total{result}` | Webhook requests counted by result (`accepted`, `duplicate`, `bad_signature`, `error`). |
| `paysentinel_webhook_duration_seconds` | Histogram of webhook handler latency in seconds. |
| `paysentinel_events_unprocessed` | Count of rows in `events` with `processed_at IS NULL`. |
| `paysentinel_oldest_unprocessed_event_age_seconds` | Age in seconds of the oldest unprocessed event (`0` if none). |
| `paysentinel_outbox_rows{status}` | Count of outbox rows by status (`pending`, `delivered`, `dead`). |
| `paysentinel_oldest_pending_outbox_age_seconds` | Age in seconds of the oldest pending outbox row (`0` if none). |
| `paysentinel_outbox_attempts_sum` | Sum of `attempts` across all outbox rows (incremented on both success and failure). |
| `paysentinel_repairs{kind}` | Count of repair records by kind (`missing`, `stale`). |
| `paysentinel_payments{state}` | Count of payments by state (`created`, `authorized`, `captured`, `refunded`, `failed`, `conflict`). |
| `paysentinel_metrics_db_up` | `1` if the database metrics queries succeeded on the latest scrape, `0` otherwise. |

Note: queue-lag, outbox, repair, and payment metrics are computed from the database at scrape time, while webhook metrics (`paysentinel_webhook_requests_total` and `paysentinel_webhook_duration_seconds`) are held in-process.

## Dashboard

A single-page ops dashboard is served by the app at http://localhost:8000/dashboard (polling every 3 seconds).

- **Status banner**: Shows `healthy` (`db_up` with no unprocessed events, pending outbox rows, or dead rows), `draining` (unprocessed events or pending outbox rows with no dead rows), `attention` (one or more dead outbox rows), or `db down` (`db_up` is false or the summary request fails).
- **Pipeline counters**: Events (`total`, `unprocessed`, oldest unprocessed age), outbox (`pending`, `delivered`, `dead`, oldest pending age), and repairs (`total`, `missing`, `stale`).
- **Payments by state**: Counts for all six states (`created`, `authorized`, `captured`, `refunded`, `failed`, `conflict`).
- **Dead-letter outbox**: Lists dead rows (`id`, `idempotency_key`, `attempts`, `last_error`) from `GET /outbox?status=dead&limit=100` with a **Replay** button per row (`POST /outbox/{id}/replay`) and a **Replay all dead** button (`POST /outbox/replay-dead`).
- **Recent repairs**: Latest 20 rows from `GET /repairs?limit=20`.
- **Payment lookup**: Queries `GET /payments/{id}?gateway=razorpay` and displays the pretty-printed JSON result or the HTTP error status.

Note: the dashboard has no authentication and is intended for local/internal use only.

## Load testing

Locust runs inside Docker via the `loadtest` profile (no extra Python packages needed on the host). The target request rate is `--users` × `--rate-per-user` req/s.

```bash
python scripts/load_run.py --users 20 --rate-per-user 5 --duration 60
```

Reports are written to `reports/load_report_<label>.md` and `reports/load_report_<label>.json` (default label: `<users>u_<rate>r`). Pass `--merchant-faults` to enable merchant failures and ack loss (`0.2` each).

- `L1`: No failed requests (`Aggregated` failure count is `0`).
- `L2`: Every acked event persisted (every event id the client saw acked with 200 exists in the `events` table). Locust's CSV can undercount the last moments of a run, so the check uses a client-side acked-id log instead of Locust's request counts.
- `L3`: Fully processed (`0` unprocessed events after draining).
- `L4`: Fully delivered (`outbox` has `pending == 0` and `dead == 0`; replays dead rows once before rechecking).
- `L5`: No duplicate effects (max merchant fulfilments per payment `<= 1`, and merchant idempotency keys equal outbox idempotency keys).

### Results

**Setup:** one 8-core machine running everything (Postgres, app, 3 processing workers, 2 delivery workers, merchant mock, Locust in Docker, Prometheus, Grafana). Latency is measured by Locust on the same host. About 30% of requests are deliberate exact re-sends of earlier events, and about 70% are new events. Duplicate-effect checks are made against the merchant mock, which deduplicates on the idempotency key (effectively-once delivery assumes an idempotency-honouring merchant).

| Target req/s | Achieved | p50 | p95 | p99 | Failed | Lost | Duplicate effects | Backlog drain after load |
|---|---|---|---|---|---|---|---|---|
| 100 | 100.3 | 17 ms | 27 ms | 43 ms | 0 | 0 | 0 | 0.01 s |
| 200 | 200.5 | 26 ms | 39 ms | 53 ms | 0 | 0 | 0 | 2.0 s |
| 200, merchant faults (20% fail, 20% lost ack) | 200.5 | 27 ms | 43 ms | 58 ms | 0 | 0 | 0 | 24.3 s |
| 400 | 400.0 | 62 ms | 88 ms | 100 ms | 0 | 0 | 0 | 60.7 s |
| 400, 6 workers + 4 delivery | 393.9 | 53 ms | 180 ms | 280 ms | 0 | 0 | 0 | 101.6 s |

- "Lost" means an event the client saw acked with HTTP 200 that is missing from the `events` table. It is checked against a client-side log of acked ids.
- At 200 req/s the pipeline keeps up end to end (2 s drain). At 400 req/s ingest keeps up, but the processing and delivery backlog takes about a minute to drain. Persist-before-ack is what keeps that from losing events.
- Adding workers did not help on this machine (everything shares 8 cores). That is a statement about this setup, not about scaling in general.
- In the 6-worker run, 20 events were persisted that the client never saw acked (likely in flight at shutdown). They were delivered normally.

**Chaos runs** (1,000 payments, about 2,000 gateway events per run, seeds 7, 99 and 2024): 20% of events dropped, 30% duplicated, delays up to 3 s, gateway rate limit, 20% merchant failures, 20% lost acks, workers killed with `kill -9` every 4 s, and an 8 s app outage. All six invariants passed on every run. Seed 7: 66 events where the gateway gave up were repaired by the reconciler, 250 repairs in total (69 missing, 181 stale), with 0 lost and 0 duplicate effects. A negative control (reconciler disabled) fails the same checks, so the checker can detect loss.

Reports: `reports/chaos_report_seed*.md`, `reports/load_report_*.md`. Dashboard screenshot: `docs/grafana_load.png`.
