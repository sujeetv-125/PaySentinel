# PaySentinel

[![CI](https://github.com/sujeetv-125/PaySentinel/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/sujeetv-125/PaySentinel/actions/workflows/ci.yml)

Payment gateways send webhooks that get lost, duplicated and reordered. PaySentinel sits between
Razorpay and a merchant backend: it stores every webhook before acknowledging it, works out the true
payment state, notifies the merchant, and repairs what never arrived.

Python, FastAPI, PostgreSQL (event log and queue, no message broker), Docker.

![Dashboard after a run with injected failures](docs/dashboard.png)

## Architecture

```mermaid
flowchart LR
    GW["Razorpay or simulator"]
    M["Merchant backend"]
    subgraph PS["PaySentinel"]
        API["API"]
        W["Workers"]
        D["Delivery workers"]
        R["Reconciler"]
        DB[("PostgreSQL")]
    end
    GW -->|signed webhook| API
    API -->|persist, then 200| DB
    DB -->|SKIP LOCKED| W
    W -->|state + outbox, one transaction| DB
    DB -->|leased outbox row| D
    D -->|signed POST| M
    R -->|payments and refunds API| GW
    R -->|synthetic events| DB
```

1. **Ingest** (`POST /webhooks/razorpay`): verify the HMAC signature on the raw body, drop customer
   details (email, phone, VPA, card, notes), insert with `ON CONFLICT DO NOTHING`, return 200 only
   after the commit.
2. **Process**: claim one event with `FOR UPDATE SKIP LOCKED`, lock the payment, apply the state
   machine, write transition and outbox rows in the same transaction. A failing event is retried with
   backoff and set aside after 8 attempts, so it cannot block the queue.
3. **Deliver**: lease an outbox row, POST it with no transaction open, then mark it. Versions of one
   payment are sent in order. Retries back off up to 1 hour and give up about 24 hours after the
   first attempt. While one version waits to be retried, later versions wait with it.
4. **Reconcile**: compare recent payments, recent refunds, unfinished payments and payments with a
   pending refund with the gateway API, repairing each page as it arrives. Most passes read the last
   15 minutes; a full 24-hour sweep runs at start-up and then hourly. Only processed refunds are
   counted. Repairs are synthetic events, so they follow steps 2 and 3 like any webhook.

## Payment states

`created < failed < authorized < captured < partially_refunded < refunded`

A payment only moves forward, so the result does not depend on the order events arrive in. `failed`
ranks low because Razorpay can authorize a payment after reporting it failed (late authorization).
Refunds are tracked by refund ID and amount. A merchant may receive `partially_refunded` or
`refunded` without an earlier `captured` if that webhook was late or lost; `partially_refunded`
always means the money was captured.

The one exception is a failed refund. The payment steps back to what its processed refunds add up to,
and the merchant gets an update with `"reason": "refund_failed"`. It is a correction, not a new sale,
which the merchant contract below already handles. A failed refund stays failed, so arrival order
still does not matter.

## Guarantees

Delivery is at-least-once with an idempotency key, not exactly-once.

| Guarantee | How | Checked by |
|---|---|---|
| An acknowledged event is not lost | 200 only after commit; database error returns 503 | webhook tests, load check L2 |
| Duplicate webhooks have no extra effect | `UNIQUE (gateway, gateway_event_id)` | tests, chaos |
| Out-of-order events converge | ordered states, refunds keyed by ID | property tests, chaos I1 |
| Updates reach the merchant in version order | a version waits for earlier pending ones | tests, chaos I6 |
| One bad event does not stop the queue | retry, then dead-letter | tests |
| A worker crash loses nothing | one transaction for processing, leases for delivery | chaos with `kill -9` |
| Missed webhooks are repaired | reconciler | chaos with drops and an outage |
| No refund is reported that the gateway did not process | only processed refunds are counted | tests, chaos I7 |

## Merchant contract

1. Verify `X-PaySentinel-Signature` (HMAC-SHA256 of `"{timestamp}.{body}"`).
2. Deduplicate on `idempotency_key` **inside the signed body**.
3. Ignore a notification whose `version` is not newer than the last one you applied for that payment.
4. Act on `to_state`, not on the change: ship once, when it is `captured` or `partially_refunded`.

`merchant_mock/main.py` follows these rules.

## Design decisions

- **PostgreSQL is the queue.** The state change and the outgoing message commit in one transaction (a
  transactional outbox), so there is no broker that can disagree with the database. The price is
  polling, and one database bounds throughput.
- **Events are claimed with `FOR UPDATE SKIP LOCKED`.** That locks the event, not the payment, so an
  advisory lock per payment is taken before anything is read. The later `UPDATE` of the payment row
  would serialise two workers too; the advisory lock keeps that true if the statements are reordered.
- **Delivery uses leases, not open transactions.** A crash after sending means the merchant gets the
  update again, which is why it deduplicates.
- **Repairs are synthetic events.** They share the state machine, outbox and audit trail with
  webhooks, and `events.source` records which was which.
- **Refunded money comes from refunds, not totals.** Seen in Test Mode: Razorpay counts a `pending`
  refund in `amount_refunded` and resets it if the refund fails. When that number disagrees, the
  reconciler fetches `/v1/payments/{id}/refunds` and counts only processed ones.
- **What gives out first:** the reconciler's API budget (`RECONCILE_MAX_RPS`), because unfinished
  payments and pending refunds are fetched one at a time, then the single database. The production
  file runs one worker; add more with `--scale worker=3`.

## Limits

- **Tested with Razorpay Test Mode, not live.** Webhooks and the reconciler were both verified
  there: capture, failure, partial and full refunds, a failed refund, and a repair after an
  outage. Test Mode does not simulate late authorization.
- One PostgreSQL instance: no replication or failover.
- After a delivery is dead-lettered, later versions are sent without it. Replaying it later is safe
  only for a merchant that follows rule 3 of the merchant contract.
- The reconciler sweeps the last 24 hours once an hour, so a lost webhook on a payment older than
  15 minutes can take up to an hour to repair. A refund webhook lost on a payment older than 24 hours
  is only noticed while the refund is in that 24-hour list, unless it was already seen pending.
- Unfinished payments from the last 5 days are fetched one by one, 50 per pass at most.

## Quickstart (local)

```bash
git clone [https://github.com/sujeetv-125/PaySentinel.git](https://github.com/sujeetv-125/PaySentinel.git)
cd PaySentinel
docker compose up --build -d
curl localhost:8000/health
```

Dashboard: http://localhost:8000/dashboard. To try the failure demo:

```bash
DEMO_MODE=true docker compose --profile reconcile up --build -d
```

Local ports are bound to 127.0.0.1: app 8000, Postgres 5433, merchant mock 9000, simulator 9100.

`APP_ENV` defaults to `production`. `docker-compose.yml` sets it to `development`; to run a process
outside Docker, copy `.env.example` to `.env` or export `APP_ENV=development`.

## Tests

```bash
docker compose up -d db
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
ruff check .
pytest
```

Tests use their own database (`paysentinel_test`, created automatically) and refuse any database
whose name does not end in `_test`.

## Deploying

Needs a server that runs processes continuously (for example a small VPS with Docker), a domain
pointing at it, and ports 80 and 443 open.

```bash
cp .env.production.example .env      # fill in every value
docker compose -f docker-compose.prod.yml up -d --build
```

Only Caddy is published, with automatic HTTPS. Unless `APP_ENV=development`, the app refuses to
start with the development secrets or without an admin password. Everything except
`/webhooks/razorpay`, `/health` and `/health/pipeline` needs the admin login. In the Razorpay
dashboard, set the webhook URL to `https://<DOMAIN>/webhooks/razorpay` with the same secret, and
enable the `payment.authorized`, `payment.captured`, `payment.failed`, `refund.processed` and
`refund.failed` events.

**Public demo** (simulated data only, on its own server or `.env`): add
`-f docker-compose.demo.yml`. Visitors can view the dashboard and press **Inject failures**, at most
once a minute.

## Operations

| Task | How |
|---|---|
| Deliveries that gave up | `GET /outbox?status=dead`, `POST /outbox/replay-dead` |
| Events that could not be processed | `GET /events/dead`, `POST /events/replay-dead` |
| One payment's history | `GET /payments/{id}` |
| Back up the database (cron) | `scripts/backup.sh` |
| Remove old delivered rows | `docker compose -f docker-compose.prod.yml exec app python -m scripts.prune --days 90` |
| Get told when something is stuck | Point an uptime monitor at `GET /health/pipeline` (503 on dead letters or a backlog) |
| Clear the public demo's data (cron) | `docker compose -f docker-compose.prod.yml -f docker-compose.demo.yml exec -T app python -m scripts.reset_demo` |

Monitoring (local): `docker compose --profile monitoring up -d prometheus grafana`, then
http://localhost:3000 and http://localhost:9090. Alert rules are in `monitoring/alerts.yml`; add
Alertmanager to be notified.

## Chaos and load testing

```bash
python scripts/chaos_run.py --payments 1000 --seed 7
python scripts/load_run.py --users 40 --rate-per-user 5 --duration 60 --workers 1 --delivery-workers 1
```

Both **wipe the pipeline tables** and refuse non-local databases. The chaos run drops, duplicates and
delays webhooks, rate-limits the gateway API, fails the merchant, kills workers with `SIGKILL`, takes
the app down, and adds partial refunds, late authorizations and refunds that stay pending before they
fail. It then checks:

- I1 state matches the gateway, I2 no unprocessed events, I3 all deliveries completed
- I4 the merchant received exactly the outbox keys, I5 no duplicate fulfilment
- I6 the last update the merchant **received** matches the gateway
- I7 the merchant was never told of a refund the gateway did not process

## Results

Measured locally with 1 worker and 1 delivery worker (matching `docker-compose.prod.yml`):

- **Chaos (`--payments 1000 --seed 7`):** 1,000 payments (2,224 gateway events), invariants **I1–I7
  passed**, 0 lost and 0 duplicate effects under the simulated faults ([report](reports/chaos_report.md)).
- **Load (`--users 40 --rate-per-user 5 --duration 60`):** sustained **200.3 req/s**, **p95 81 ms**
  (p99 110 ms), 0 failed requests, checks **L1–L5 passed** ([report](reports/load_report_40u_5r.md)).

## Migrations

Plain `.sql` files in `app/migrations/`, applied once each, in filename order. Every process applies
pending ones as it starts; an advisory lock makes them take turns.