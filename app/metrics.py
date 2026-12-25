from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

from app import db
from app.state_machine import STATES

router = APIRouter()

WEBHOOK_RESULTS = ("accepted", "duplicate", "bad_signature", "error")
OUTBOX_STATUSES = ("pending", "delivered", "dead")
REPAIR_KINDS = ("missing", "stale")
PAYMENT_STATES = STATES

WEBHOOK_REQUESTS_TOTAL = Counter(
    "paysentinel_webhook_requests_total",
    "Total number of webhook requests by result.",
    ["result"],
)
for _result in WEBHOOK_RESULTS:
    WEBHOOK_REQUESTS_TOTAL.labels(result=_result)

WEBHOOK_DURATION_SECONDS = Histogram(
    "paysentinel_webhook_duration_seconds",
    "Duration of webhook request handling in seconds.",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)

EVENTS_UNPROCESSED = Gauge(
    "paysentinel_events_unprocessed",
    "Number of events not yet processed.",
)
EVENTS_DEAD = Gauge(
    "paysentinel_events_dead",
    "Events that failed too often and were set aside.",
)
OLDEST_UNPROCESSED_EVENT_AGE_SECONDS = Gauge(
    "paysentinel_oldest_unprocessed_event_age_seconds",
    "Age in seconds of the oldest unprocessed event (0 if none).",
)
OUTBOX_ROWS = Gauge(
    "paysentinel_outbox_rows",
    "Number of outbox rows by status.",
    ["status"],
)
OLDEST_PENDING_OUTBOX_AGE_SECONDS = Gauge(
    "paysentinel_oldest_pending_outbox_age_seconds",
    "Age in seconds of the oldest pending outbox row (0 if none).",
)
# app/delivery.py increments attempts on success as well as failure.
OUTBOX_ATTEMPTS_SUM = Gauge(
    "paysentinel_outbox_attempts_sum",
    "Sum of attempts over all outbox rows.",
)
REPAIRS = Gauge(
    "paysentinel_repairs",
    "Number of repair records by kind.",
    ["kind"],
)
PAYMENTS = Gauge(
    "paysentinel_payments",
    "Number of payments by state.",
    ["state"],
)
METRICS_DB_UP = Gauge(
    "paysentinel_metrics_db_up",
    "1 if database metrics queries succeeded on the last scrape, 0 otherwise.",
)


async def refresh_db_metrics() -> None:
    try:
        if db.pool is None:
            METRICS_DB_UP.set(0)
            return

        outbox_counts = {status: 0 for status in OUTBOX_STATUSES}
        repair_counts = {kind: 0 for kind in REPAIR_KINDS}
        payment_counts = {state: 0 for state in PAYMENT_STATES}

        async with db.pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT COUNT(*),
                       COALESCE(EXTRACT(EPOCH FROM (now() - MIN(received_at))), 0)
                FROM events
                WHERE processed_at IS NULL AND dead_at IS NULL
                """
            )
            unprocessed_count, oldest_unprocessed_age = await cursor.fetchone()

            cursor = await conn.execute("SELECT COUNT(*) FROM events WHERE dead_at IS NOT NULL")
            (dead_events,) = await cursor.fetchone()

            cursor = await conn.execute(
                "SELECT status, COUNT(*) FROM outbox GROUP BY status"
            )
            for status, count in await cursor.fetchall():
                if status in outbox_counts:
                    outbox_counts[status] = count

            cursor = await conn.execute(
                """
                SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at))), 0)
                FROM outbox
                WHERE status = 'pending'
                """
            )
            (oldest_pending_age,) = await cursor.fetchone()

            cursor = await conn.execute(
                "SELECT COALESCE(SUM(attempts), 0) FROM outbox"
            )
            (attempts_sum,) = await cursor.fetchone()

            cursor = await conn.execute(
                "SELECT kind, COUNT(*) FROM repairs GROUP BY kind"
            )
            for kind, count in await cursor.fetchall():
                if kind in repair_counts:
                    repair_counts[kind] = count

            cursor = await conn.execute(
                "SELECT state, COUNT(*) FROM payments GROUP BY state"
            )
            for state, count in await cursor.fetchall():
                if state in payment_counts:
                    payment_counts[state] = count
    except Exception:
        METRICS_DB_UP.set(0)
        return

    EVENTS_UNPROCESSED.set(unprocessed_count)
    EVENTS_DEAD.set(dead_events)
    OLDEST_UNPROCESSED_EVENT_AGE_SECONDS.set(float(oldest_unprocessed_age))
    for status, count in outbox_counts.items():
        OUTBOX_ROWS.labels(status=status).set(count)
    OLDEST_PENDING_OUTBOX_AGE_SECONDS.set(float(oldest_pending_age))
    OUTBOX_ATTEMPTS_SUM.set(attempts_sum)
    for kind, count in repair_counts.items():
        REPAIRS.labels(kind=kind).set(count)
    for state, count in payment_counts.items():
        PAYMENTS.labels(state=state).set(count)
    METRICS_DB_UP.set(1)


@router.get("/metrics")
async def metrics() -> Response:
    await refresh_db_metrics()
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
