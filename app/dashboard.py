from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, JSONResponse

from app import db
from app.config import get_settings
from app.state_machine import STATES

router = APIRouter()

DASHBOARD_HTML_PATH = Path(__file__).resolve().parent / "static" / "dashboard.html"

OUTBOX_STATUSES = ("pending", "delivered", "dead")
REPAIR_KINDS = ("missing", "stale")
PAYMENT_STATES = STATES


@router.get("/dashboard", response_class=HTMLResponse)
async def dashboard_page() -> HTMLResponse:
    return HTMLResponse(content=DASHBOARD_HTML_PATH.read_text(encoding="utf-8"))


@router.get("/dashboard/summary")
async def dashboard_summary():
    try:
        if db.pool is None:
            return JSONResponse(status_code=503, content={"db_up": False})

        outbox_counts = {status: 0 for status in OUTBOX_STATUSES}
        repair_counts = {kind: 0 for kind in REPAIR_KINDS}
        repairs_total = 0
        payment_counts = {state: 0 for state in PAYMENT_STATES}

        async with db.pool.connection() as conn:
            cursor = await conn.execute("SELECT COUNT(*) FROM events")
            (events_total,) = await cursor.fetchone()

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
            (events_dead,) = await cursor.fetchone()

            cursor = await conn.execute(
                "SELECT status, COUNT(*) FROM outbox GROUP BY status"
            )
            for status, count in await cursor.fetchall():
                if status in outbox_counts:
                    outbox_counts[status] = int(count)

            cursor = await conn.execute(
                """
                SELECT COALESCE(EXTRACT(EPOCH FROM (now() - MIN(created_at))), 0)
                FROM outbox
                WHERE status = 'pending'
                """
            )
            (oldest_pending_age,) = await cursor.fetchone()

            cursor = await conn.execute(
                "SELECT kind, COUNT(*) FROM repairs GROUP BY kind"
            )
            for kind, count in await cursor.fetchall():
                if kind in repair_counts:
                    repair_counts[kind] = int(count)
                    repairs_total += int(count)

            cursor = await conn.execute(
                "SELECT state, COUNT(*) FROM payments GROUP BY state"
            )
            for state, count in await cursor.fetchall():
                if state in payment_counts:
                    payment_counts[state] = int(count)
    except Exception:
        return JSONResponse(status_code=503, content={"db_up": False})

    return {
        "db_up": True,
        "demo_mode": get_settings().DEMO_MODE,
        "payments_by_state": payment_counts,
        "events": {
            "total": int(events_total),
            "unprocessed": int(unprocessed_count),
            "dead": int(events_dead),
            "oldest_unprocessed_age_seconds": float(oldest_unprocessed_age),
        },
        "outbox": {
            "pending": outbox_counts["pending"],
            "delivered": outbox_counts["delivered"],
            "dead": outbox_counts["dead"],
            "oldest_pending_age_seconds": float(oldest_pending_age),
        },
        "repairs": {
            "total": repairs_total,
            "missing": repair_counts["missing"],
            "stale": repair_counts["stale"],
        },
    }
