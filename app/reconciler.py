"""Compare PaySentinel with the gateway API and repair what webhooks missed.

Payments are never edited here. A repair is a synthetic event, so it goes
through the same state machine, lock, audit history and outbox as a webhook.
Each pass looks at three things: recently created payments, recent refunds
(which may belong to old payments) and unfinished payments, one by one.
"""

import argparse
import asyncio
import logging
import signal
import time
from urllib.parse import quote

import httpx
import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app import db
from app.config import get_settings
from app.jsonsafe import storable
from app.migrate import run_migrations
from app.state_machine import apply_event
from app.telemetry import setup_logging

log = logging.getLogger("paysentinel.reconciler")

STATUS_TO_EVENT = {
    "authorized": "payment.authorized",
    "captured": "payment.captured",
    "failed": "payment.failed",
    "refunded": "refund.processed",
}


class GatewayRateLimited(Exception):
    pass


class Gateway:
    """Throttled GET access to the gateway API, with bounded 429 retries."""

    def __init__(
        self, client: httpx.AsyncClient, base_url: str, max_rps: float, max_429_retries: int = 5
    ) -> None:
        self.client = client
        self.base_url = base_url.rstrip("/")
        self.min_interval = (1.0 / max_rps) if max_rps > 0 else 0.0
        self.max_429_retries = max_429_retries
        self.last_request_at: float | None = None

    async def get(self, path: str, params: dict | None = None) -> httpx.Response:
        retries = 0
        while True:
            if self.min_interval and self.last_request_at is not None:
                wait = self.min_interval - (time.monotonic() - self.last_request_at)
                if wait > 0:
                    await asyncio.sleep(wait)
            self.last_request_at = time.monotonic()
            response = await self.client.get(self.base_url + path, params=params)
            if response.status_code != 429:
                return response
            retries += 1
            if retries > self.max_429_retries:
                raise GatewayRateLimited(f"429 {retries} times in a row on {path}")
            delay = float(response.headers.get("Retry-After") or 1.0)
            log.warning("rate limited, sleeping %ss", delay)
            await asyncio.sleep(delay)

    async def list(self, resource: str, *, from_ts: int, to_ts: int, page_size: int) -> list[dict]:
        items: list[dict] = []
        while True:
            response = await self.get(
                f"/v1/{resource}",
                {"from": from_ts, "to": to_ts, "count": page_size, "skip": len(items)},
            )
            response.raise_for_status()
            page = storable(response.json()["items"])
            items.extend(page)
            if len(page) < page_size:
                return items

    async def payment(self, payment_id: str) -> dict | None:
        response = await self.get(f"/v1/payments/{quote(payment_id, safe='')}")
        if response.status_code in (400, 404):
            return None
        response.raise_for_status()
        return storable(response.json())


async def fetch_gateway_payments(
    client: httpx.AsyncClient,
    base_url: str,
    *,
    from_ts: int,
    to_ts: int,
    page_size: int = 100,
    max_rps: float = 5.0,
    max_429_retries: int = 5,
) -> list[dict]:
    gateway = Gateway(client, base_url, max_rps, max_429_retries)
    return await gateway.list("payments", from_ts=from_ts, to_ts=to_ts, page_size=page_size)


def gateway_state(item: dict) -> str | None:
    """The PaySentinel state a gateway payment should be in, or None if unknown.

    Razorpay keeps a partially refunded payment at status "captured".
    """
    status = item.get("status")
    if status == "captured" and (item.get("amount_refunded") or 0) > 0:
        return "partially_refunded"
    return status if status in STATUS_TO_EVENT else None


async def _local_view(
    pool: AsyncConnectionPool, gateway: str, payment_ids: list[str]
) -> tuple[dict, set]:
    """Return {payment_id: (state, refunded_paise)} and the ids with queued events."""
    async with pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT gateway_payment_id, state, refunded_paise FROM payments
            WHERE gateway = %s AND gateway_payment_id = ANY(%s)
            """,
            (gateway, payment_ids),
        )
        rows = {r[0]: (r[1], r[2]) for r in await cursor.fetchall()}
        cursor = await conn.execute(
            """
            SELECT DISTINCT gateway_payment_id FROM events
            WHERE gateway = %s AND gateway_payment_id = ANY(%s)
              AND processed_at IS NULL AND dead_at IS NULL
            """,
            (gateway, payment_ids),
        )
        return rows, {r[0] for r in await cursor.fetchall()}


async def _repair(
    pool: AsyncConnectionPool,
    gateway: str,
    item: dict,
    local: tuple[str, int] | None,
    stats: dict[str, int],
    refund: dict | None = None,
) -> None:
    """Inject a synthetic event if the gateway is ahead of us for this payment."""
    target = gateway_state(item)
    if target is None:
        stats["skipped_unknown_status"] += 1
        return

    payment_id = item["id"]
    current, refunded = local or ("created", 0)
    reported = item.get("amount_refunded") or 0
    more_refunded = reported > refunded
    if refund and refund.get("status") == "failed":
        # Always reported: the merchant must hear of it even if no total changes.
        event_type = "refund.failed"
        gateway_event_id = f"reconcile:refund-failed:{refund['id']}"
    else:
        if current == target and not more_refunded:
            stats["matched"] += 1
            if refund:  # already reflected in our totals: just remember the refund id
                async with pool.connection() as conn:
                    await conn.execute(
                        """
                        INSERT INTO refunds (gateway, gateway_refund_id, gateway_payment_id, amount_paise)
                        VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
                        """,
                        (gateway, refund["id"], payment_id, refund["amount"]),
                    )
            return

        partial = target == "partially_refunded"
        event_type = "refund.processed" if (refund or partial) else STATUS_TO_EVENT[item["status"]]
        if not apply_event(current, event_type, partial=partial).changed and not more_refunded:
            stats["skipped_ahead"] += 1
            return

        # Deterministic ids make repairs idempotent.
        if refund:
            gateway_event_id = f"reconcile:refund:{refund['id']}"
        elif partial:
            gateway_event_id = f"reconcile:{payment_id}:{target}:{reported}"
        else:
            gateway_event_id = f"reconcile:{payment_id}:{item['status']}"
    entities = {"payment": {"entity": item}}
    if refund:
        entities["refund"] = {"entity": refund}
    payload = {"entity": "event", "event": event_type, "synthetic": True, "payload": entities}
    kind = "stale" if local else "missing"

    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                """
                INSERT INTO events (
                    gateway, gateway_event_id, event_type, gateway_payment_id, payload, source
                )
                VALUES (%s, %s, %s, %s, %s, 'reconciler')
                ON CONFLICT (gateway, gateway_event_id) DO NOTHING
                RETURNING id
                """,
                (gateway, gateway_event_id, event_type, payment_id, Jsonb(payload)),
            )
            row = await cursor.fetchone()
            if row is None:
                stats["already_requested"] += 1
                return
            await conn.execute(
                """
                INSERT INTO repairs (
                    gateway, gateway_payment_id, event_id, kind, state_before, gateway_status
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (gateway, payment_id, row[0], kind, current, target),
            )
    stats[f"repaired_{kind}"] += 1


async def _repair_safely(
    pool: AsyncConnectionPool,
    gateway: str,
    item: dict,
    local: tuple[str, int] | None,
    stats: dict[str, int],
    refund: dict | None = None,
) -> None:
    """Repair one payment. A record that cannot be handled must not end the pass."""
    try:
        await _repair(pool, gateway, item, local, stats, refund=refund)
    except psycopg.OperationalError:
        raise  # the database is unavailable, so fail the whole pass and retry later
    except Exception:
        stats["errors"] += 1
        payment_id = item.get("id") if isinstance(item, dict) else item
        log.exception("could not repair payment %r", payment_id)


def _with_ids(records: list, *keys: str) -> list[dict]:
    """The records that carry every id in `keys`. The rest cannot be acted on."""
    return [
        record for record in records
        if isinstance(record, dict) and all(isinstance(record.get(key), str) for key in keys)
    ]


def _is_news(refund: dict, recorded: dict[str, str]) -> bool:
    """Not recorded yet, or recorded as processed and failed since."""
    was = recorded.get(refund["id"])
    return was is None or (refund["status"] == "failed" and was != "failed")


async def _check_payment(
    pool: AsyncConnectionPool, api: Gateway, gateway: str, payment_id: str
) -> dict | None:
    """Fetch one payment. None if the gateway does not have it or the call failed.

    The check is recorded before the call, so a payment that keeps failing moves
    to the back of the re-check queue instead of staying at the front.
    """
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE payments SET last_checked_at = now() WHERE gateway = %s AND gateway_payment_id = %s",
            (gateway, payment_id),
        )
    try:
        return await api.payment(payment_id)
    except (httpx.HTTPError, ValueError) as exc:  # ValueError: the body is not JSON
        log.warning("could not fetch payment %s: %s: %s", payment_id, type(exc).__name__, exc)
        return None


async def reconcile_once(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    *,
    base_url: str,
    gateway: str = "razorpay",
    min_age_seconds: int,
    lookback_seconds: int,
    page_size: int = 100,
    max_rps: float = 5.0,
    refunds: bool = True,
    recheck_seconds: int = 0,
    recheck_limit: int = 50,
) -> dict[str, int]:
    """Run one pass. The min_age_seconds grace avoids racing in-flight webhooks."""
    now = int(time.time())
    api = Gateway(client, base_url, max_rps)
    window = {"from_ts": now - lookback_seconds, "to_ts": now - min_age_seconds}
    # Refunds are listed first, so the payments listed afterwards already include them.
    all_refunds: list = []
    if refunds:
        try:
            all_refunds = await api.list("refunds", page_size=page_size, **window)
        except (httpx.HTTPError, ValueError) as exc:  # payments can still be repaired
            log.warning("could not list refunds: %s: %s", type(exc).__name__, exc)
    all_payments = await api.list("payments", page_size=page_size, **window)
    items = _with_ids(all_payments, "id")
    listed = {item["id"]: item for item in items}
    usable_refunds = _with_ids(all_refunds, "id", "payment_id")
    recent = [r for r in usable_refunds if r.get("status") in ("processed", "failed")]
    stats = dict.fromkeys(
        (
            "checked", "matched", "repaired_missing", "repaired_stale", "already_requested",
            "skipped_unprocessed", "skipped_ahead", "skipped_unknown_status", "rechecked", "errors",
        ),
        0,
    )
    stats["checked"] = len(all_payments)
    unusable = len(all_payments) - len(items) + len(all_refunds) - len(usable_refunds)
    if unusable:
        stats["errors"] += unusable
        log.warning("ignored %s gateway records that have no id", unusable)

    for start in range(0, len(items), page_size):
        chunk = items[start : start + page_size]
        local, queued = await _local_view(pool, gateway, [item["id"] for item in chunk])
        for item in chunk:
            if item["id"] in queued:
                stats["skipped_unprocessed"] += 1
            else:
                await _repair_safely(pool, gateway, item, local.get(item["id"]), stats)

    if recent:
        async with pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT gateway_refund_id, status FROM refunds
                WHERE gateway = %s AND gateway_refund_id = ANY(%s)
                """,
                (gateway, [r["id"] for r in recent]),
            )
            recorded = dict(await cursor.fetchall())
        for refund in (r for r in recent if _is_news(r, recorded)):
            payment_id = refund["payment_id"]
            item = listed.get(payment_id) or await _check_payment(pool, api, gateway, payment_id)
            if item is None:
                continue
            local, queued = await _local_view(pool, gateway, [payment_id])
            if payment_id not in queued:
                await _repair_safely(
                    pool, gateway, item, local.get(payment_id), stats, refund=refund
                )

    if recheck_seconds > 0:
        async with pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT gateway_payment_id FROM payments
                WHERE gateway = %s
                  AND state IN ('created', 'failed', 'authorized')
                  AND created_at > now() - make_interval(secs => %s)
                  AND updated_at <= now() - make_interval(secs => %s)
                  AND NOT (gateway_payment_id = ANY(%s))
                ORDER BY last_checked_at NULLS FIRST, created_at
                LIMIT %s
                """,
                (gateway, recheck_seconds, min_age_seconds, list(listed), recheck_limit),
            )
            unfinished = [row[0] for row in await cursor.fetchall()]
        for payment_id in unfinished:
            item = await _check_payment(pool, api, gateway, payment_id)
            if item is None:
                continue
            stats["rechecked"] += 1
            local, queued = await _local_view(pool, gateway, [payment_id])
            if payment_id not in queued:
                await _repair_safely(pool, gateway, item, local.get(payment_id), stats)

    return stats


async def _wait_for_stop(stop: asyncio.Event, timeout: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=timeout)
    except TimeoutError:
        pass


async def main() -> None:
    parser = argparse.ArgumentParser(description="PaySentinel reconciler")
    parser.add_argument("--once", action="store_true", help="Run a single pass and exit")
    args = parser.parse_args()

    settings = get_settings()
    setup_logging()
    auth = None
    if settings.RAZORPAY_KEY_ID:
        auth = (settings.RAZORPAY_KEY_ID, settings.RAZORPAY_KEY_SECRET)
    elif "api.razorpay.com" in settings.GATEWAY_API_BASE_URL:
        raise SystemExit("Set RAZORPAY_KEY_ID and RAZORPAY_KEY_SECRET to use the Razorpay API")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await db.open_pool()
    try:
        await run_migrations(db.pool)
        log.info("reconciler started")
        async with httpx.AsyncClient(timeout=10.0, auth=auth) as client:
            while not stop.is_set():
                try:
                    stats = await reconcile_once(
                        db.pool,
                        client,
                        base_url=settings.GATEWAY_API_BASE_URL,
                        min_age_seconds=settings.RECONCILE_MIN_AGE_SECONDS,
                        lookback_seconds=settings.RECONCILE_LOOKBACK_SECONDS,
                        page_size=settings.RECONCILE_PAGE_SIZE,
                        max_rps=settings.RECONCILE_MAX_RPS,
                        recheck_seconds=settings.RECONCILE_RECHECK_SECONDS,
                        recheck_limit=settings.RECONCILE_RECHECK_LIMIT,
                    )
                    if args.once or any(
                        stats[key] for key in ("repaired_missing", "repaired_stale", "errors")
                    ):
                        print(stats, flush=True)
                except Exception:
                    log.exception("reconciler error")

                if args.once:
                    break
                await _wait_for_stop(stop, settings.RECONCILE_INTERVAL)
    finally:
        await db.close_pool()
        log.info("reconciler stopped")


if __name__ == "__main__":
    asyncio.run(main())
