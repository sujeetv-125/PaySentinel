"""Compare PaySentinel with the gateway API and repair what webhooks missed.

Payments are never edited here. A repair is a synthetic event, so it goes
through the same state machine, lock, audit history and outbox as a webhook.
Each pass looks at three things: recently created payments, recent refunds
(which may belong to old payments), and unfinished payments or payments with a
pending refund, one by one. Only processed refunds are counted, because a
pending one can still fail.
"""

import argparse
import asyncio
import logging
import signal
import time
from collections import defaultdict
from collections.abc import Sequence
from urllib.parse import quote

import httpx
import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app import db
from app.config import get_settings
from app.jsonsafe import storable
from app.migrate import run_migrations
from app.privacy import without_customer_details
from app.state_machine import apply_event
from app.telemetry import setup_logging

log = logging.getLogger("paysentinel.reconciler")

STATUS_TO_EVENT = {
    "authorized": "payment.authorized",
    "captured": "payment.captured",
    "failed": "payment.failed",
    "refunded": "refund.processed",
}
REFUND_STATUSES = ("pending", "processed", "failed")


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

    async def pages(self, resource: str, *, from_ts: int, to_ts: int, page_size: int):
        """Yield a list endpoint one page at a time."""
        skip = 0
        while True:
            response = await self.get(
                f"/v1/{resource}",
                {"from": from_ts, "to": to_ts, "count": page_size, "skip": skip},
            )
            response.raise_for_status()
            page = storable(response.json()["items"])
            yield page
            if len(page) < page_size:
                return
            skip += len(page)

    async def list(self, resource: str, *, from_ts: int, to_ts: int, page_size: int) -> list[dict]:
        pages = self.pages(resource, from_ts=from_ts, to_ts=to_ts, page_size=page_size)
        return [item async for page in pages for item in page]

    async def payment(self, payment_id: str) -> dict | None:
        response = await self.get(f"/v1/payments/{quote(payment_id, safe='')}")
        if response.status_code in (400, 404):
            return None
        response.raise_for_status()
        return storable(response.json())

    async def refunds_of(self, payment_id: str) -> Sequence | None:
        """Every refund of one payment, or None if they could not be fetched."""
        try:
            response = await self.get(
                f"/v1/payments/{quote(payment_id, safe='')}/refunds", {"count": 100}
            )
            response.raise_for_status()
            return storable(response.json()["items"])
        except (httpx.HTTPError, ValueError, KeyError, TypeError) as exc:
            log.warning("could not fetch refunds of %s: %s: %s", payment_id, type(exc).__name__, exc)
            return None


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


def settled_view(item: dict, refunds: list[dict]) -> dict:
    """The payment as its processed refunds describe it.

    Razorpay counts a pending refund in amount_refunded and takes it back if the
    refund fails, so only processed refunds are money that has left.
    """
    processed = sum(r["amount"] for r in refunds if r["status"] == "processed")
    amount, status = item.get("amount"), item.get("status")
    full = type(amount) is int and processed >= amount
    if status in ("captured", "refunded"):
        if full:
            status = "refunded"
        elif item.get("captured") is False:
            status = "authorized"  # an automatic refund of a payment never captured
        else:
            status = "captured"
    return {
        **item,
        "status": status,
        "amount_refunded": processed,
        "refund_status": "full" if full else "partial" if processed else None,
    }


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
    payload = without_customer_details(
        {"entity": "event", "event": event_type, "synthetic": True, "payload": entities}
    )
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


def _refund_records(records: Sequence) -> list[dict]:
    """The refunds that can be counted: an id, a positive amount and a known status."""
    return [
        record for record in _with_ids(records, "id")
        if type(record.get("amount")) is int and record["amount"] > 0
        and record.get("status") in REFUND_STATUSES
    ]


async def _recorded_refunds(
    pool: AsyncConnectionPool, gateway: str, refund_ids: list[str]
) -> dict[str, str]:
    """Return {refund_id: status} for the refunds already stored."""
    async with pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT gateway_refund_id, status FROM refunds
            WHERE gateway = %s AND gateway_refund_id = ANY(%s)
            """,
            (gateway, refund_ids),
        )
        return dict(await cursor.fetchall())


async def _set_refund_pending(
    pool: AsyncConnectionPool, gateway: str, payment_id: str, pending: bool
) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            """
            UPDATE payments SET refund_pending = %s
            WHERE gateway = %s AND gateway_payment_id = %s AND refund_pending <> %s
            """,
            (pending, gateway, payment_id, pending),
        )


async def _reconcile_payment(
    pool: AsyncConnectionPool,
    api: Gateway,
    gateway: str,
    item: dict,
    local: tuple[str, int] | None,
    stats: dict[str, int],
    listed_refunds: Sequence[dict] = (),
    look_up_refunds: bool = False,
) -> None:
    """Repair one payment, counting only refunds that have been processed.

    Its refunds are fetched only when amount_refunded disagrees with ours, the
    refund list names it, or one of its refunds was pending last time.
    """
    state, refunded = local or ("created", 0)
    reported = item.get("amount_refunded") or 0
    if type(reported) is not int:
        raise TypeError(f"amount_refunded is not a number: {reported!r}")
    disagrees = reported != refunded or (item.get("status") == "refunded" and state != "refunded")
    if not (disagrees or listed_refunds or look_up_refunds):
        await _repair(pool, gateway, item, local, stats)
        return

    payment_id = item["id"]
    fetched = await api.refunds_of(payment_id)
    known = {r["id"]: r for r in _refund_records(listed_refunds)}
    known.update({r["id"]: r for r in _refund_records(fetched or [])})
    if fetched is not None:
        pending = any(r["status"] == "pending" for r in known.values())
        await _set_refund_pending(pool, gateway, payment_id, pending)

    view = settled_view(item, list(known.values()))
    recorded = await _recorded_refunds(pool, gateway, list(known))
    news = [r for r in known.values() if r["status"] != "pending" and _is_news(r, recorded)]
    for refund in news:
        await _repair(pool, gateway, view, local, stats, refund=refund)
    if not news:
        await _repair(pool, gateway, view, local, stats)


async def _reconcile_safely(
    pool: AsyncConnectionPool,
    api: Gateway,
    gateway: str,
    item: dict,
    local: tuple[str, int] | None,
    stats: dict[str, int],
    listed_refunds: Sequence[dict] = (),
    look_up_refunds: bool = False,
) -> None:
    """Repair one payment. A record that cannot be handled must not end the pass."""
    try:
        await _reconcile_payment(
            pool, api, gateway, item, local, stats, listed_refunds, look_up_refunds
        )
    except (psycopg.OperationalError, GatewayRateLimited):
        raise  # nothing else would work either, so fail the pass and retry later
    except Exception:
        stats["errors"] += 1
        payment_id = item.get("id") if isinstance(item, dict) else item
        log.exception("could not repair payment %r", payment_id)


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
    recheck_every_seconds: int = 0,
) -> dict[str, int]:
    """Run one pass. The min_age_seconds grace avoids racing in-flight webhooks."""
    now = int(time.time())
    api = Gateway(client, base_url, max_rps)
    window = {"from_ts": now - lookback_seconds, "to_ts": now - min_age_seconds}
    stats = dict.fromkeys(
        (
            "checked", "matched", "repaired_missing", "repaired_stale", "already_requested",
            "skipped_unprocessed", "skipped_ahead", "skipped_unknown_status", "rechecked", "errors",
            "list_failures",
        ),
        0,
    )
    # Refunds are listed first, so the payments listed afterwards already include them.
    all_refunds: list = []
    if refunds:
        try:
            async for page in api.pages("refunds", page_size=page_size, **window):
                all_refunds.extend(page)
        except (httpx.HTTPError, ValueError) as exc:  # payments can still be repaired
            stats["list_failures"] += 1
            log.warning("could not list refunds: %s: %s", type(exc).__name__, exc)
    usable_refunds = _with_ids(all_refunds, "id", "payment_id")
    unusable = len(all_refunds) - len(usable_refunds)

    # Payments named by a refund that is new to us or still pending.
    recorded = await _recorded_refunds(pool, gateway, [r["id"] for r in usable_refunds])
    refunds_to_check: dict[str, list[dict]] = defaultdict(list)
    for refund in usable_refunds:
        status = refund.get("status")
        if status == "pending" or (status in ("processed", "failed") and _is_news(refund, recorded)):
            refunds_to_check[refund["payment_id"]].append(refund)

    # Each page is repaired before the next is fetched, so a failure keeps the work done.
    listed: dict[str, dict] = {}
    handled: set[str] = set()
    pages = api.pages("payments", page_size=page_size, **window)
    while True:
        try:
            page = await anext(pages)
        except StopAsyncIteration:
            break
        except (httpx.HTTPError, ValueError) as exc:  # refunds and re-checks can still run
            stats["list_failures"] += 1
            log.warning("could not list every payment: %s: %s", type(exc).__name__, exc)
            break
        items = _with_ids(page, "id")
        stats["checked"] += len(page)
        unusable += len(page) - len(items)
        listed.update((item["id"], item) for item in items)
        local, queued = await _local_view(pool, gateway, [item["id"] for item in items])
        for item in items:
            payment_id = item["id"]
            if payment_id in queued:
                stats["skipped_unprocessed"] += 1
                continue
            handled.add(payment_id)
            await _reconcile_safely(
                pool, api, gateway, item, local.get(payment_id), stats,
                listed_refunds=refunds_to_check.get(payment_id, ()),
            )
    if unusable:
        stats["errors"] += unusable
        log.warning("ignored %s gateway records that have no id", unusable)

    for payment_id, its_refunds in refunds_to_check.items():
        if payment_id in handled:
            continue
        item = listed.get(payment_id) or await _check_payment(pool, api, gateway, payment_id)
        if item is None:
            continue
        local, queued = await _local_view(pool, gateway, [payment_id])
        if payment_id not in queued:
            handled.add(payment_id)
            await _reconcile_safely(
                pool, api, gateway, item, local.get(payment_id), stats, listed_refunds=its_refunds
            )

    if recheck_seconds > 0:
        async with pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT gateway_payment_id, refund_pending FROM payments
                WHERE gateway = %s
                  AND NOT (gateway_payment_id = ANY(%s))
                  AND (refund_pending OR (
                        state IN ('created', 'failed', 'authorized')
                        AND created_at > now() - make_interval(secs => %s)
                        AND updated_at <= now() - make_interval(secs => %s)
                  ))
                  AND (last_checked_at IS NULL
                       OR last_checked_at <= now() - make_interval(secs => %s))
                ORDER BY last_checked_at NULLS FIRST, created_at
                LIMIT %s
                """,
                (
                    gateway, list(handled | set(listed)), recheck_seconds, min_age_seconds,
                    recheck_every_seconds, recheck_limit,
                ),
            )
            due = await cursor.fetchall()
        for payment_id, refund_pending in due:
            item = await _check_payment(pool, api, gateway, payment_id)
            if item is None:
                continue
            stats["rechecked"] += 1
            local, queued = await _local_view(pool, gateway, [payment_id])
            if payment_id not in queued:
                await _reconcile_safely(
                    pool, api, gateway, item, local.get(payment_id), stats,
                    look_up_refunds=refund_pending,
                )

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
            next_sweep = 0.0
            while not stop.is_set():
                sweep = time.monotonic() >= next_sweep
                lookback = settings.RECONCILE_LOOKBACK_SECONDS
                if not sweep:
                    lookback = min(lookback, settings.RECONCILE_RECENT_SECONDS)
                try:
                    stats = await reconcile_once(
                        db.pool,
                        client,
                        base_url=settings.GATEWAY_API_BASE_URL,
                        min_age_seconds=settings.RECONCILE_MIN_AGE_SECONDS,
                        lookback_seconds=lookback,
                        page_size=settings.RECONCILE_PAGE_SIZE,
                        max_rps=settings.RECONCILE_MAX_RPS,
                        recheck_seconds=settings.RECONCILE_RECHECK_SECONDS,
                        recheck_limit=settings.RECONCILE_RECHECK_LIMIT,
                        recheck_every_seconds=settings.RECONCILE_RECHECK_EVERY_SECONDS,
                    )
                    if sweep and not stats["list_failures"]:  # otherwise sweep again next pass
                        next_sweep = time.monotonic() + settings.RECONCILE_SWEEP_INTERVAL
                    if args.once or any(
                        stats[key]
                        for key in ("repaired_missing", "repaired_stale", "errors", "list_failures")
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
