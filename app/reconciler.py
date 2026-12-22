import argparse
import asyncio
import signal
import time

import httpx
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app import db
from app.config import get_settings
from app.state_machine import apply_event

STATUS_TO_EVENT = {
    "authorized": "payment.authorized",
    "captured": "payment.captured",
    "failed": "payment.failed",
    "refunded": "refund.processed",
}


class GatewayRateLimited(Exception):
    pass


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
    url = f"{base_url.rstrip('/')}/v1/payments"
    all_items: list[dict] = []
    skip = 0
    retries_429 = 0
    last_request_at: float | None = None
    min_interval = (1.0 / max_rps) if max_rps > 0 else 0.0

    while True:
        if min_interval > 0 and last_request_at is not None:
            elapsed = time.monotonic() - last_request_at
            if elapsed < min_interval:
                await asyncio.sleep(min_interval - elapsed)

        last_request_at = time.monotonic()
        response = await client.get(
            url,
            params={
                "from": from_ts,
                "to": to_ts,
                "count": page_size,
                "skip": skip,
            },
        )

        if response.status_code == 429:
            retries_429 += 1
            if retries_429 > max_429_retries:
                raise GatewayRateLimited(
                    f"Gateway returned 429 {retries_429} times in a row at skip={skip}"
                )
            sleep_seconds = float(response.headers.get("Retry-After") or 1.0)
            print(f"rate limited, sleeping {sleep_seconds}s", flush=True)
            await asyncio.sleep(sleep_seconds)
            continue

        response.raise_for_status()
        retries_429 = 0
        page = response.json()["items"]
        all_items.extend(page)
        if len(page) < page_size:
            break
        skip += page_size

    return all_items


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
) -> dict[str, int]:
    """Reconcile PaySentinel against the gateway API without editing payments directly.

    Instead of updating the payments table, this injects synthetic events so every
    repair flows through the same code path (state machine, advisory lock, audit
    history, and outbox) as real webhooks. Deterministic unique gateway_event_id
    values make repairs idempotent, and the min_age_seconds grace period avoids
    racing webhooks that are still in flight.
    """
    now = int(time.time())
    items = await fetch_gateway_payments(
        client,
        base_url,
        from_ts=now - lookback_seconds,
        to_ts=now - min_age_seconds,
        page_size=page_size,
        max_rps=max_rps,
    )

    stats = {
        "checked": len(items),
        "matched": 0,
        "repaired_missing": 0,
        "repaired_stale": 0,
        "already_requested": 0,
        "skipped_unprocessed": 0,
        "skipped_conflict": 0,
        "skipped_ahead": 0,
        "skipped_unknown_status": 0,
    }

    for start in range(0, len(items), page_size):
        chunk = items[start : start + page_size]
        payment_ids = [item["id"] for item in chunk]

        async with pool.connection() as conn:
            cursor = await conn.execute(
                """
                SELECT gateway_payment_id, state
                FROM payments
                WHERE gateway = %s AND gateway_payment_id = ANY(%s)
                """,
                (gateway, payment_ids),
            )
            states = dict(await cursor.fetchall())

            cursor = await conn.execute(
                """
                SELECT DISTINCT gateway_payment_id
                FROM events
                WHERE gateway = %s
                  AND processed_at IS NULL
                  AND gateway_payment_id = ANY(%s)
                """,
                (gateway, payment_ids),
            )
            unprocessed = {row[0] for row in await cursor.fetchall()}

        for item in chunk:
            status = item.get("status")
            event_type = STATUS_TO_EVENT.get(status)
            if event_type is None:
                stats["skipped_unknown_status"] += 1
                continue

            payment_id = item["id"]
            if payment_id in unprocessed:
                stats["skipped_unprocessed"] += 1
                continue

            has_row = payment_id in states
            current_state = states.get(payment_id) or "created"
            kind = "stale" if has_row else "missing"

            if current_state == status:
                stats["matched"] += 1
                continue

            result = apply_event(current_state, event_type)
            if current_state == "conflict" or result.new_state == "conflict":
                stats["skipped_conflict"] += 1
                continue
            if not result.changed:
                stats["skipped_ahead"] += 1
                continue

            gateway_event_id = f"reconcile:{payment_id}:{status}"
            payload = {
                "entity": "event",
                "event": event_type,
                "synthetic": True,
                "payload": {"payment": {"entity": item}},
            }

            async with pool.connection() as conn:
                async with conn.transaction():
                    cursor = await conn.execute(
                        """
                        INSERT INTO events (
                            gateway,
                            gateway_event_id,
                            event_type,
                            gateway_payment_id,
                            payload,
                            source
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
                    else:
                        (event_id,) = row
                        await conn.execute(
                            """
                            INSERT INTO repairs (
                                gateway,
                                gateway_payment_id,
                                event_id,
                                kind,
                                state_before,
                                gateway_status
                            )
                            VALUES (%s, %s, %s, %s, %s, %s)
                            """,
                            (
                                gateway,
                                payment_id,
                                event_id,
                                kind,
                                current_state,
                                status,
                            ),
                        )
                        if kind == "missing":
                            stats["repaired_missing"] += 1
                        else:
                            stats["repaired_stale"] += 1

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
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    await db.open_pool()
    print("reconciler started", flush=True)
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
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
                    )
                    if (
                        args.once
                        or stats["repaired_missing"] > 0
                        or stats["repaired_stale"] > 0
                    ):
                        print(stats, flush=True)
                except Exception as exc:
                    print(f"reconciler error: {exc}", flush=True)

                if args.once:
                    break
                await _wait_for_stop(stop, settings.RECONCILE_INTERVAL)
    finally:
        await db.close_pool()
        print("reconciler stopped", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
