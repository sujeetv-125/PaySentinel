"""Deliver one pending outbox row to the merchant.

A row is claimed with a short lease, sent with no database transaction open,
then marked. If the worker dies mid-send, the lease expires and the row is sent
again; the merchant deduplicates on the idempotency key.
"""

import asyncio
import hashlib
import hmac
import json
import logging
import random
import time

import httpx
from psycopg_pool import AsyncConnectionPool

from app.telemetry import DELIVERY_ATTEMPTS, DELIVERY_DURATION

log = logging.getLogger("paysentinel.delivery")


def sign(secret: str, timestamp: str, body: bytes) -> str:
    """Return HMAC-SHA256 hex digest over '{timestamp}.' + body."""
    message = f"{timestamp}.".encode("utf-8") + body
    return hmac.new(secret.encode("utf-8"), message, hashlib.sha256).hexdigest()


def compute_backoff(attempts: int, base: float, cap: float) -> float:
    """Jittered exponential backoff seconds (attempts >= 1)."""
    raw = min(cap, base * (2 ** (attempts - 1)))
    return raw * random.uniform(0.5, 1.0)


async def _claim(pool: AsyncConnectionPool, lease_seconds: float) -> tuple | None:
    async with pool.connection() as conn:
        cursor = await conn.execute(
            """
            UPDATE outbox
            SET locked_until = now() + make_interval(secs => %s), lease_token = gen_random_uuid()
            WHERE id = (
                SELECT o.id
                FROM outbox o
                WHERE o.status = 'pending'
                  AND o.next_attempt_at <= now()
                  AND (o.locked_until IS NULL OR o.locked_until <= now())
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox p
                      WHERE p.payment_id = o.payment_id
                        AND p.status = 'pending'
                        AND p.version < o.version
                  )
                ORDER BY o.next_attempt_at
                LIMIT 1
                FOR UPDATE OF o SKIP LOCKED
            )
            RETURNING id, idempotency_key, payload, attempts, lease_token
            """,
            (lease_seconds,),
        )
        return await cursor.fetchone()


async def _send(
    client: httpx.AsyncClient, url: str, secret: str, key: str, payload: dict, deadline: float
) -> str | None:
    """POST the signed payload. Returns None on success, else a short error."""
    body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    timestamp = str(int(time.time()))
    headers = {
        "Content-Type": "application/json",
        "X-Idempotency-Key": key,
        "X-PaySentinel-Timestamp": timestamp,
        "X-PaySentinel-Signature": sign(secret, timestamp, body),
    }
    try:
        # httpx timeouts apply to each read, so a trickling response needs a total limit.
        async with asyncio.timeout(deadline):
            response = await client.post(url, content=body, headers=headers)
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"[:500]
    if 200 <= response.status_code < 300:
        return None
    return f"http {response.status_code}"


async def deliver_one(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    *,
    url: str,
    secret: str,
    max_attempts: int,
    backoff_base: float,
    backoff_cap: float,
    max_age: float | None = None,
    lease_seconds: float = 30.0,
) -> bool:
    """Claim and deliver one outbox row.

    Returns False if nothing is deliverable, True if a row was attempted. A row
    goes dead after `max_attempts` failures, or once it has been failing for
    `max_age` seconds, counted from its first attempt. A failure that will be
    retried also defers the payment's later updates to the same time.
    """
    claimed = await _claim(pool, lease_seconds)
    if claimed is None:
        return False
    outbox_id, key, payload, attempts, token = claimed
    attempts += 1

    started = time.monotonic()
    # Give up before the lease does, or another worker would send this row too.
    error = await _send(client, url, secret, key, payload, deadline=lease_seconds * 0.8)
    DELIVERY_DURATION.observe(time.monotonic() - started)
    DELIVERY_ATTEMPTS.labels("ok" if error is None else "error").inc()

    async with pool.connection() as conn:
        if error is None:
            await conn.execute(
                """
                UPDATE outbox
                SET status = 'delivered', attempts = %s, delivered_at = now(),
                    last_error = NULL, locked_until = NULL, lease_token = NULL
                WHERE id = %s AND lease_token = %s
                """,
                (attempts, outbox_id, token),
            )
        else:
            cursor = await conn.execute(
                """
                UPDATE outbox
                SET attempts = %s,
                    last_error = %s,
                    -- SET reads the old row, so attempts = 0 is the first attempt.
                    retry_since = CASE WHEN attempts = 0 THEN now() ELSE retry_since END,
                    status = CASE
                        WHEN %s >= %s
                            OR (attempts > 0 AND now() - retry_since >= make_interval(secs => %s))
                        THEN 'dead' ELSE 'pending' END,
                    next_attempt_at = now() + make_interval(secs => %s),
                    locked_until = NULL, lease_token = NULL
                WHERE id = %s AND lease_token = %s
                RETURNING status, payment_id, version, next_attempt_at
                """,
                (
                    attempts,
                    error,
                    attempts,
                    max_attempts,
                    max_age if max_age is not None else 10**9,
                    compute_backoff(attempts, backoff_base, backoff_cap),
                    outbox_id,
                    token,
                ),
            )
            row = await cursor.fetchone()
            if row and row[0] == "pending":
                # Later versions cannot be sent before this one. Make them wait too,
                # so they do not sit at the front of the claim order meanwhile.
                _, payment_id, version, retry_at = row
                await conn.execute(
                    """
                    UPDATE outbox SET next_attempt_at = %s
                    WHERE payment_id = %s AND version > %s AND status = 'pending'
                    """,
                    (retry_at, payment_id, version),
                )
            if row and row[0] == "dead":
                log.error("delivery %s is dead after %s attempts: %s", key, attempts, error)
            else:
                log.warning("delivery %s failed (attempt %s): %s", key, attempts, error)
    return True
