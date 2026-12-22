import hashlib
import hmac
import json
import random
import time

import httpx
from psycopg_pool import AsyncConnectionPool


def compute_backoff(attempts: int, base: float, cap: float) -> float:
    """Return jittered exponential backoff delay in seconds for failed attempts >= 1."""
    if base == 0:
        return 0.0
    delay = min(cap, base * 2 ** (attempts - 1))
    return delay * random.uniform(0.5, 1.0)


def sign(secret: str, timestamp: str, body: bytes) -> str:
    """Return hex HMAC-SHA256 signature over '{timestamp}.{body}'."""
    return hmac.new(
        secret.encode(),
        (timestamp + ".").encode() + body,
        hashlib.sha256,
    ).hexdigest()


async def deliver_one(
    pool: AsyncConnectionPool,
    client: httpx.AsyncClient,
    *,
    url: str,
    secret: str,
    max_attempts: int,
    backoff_base: float,
    backoff_cap: float,
) -> bool:
    """Deliver at most one ready outbox row inside a single transaction.

    At-least-once delivery combined with merchant deduplication by idempotency
    key yields effectively-once effects; if the worker dies mid-call, the
    transaction rolls back and the row stays pending.
    """
    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                """
                SELECT o.id, o.idempotency_key, o.payload, o.attempts
                FROM outbox o
                WHERE o.status = 'pending' AND o.next_attempt_at <= now()
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox p
                      WHERE p.payment_id = o.payment_id
                        AND p.status = 'pending'
                        AND p.created_at < o.created_at
                  )
                ORDER BY o.created_at, o.id
                LIMIT 1
                FOR UPDATE OF o SKIP LOCKED
                """
            )
            row = await cursor.fetchone()
            if row is None:
                return False

            outbox_id, idempotency_key, payload, attempts = row
            body = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode()
            ts = str(int(time.time()))
            headers = {
                "Content-Type": "application/json",
                "X-PaySentinel-Timestamp": ts,
                "X-PaySentinel-Signature": sign(secret, ts, body),
                "X-Idempotency-Key": idempotency_key,
            }

            try:
                resp = await client.post(url, content=body, headers=headers)
                success = 200 <= resp.status_code < 300
                error = None if success else f"http {resp.status_code}"
            except Exception as e:
                success = False
                error = f"{type(e).__name__}: {e}"

            if success:
                await conn.execute(
                    """
                    UPDATE outbox
                    SET status = 'delivered',
                        attempts = attempts + 1,
                        delivered_at = now(),
                        last_error = NULL
                    WHERE id = %s
                    """,
                    (outbox_id,),
                )
            else:
                new_attempts = attempts + 1
                if new_attempts >= max_attempts:
                    await conn.execute(
                        """
                        UPDATE outbox
                        SET status = 'dead', attempts = %s, last_error = %s
                        WHERE id = %s
                        """,
                        (new_attempts, error, outbox_id),
                    )
                else:
                    delay = compute_backoff(new_attempts, backoff_base, backoff_cap)
                    await conn.execute(
                        """
                        UPDATE outbox
                        SET attempts = %s,
                            last_error = %s,
                            next_attempt_at = now() + make_interval(secs => %s)
                        WHERE id = %s
                        """,
                        (new_attempts, error, delay, outbox_id),
                    )

            return True
