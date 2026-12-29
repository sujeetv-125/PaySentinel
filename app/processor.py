"""Process one stored webhook event into payment state."""

import logging

import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.locks import lock_payment
from app.state_machine import (
    REFUND_EVENTS,
    REFUND_FAILED,
    apply_event,
    refund_progress,
    state_after_failed_refund,
)
from app.telemetry import EVENTS_PROCESSED

log = logging.getLogger("paysentinel.processor")


def _entity(payload: dict, name: str) -> dict:
    node = payload.get("payload")
    node = node.get(name) if isinstance(node, dict) else None
    node = node.get("entity") if isinstance(node, dict) else None
    return node if isinstance(node, dict) else {}


def _extract_metadata(entity: dict) -> tuple[str | None, int | None, str | None]:
    order_id = entity.get("order_id")
    amount = entity.get("amount")
    currency = entity.get("currency")
    return (
        order_id if isinstance(order_id, str) else None,
        amount if type(amount) is int else None,
        currency.upper() if isinstance(currency, str) and len(currency) == 3 else None,
    )


def _is_refund_record(refund: dict) -> bool:
    """Whether the event carries a refund that can be stored and counted."""
    amount = refund.get("amount")
    return isinstance(refund.get("id"), str) and type(amount) is int and amount > 0


async def _store_refund(
    conn: psycopg.AsyncConnection, gateway: str, payment_id: str, refund: dict, status: str
) -> bool:
    """Store a refund once. "failed" overrides "processed" and is never undone.

    Returns True if this call added the refund or marked it failed.
    """
    if not _is_refund_record(refund):
        return False
    refund_id, amount = refund["id"], refund["amount"]
    cursor = await conn.execute(
        """
        INSERT INTO refunds (gateway, gateway_refund_id, gateway_payment_id, amount_paise, status)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (gateway, gateway_refund_id) DO UPDATE SET status = 'failed'
            WHERE EXCLUDED.status = 'failed' AND refunds.status <> 'failed'
        """,
        (gateway, refund_id, payment_id, amount, status),
    )
    return cursor.rowcount == 1


async def _refund_totals(
    conn: psycopg.AsyncConnection, gateway: str, payment_id: str
) -> tuple[int, bool]:
    """Return (sum of processed refunds, whether any refund of this payment failed)."""
    cursor = await conn.execute(
        """
        SELECT COALESCE(SUM(amount_paise) FILTER (WHERE status = 'processed'), 0)::bigint,
               COALESCE(bool_or(status = 'failed'), false)
        FROM refunds
        WHERE gateway = %s AND gateway_payment_id = %s
        """,
        (gateway, payment_id),
    )
    return await cursor.fetchone()


async def _apply(
    conn: psycopg.AsyncConnection,
    event_id: int,
    gateway: str,
    gateway_payment_id: str,
    event_type: str,
    payload: dict,
) -> None:
    await lock_payment(conn, gateway, gateway_payment_id)
    await conn.execute(
        """
        INSERT INTO payments (gateway, gateway_payment_id, state, version)
        VALUES (%s, %s, 'created', 0)
        ON CONFLICT DO NOTHING
        """,
        (gateway, gateway_payment_id),
    )

    entity = _entity(payload, "payment")
    order_id, amount_paise, currency = _extract_metadata(entity)
    cursor = await conn.execute(
        """
        UPDATE payments
        SET order_id = COALESCE(order_id, %s),
            amount_paise = COALESCE(amount_paise, %s),
            currency = COALESCE(%s, currency)
        WHERE gateway = %s AND gateway_payment_id = %s
        RETURNING id, state, version, order_id, amount_paise, currency, refunded_paise
        """,
        (order_id, amount_paise, currency, gateway, gateway_payment_id),
    )
    payment_id, state, version, order_id, amount_paise, currency, refunded = await cursor.fetchone()

    refund = _entity(payload, "refund")
    total, partial, processed = refunded, False, 0
    newly_failed = has_failed = False
    if event_type in REFUND_EVENTS or event_type == REFUND_FAILED:
        status = "failed" if event_type == REFUND_FAILED else "processed"
        stored = await _store_refund(conn, gateway, gateway_payment_id, refund, status)
        newly_failed = stored and status == "failed"
        processed, has_failed = await _refund_totals(conn, gateway, gateway_payment_id)

    if has_failed:
        # The gateway's cumulative amount_refunded may still include the failed
        # refund, so from now on only processed refunds count for this payment.
        total = processed
        new_state = state_after_failed_refund(
            amount_paise, total, captured=entity.get("captured") is not False
        )
        # A failure is news for the merchant even when no total changes.
        changed = newly_failed or new_state != state or total != refunded
        outcome = "applied" if changed else "ignored_stale"
    else:
        if event_type in REFUND_EVENTS:
            # When the event carries the refund itself, count refunds: the snapshot's
            # amount_refunded also includes refunds that are still pending.
            counted = _is_refund_record(refund) and amount_paise is not None
            total, partial = refund_progress(
                {} if counted else entity, amount_paise, processed, refunded
            )
        result = apply_event(state, event_type, partial=partial)
        new_state = result.new_state
        # A further partial refund keeps the state but the merchant still needs to hear of it.
        changed = result.changed or total > refunded
        outcome = "applied" if changed else result.outcome

    cursor = await conn.execute(
        """
        INSERT INTO payment_transitions (payment_id, event_id, from_state, to_state, outcome)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING id, created_at
        """,
        (payment_id, event_id, state, new_state, outcome),
    )
    transition_id, occurred_at = await cursor.fetchone()
    if not changed:
        return

    version += 1
    await conn.execute(
        """
        UPDATE payments
        SET state = %s, version = %s, refunded_paise = %s, updated_at = now()
        WHERE id = %s
        """,
        (new_state, version, total, payment_id),
    )
    idempotency_key = f"{gateway}:{gateway_payment_id}:v{version}"
    body = {
        "idempotency_key": idempotency_key,
        "gateway": gateway,
        "gateway_payment_id": gateway_payment_id,
        "order_id": order_id,
        "amount_paise": amount_paise,
        "currency": currency,
        "from_state": state,
        "to_state": new_state,
        "amount_refunded_paise": total,
        "version": version,
        "occurred_at": occurred_at.isoformat(),
    }
    if refund.get("id"):
        body["refund_id"] = refund.get("id")
        body["refund_amount_paise"] = refund.get("amount")
    if newly_failed:
        body["reason"] = "refund_failed"
    await conn.execute(
        """
        INSERT INTO outbox (payment_id, transition_id, idempotency_key, version, payload, next_attempt_at)
        VALUES (%s, %s, %s, %s, %s, GREATEST(now(), (
            -- If an earlier version is waiting to be retried, wait with it.
            SELECT max(next_attempt_at) FROM outbox WHERE payment_id = %s AND status = 'pending'
        )))
        """,
        (payment_id, transition_id, idempotency_key, version, Jsonb(body), payment_id),
    )


async def process_one(pool: AsyncConnectionPool) -> bool:
    """Process the oldest due event.

    Returns False if nothing is due, True if an event was handled. A failing
    event is rolled back to a savepoint, scheduled for a later retry and, after
    EVENT_MAX_ATTEMPTS, set aside as dead so that it cannot block the others.
    """
    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                """
                SELECT id, gateway, gateway_payment_id, event_type, payload, attempts
                FROM events
                WHERE processed_at IS NULL AND dead_at IS NULL AND next_attempt_at <= now()
                ORDER BY received_at, id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            )
            row = await cursor.fetchone()
            if row is None:
                return False
            event_id, gateway, gateway_payment_id, event_type, payload, attempts = row

            try:
                async with conn.transaction():  # savepoint
                    if gateway_payment_id is not None:
                        await _apply(
                            conn, event_id, gateway, gateway_payment_id, event_type, payload
                        )
            except Exception as exc:
                attempts += 1
                dead = attempts >= get_settings().EVENT_MAX_ATTEMPTS
                await conn.execute(
                    """
                    UPDATE events
                    SET attempts = %s,
                        last_error = %s,
                        next_attempt_at = now() + make_interval(secs => %s),
                        dead_at = CASE WHEN %s THEN now() END
                    WHERE id = %s
                    """,
                    (attempts, f"{type(exc).__name__}: {exc}"[:500], min(300, 2**attempts), dead, event_id),
                )
                log.exception("event %s failed (attempt %s%s)", event_id, attempts, ", now dead" if dead else "")
                EVENTS_PROCESSED.labels("dead" if dead else "retry").inc()
                return True

            await conn.execute("UPDATE events SET processed_at = now() WHERE id = %s", (event_id,))
    EVENTS_PROCESSED.labels("ok").inc()
    return True
