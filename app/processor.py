"""Process one stored webhook event into payment state."""

import logging

import psycopg
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.locks import lock_payment
from app.state_machine import REFUND_EVENTS, apply_event, refund_progress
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


async def _record_refund(
    conn: psycopg.AsyncConnection, gateway: str, payment_id: str, refund: dict
) -> int:
    """Store the refund once and return the sum of this payment's known refunds."""
    refund_id, amount = refund.get("id"), refund.get("amount")
    if isinstance(refund_id, str) and type(amount) is int and amount > 0:
        await conn.execute(
            """
            INSERT INTO refunds (gateway, gateway_refund_id, gateway_payment_id, amount_paise)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (gateway, refund_id, payment_id, amount),
        )
    cursor = await conn.execute(
        """
        SELECT COALESCE(SUM(amount_paise), 0)::bigint FROM refunds
        WHERE gateway = %s AND gateway_payment_id = %s
        """,
        (gateway, payment_id),
    )
    return (await cursor.fetchone())[0]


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
    total, partial = refunded, False
    if event_type in REFUND_EVENTS:
        known = await _record_refund(conn, gateway, gateway_payment_id, refund)
        total, partial = refund_progress(entity, amount_paise, known, refunded)

    result = apply_event(state, event_type, partial=partial)
    # A further partial refund keeps the state but the merchant still needs to hear of it.
    more_refunded = total > refunded
    changed = result.changed or more_refunded
    outcome = "applied" if changed else result.outcome

    cursor = await conn.execute(
        """
        INSERT INTO payment_transitions (payment_id, event_id, from_state, to_state, outcome)
        VALUES (%s, %s, %s, %s, %s)
        RETURNING id, created_at
        """,
        (payment_id, event_id, state, result.new_state, outcome),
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
        (result.new_state, version, total, payment_id),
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
        "to_state": result.new_state,
        "amount_refunded_paise": total,
        "version": version,
        "occurred_at": occurred_at.isoformat(),
    }
    if refund.get("id"):
        body["refund_id"] = refund.get("id")
        body["refund_amount_paise"] = refund.get("amount")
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
