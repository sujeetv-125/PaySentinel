from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.locks import lock_payment
from app.state_machine import apply_event


def _extract_metadata(payload: object) -> tuple[str | None, int | None]:
    current: object = payload
    for key in ("payload", "payment", "entity"):
        if not isinstance(current, dict):
            return None, None
        current = current.get(key)
    if not isinstance(current, dict):
        return None, None

    raw_order_id = current.get("order_id")
    raw_amount = current.get("amount")
    order_id = raw_order_id if isinstance(raw_order_id, str) else None
    amount = (
        raw_amount
        if isinstance(raw_amount, int) and not isinstance(raw_amount, bool)
        else None
    )
    return order_id, amount


async def process_one(pool: AsyncConnectionPool) -> bool:
    async with pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                """
                SELECT id, gateway, gateway_payment_id, event_type, payload
                FROM events
                WHERE processed_at IS NULL
                ORDER BY received_at, id
                LIMIT 1
                FOR UPDATE SKIP LOCKED
                """
            )
            event = await cursor.fetchone()
            if event is None:
                return False

            event_id, gateway, gateway_payment_id, event_type, payload = event

            if gateway_payment_id is None:
                await conn.execute(
                    "UPDATE events SET processed_at = now() WHERE id = %s",
                    (event_id,),
                )
                return True

            await lock_payment(conn, gateway, gateway_payment_id)

            await conn.execute(
                """
                INSERT INTO payments (gateway, gateway_payment_id)
                VALUES (%s, %s)
                ON CONFLICT (gateway, gateway_payment_id) DO NOTHING
                """,
                (gateway, gateway_payment_id),
            )
            cursor = await conn.execute(
                """
                SELECT id, state
                FROM payments
                WHERE gateway = %s AND gateway_payment_id = %s
                FOR UPDATE
                """,
                (gateway, gateway_payment_id),
            )
            payment_id, current_state = await cursor.fetchone()

            result = apply_event(current_state, event_type)

            new_version = None
            if result.changed:
                cursor = await conn.execute(
                    """
                    UPDATE payments
                    SET state = %s, version = version + 1, updated_at = now()
                    WHERE id = %s
                    RETURNING version
                    """,
                    (result.new_state, payment_id),
                )
                (new_version,) = await cursor.fetchone()

            order_id, amount_paise = _extract_metadata(payload)
            cursor = await conn.execute(
                """
                UPDATE payments
                SET order_id = COALESCE(order_id, %s),
                    amount_paise = COALESCE(amount_paise, %s)
                WHERE id = %s
                RETURNING order_id, amount_paise, currency
                """,
                (order_id, amount_paise, payment_id),
            )
            order_id, amount_paise, currency = await cursor.fetchone()

            cursor = await conn.execute(
                """
                INSERT INTO payment_transitions
                    (payment_id, event_id, from_state, to_state, outcome)
                VALUES (%s, %s, %s, %s, %s)
                RETURNING id
                """,
                (payment_id, event_id, current_state, result.new_state, result.outcome),
            )
            (transition_id,) = await cursor.fetchone()

            if result.changed:
                idempotency_key = f"{gateway}:{gateway_payment_id}:v{new_version}"
                outbox_payload = {
                    "idempotency_key": idempotency_key,
                    "gateway": gateway,
                    "gateway_payment_id": gateway_payment_id,
                    "order_id": order_id,
                    "amount_paise": amount_paise,
                    "currency": currency,
                    "from_state": current_state,
                    "to_state": result.new_state,
                    "version": new_version,
                    "event_type": event_type,
                }
                await conn.execute(
                    """
                    INSERT INTO outbox (payment_id, transition_id, idempotency_key, payload)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (payment_id, transition_id, idempotency_key, Jsonb(outbox_payload)),
                )

            await conn.execute(
                "UPDATE events SET processed_at = now() WHERE id = %s",
                (event_id,),
            )

            return True
