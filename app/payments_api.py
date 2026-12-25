from fastapi import APIRouter
from fastapi.responses import JSONResponse

from app import db

router = APIRouter()


@router.get("/payments/{gateway_payment_id}")
async def get_payment(gateway_payment_id: str, gateway: str = "razorpay"):
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT id, gateway, gateway_payment_id, order_id, amount_paise, currency, state, version,
                   refunded_paise
            FROM payments
            WHERE gateway = %s AND gateway_payment_id = %s
            """,
            (gateway, gateway_payment_id),
        )
        payment = await cursor.fetchone()
        if payment is None:
            return JSONResponse(status_code=404, content={"error": "not_found"})

        cursor = await conn.execute(
            """
            SELECT t.event_id, e.event_type, t.from_state, t.to_state, t.outcome, t.created_at
            FROM payment_transitions t
            JOIN events e ON e.id = t.event_id
            WHERE t.payment_id = %s
            ORDER BY t.created_at, t.id
            """,
            (payment[0],),
        )
        transitions = await cursor.fetchall()

    return {
        "gateway": payment[1],
        "gateway_payment_id": payment[2],
        "order_id": payment[3],
        "amount_paise": payment[4],
        "currency": payment[5],
        "amount_refunded_paise": payment[8],
        "state": payment[6],
        "version": payment[7],
        "transitions": [
            {
                "event_id": str(row[0]),
                "event_type": row[1],
                "from_state": row[2],
                "to_state": row[3],
                "outcome": row[4],
                "created_at": row[5].isoformat(),
            }
            for row in transitions
        ],
    }
