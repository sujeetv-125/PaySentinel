"""Events that could not be processed: list them and put them back in the queue."""

from fastapi import APIRouter, Query

from app import db

router = APIRouter()


@router.get("/events/dead")
async def list_dead_events(limit: int = Query(default=100, ge=1, le=500)):
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT id, event_type, gateway_payment_id, attempts, last_error, dead_at
            FROM events WHERE dead_at IS NOT NULL
            ORDER BY dead_at DESC LIMIT %s
            """,
            (limit,),
        )
        rows = await cursor.fetchall()
    return [
        {
            "id": row[0],
            "event_type": row[1],
            "gateway_payment_id": row[2],
            "attempts": row[3],
            "last_error": row[4],
            "dead_at": row[5].isoformat(),
        }
        for row in rows
    ]


@router.post("/events/replay-dead")
async def replay_dead_events():
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            """
            UPDATE events
            SET dead_at = NULL, attempts = 0, next_attempt_at = now(), last_error = NULL
            WHERE dead_at IS NOT NULL
            """
        )
        return {"replayed": cursor.rowcount}
