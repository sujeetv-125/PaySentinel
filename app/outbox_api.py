from uuid import UUID

from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse

from app import db

router = APIRouter()

_VALID_STATUSES = ("pending", "delivered", "dead")


@router.get("/outbox/stats")
async def outbox_stats():
    counts = {"pending": 0, "delivered": 0, "dead": 0}
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            "SELECT status, COUNT(*) FROM outbox GROUP BY status"
        )
        for status, count in await cursor.fetchall():
            if status in counts:
                counts[status] = count
    return counts


@router.post("/outbox/replay-dead")
async def replay_dead():
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            """
            UPDATE outbox
            SET status = 'pending',
                attempts = 0,
                next_attempt_at = now(),
                retry_since = now(),
                locked_until = NULL,
                lease_token = NULL,
                last_error = NULL
            WHERE status = 'dead'
            """
        )
        return {"replayed": cursor.rowcount}


@router.get("/outbox")
async def list_outbox(
    status: str | None = None,
    limit: int = Query(default=100, ge=1, le=500),
):
    if status is not None and status not in _VALID_STATUSES:
        return JSONResponse(status_code=400, content={"error": "invalid_status"})

    async with db.pool.connection() as conn:
        if status is not None:
            cursor = await conn.execute(
                """
                SELECT id, idempotency_key, status, attempts, last_error, next_attempt_at, payload
                FROM outbox
                WHERE status = %s
                ORDER BY created_at
                LIMIT %s
                """,
                (status, limit),
            )
        else:
            cursor = await conn.execute(
                """
                SELECT id, idempotency_key, status, attempts, last_error, next_attempt_at, payload
                FROM outbox
                ORDER BY created_at
                LIMIT %s
                """,
                (limit,),
            )
        rows = await cursor.fetchall()

    return [
        {
            "id": str(row[0]),
            "idempotency_key": row[1],
            "status": row[2],
            "attempts": row[3],
            "last_error": row[4],
            "next_attempt_at": row[5].isoformat(),
            "payload": row[6],
        }
        for row in rows
    ]


@router.post("/outbox/{outbox_id}/replay")
async def replay_one(outbox_id: str):
    try:
        parsed_id = UUID(outbox_id)
    except ValueError:
        return JSONResponse(status_code=404, content={"error": "not_found"})

    async with db.pool.connection() as conn:
        async with conn.transaction():
            cursor = await conn.execute(
                "SELECT status FROM outbox WHERE id = %s FOR UPDATE",
                (parsed_id,),
            )
            row = await cursor.fetchone()
            if row is None:
                return JSONResponse(status_code=404, content={"error": "not_found"})
            if row[0] != "dead":
                return JSONResponse(status_code=409, content={"error": "not_dead"})

            await conn.execute(
                """
                UPDATE outbox
                SET status = 'pending',
                    attempts = 0,
                    next_attempt_at = now(),
                    retry_since = now(),
                    locked_until = NULL,
                    lease_token = NULL,
                    last_error = NULL
                WHERE id = %s
                """,
                (parsed_id,),
            )

    return {"status": "replayed"}
