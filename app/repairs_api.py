from fastapi import APIRouter, Query

from app import db

router = APIRouter()


@router.get("/repairs/stats")
async def repairs_stats():
    counts = {"total": 0, "missing": 0, "stale": 0}
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            "SELECT kind, COUNT(*) FROM repairs GROUP BY kind"
        )
        for kind, count in await cursor.fetchall():
            if kind in ("missing", "stale"):
                counts[kind] = count
                counts["total"] += count
    return counts


@router.get("/repairs")
async def list_repairs(limit: int = Query(default=50, ge=1, le=500)):
    async with db.pool.connection() as conn:
        cursor = await conn.execute(
            """
            SELECT gateway_payment_id, kind, state_before, gateway_status, event_id, created_at
            FROM repairs
            ORDER BY created_at DESC, id DESC
            LIMIT %s
            """,
            (limit,),
        )
        rows = await cursor.fetchall()

    return [
        {
            "gateway_payment_id": row[0],
            "kind": row[1],
            "state_before": row[2],
            "gateway_status": row[3],
            "event_id": str(row[4]),
            "created_at": row[5].isoformat(),
        }
        for row in rows
    ]
