async def lock_payment(conn, gateway: str, gateway_payment_id: str) -> None:
    """Acquire a transaction-scoped advisory lock for a payment.

    FOR UPDATE cannot lock a payment row that does not exist yet.
    The reconciler will use this same function later so it cannot race the processor.
    """
    await conn.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
        (f"{gateway}:{gateway_payment_id}",),
    )
