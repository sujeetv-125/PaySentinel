# Requires postgres running (docker compose up -d db). Stop the worker container first: docker compose stop worker

import asyncio
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.processor import process_one
from app.state_machine import EVENT_TO_STATE, RANK

EVENT_TYPES = list(EVENT_TO_STATE) + ["payment.weird"]


def expected_state(events: list[str]) -> str:
    mapped = {EVENT_TO_STATE[e] for e in events if e in EVENT_TO_STATE}
    if "failed" in mapped and mapped - {"failed"}:
        return "conflict"
    if "failed" in mapped:
        return "failed"
    if not mapped:
        return "created"
    return max(mapped, key=lambda s: RANK[s])


@pytest.fixture(scope="module", autouse=True)
def _ensure_migrations() -> None:
    with TestClient(app):
        pass


def _insert_event(
    conn: psycopg.Connection,
    payment_id: str,
    event_type: str,
) -> None:
    payload = {
        "payload": {
            "payment": {
                "entity": {
                    "id": payment_id,
                    "order_id": "order_t1",
                    "amount": 149900,
                }
            }
        }
    }
    conn.execute(
        """
        INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, payload)
        VALUES ('test', %s, %s, %s, %s)
        """,
        (str(uuid4()), event_type, payment_id, Jsonb(payload)),
    )


def _cleanup_payment(conn: psycopg.Connection, payment_id: str) -> None:
    conn.execute(
        "DELETE FROM events WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'test' AND gateway_payment_id = %s",
        (payment_id,),
    )


@given(events=st.lists(st.sampled_from(EVENT_TYPES), min_size=1, max_size=6))
@settings(max_examples=30, deadline=None, suppress_health_check=list(HealthCheck))
def test_db_final_state_matches_model(events: list[str]) -> None:
    payment_id = f"pay_{uuid4().hex[:10]}"
    with psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as conn:
        try:
            for event_type in events:
                _insert_event(conn, payment_id, event_type)

            async def _run_workers() -> None:
                pool = AsyncConnectionPool(
                    get_settings().DATABASE_URL,
                    min_size=1,
                    max_size=10,
                    open=False,
                )
                await pool.open()
                try:
                    async def _worker() -> None:
                        while await process_one(pool):
                            pass

                    await asyncio.gather(*(_worker() for _ in range(4)))
                finally:
                    await pool.close()

            asyncio.run(_run_workers())

            processed_rows = conn.execute(
                """
                SELECT processed_at
                FROM events
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchall()
            assert len(processed_rows) == len(events)
            assert all(row[0] is not None for row in processed_rows)

            payment = conn.execute(
                """
                SELECT id, state, version
                FROM payments
                WHERE gateway = 'test' AND gateway_payment_id = %s
                """,
                (payment_id,),
            ).fetchone()
            assert payment is not None
            payment_pk, state, version = payment

            transitions = conn.execute(
                """
                SELECT from_state, to_state
                FROM payment_transitions
                WHERE payment_id = %s
                """,
                (payment_pk,),
            ).fetchall()
            assert len(transitions) == len(events)
            assert state == expected_state(events)
            assert version == sum(
                1 for from_state, to_state in transitions if from_state != to_state
            )
        finally:
            _cleanup_payment(conn, payment_id)
