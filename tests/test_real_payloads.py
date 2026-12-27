"""Replay payloads captured in a Razorpay Test Mode run (docs/testmode.md).

Each fixture holds one payment's events and the state Razorpay's API reported.
Until a run has been exported, the replay test is skipped.
"""

import asyncio
import json
from pathlib import Path

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.processor import process_one
from scripts.testmode import redact

FIXTURES = sorted((Path(__file__).parent / "fixtures" / "razorpay").glob("*.json"))


def test_redaction_removes_customer_details() -> None:
    entity = {"id": "pay_1", "amount": 100, "status": "captured", "email": "me@example.com",
              "contact": "+919000000000", "vpa": "me@upi", "notes": {"name": "Asha"},
              "card": {"name": "Asha", "last4": "4321"}, "acquirer_data": {"rrn": "998877"}}
    clean = redact({"event": "payment.captured", "payload": {"payment": {"entity": entity}}})
    kept = clean["payload"]["payment"]["entity"]
    assert (kept["id"], kept["amount"], kept["status"]) == ("pay_1", 100, "captured")
    for private in ("me@example.com", "9000000000", "me@upi", "Asha", "4321", "998877"):
        assert private not in json.dumps(clean)


@pytest.mark.parametrize("step", [1, -1], ids=["as received", "reversed"])
@pytest.mark.parametrize("path", FIXTURES, ids=lambda path: path.stem)
def test_real_events_end_in_razorpays_state(path: Path, step: int) -> None:
    fixture = json.loads(path.read_text())
    payment_id, want = fixture["payment_id"], fixture["expected"]
    url = get_settings().DATABASE_URL

    async def drain() -> None:
        async with AsyncConnectionPool(url, open=False) as pool:
            while await process_one(pool):
                pass

    with TestClient(app):  # applies migrations
        pass
    with psycopg.connect(url, autocommit=True) as db:
        db.execute("TRUNCATE events, payments, refunds CASCADE")
        for number, event in enumerate(fixture["events"][::step]):
            db.execute(
                "INSERT INTO events (gateway, gateway_event_id, event_type, gateway_payment_id, "
                "payload) VALUES ('test', %s, %s, %s, %s)",
                (f"{payment_id}:{number}", event["type"], payment_id, Jsonb(event["payload"])),
            )
        asyncio.run(drain())
        got = db.execute(
            "SELECT state, refunded_paise FROM payments WHERE gateway_payment_id = %s",
            (payment_id,),
        ).fetchone()
        db.execute("TRUNCATE events, payments, refunds CASCADE")
    assert got == (want["state"], want["refunded_paise"])
