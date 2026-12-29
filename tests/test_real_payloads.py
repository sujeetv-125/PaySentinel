"""Replay payloads captured in a Razorpay Test Mode run (docs/testmode.md).

Each fixture holds one payment's events and the state Razorpay's API reported.
Until a run has been exported, the replay test is skipped.
"""

import asyncio
import hashlib
import hmac
import json
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.config import get_settings
from app.main import app
from app.processor import process_one
from scripts.testmode import redact, webhook_problem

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


def test_a_run_without_webhooks_does_not_pass_the_check() -> None:
    repaired_only = {"pay_1": {"reconciler": 2}, "pay_2": {"reconciler": 1}}
    assert webhook_problem(repaired_only, allowed=5).startswith("No webhook arrived")
    mixed = {"pay_1": {"webhook": 2}, "pay_2": {"reconciler": 1}}
    assert "pay_2" in webhook_problem(mixed, allowed=0)
    assert webhook_problem(mixed, allowed=1) is None


def test_real_webhooks_are_accepted_by_the_endpoint() -> None:
    """The replay above skips the HTTP handler. This one goes through it."""
    webhooks = [
        (fixture["payment_id"], event["payload"])
        for fixture in (json.loads(path.read_text()) for path in FIXTURES)
        for event in fixture["events"]
        if event["source"] == "webhook"
    ]
    if not webhooks:
        pytest.skip("no webhook payloads exported yet: see docs/testmode.md")
    secret = get_settings().RAZORPAY_WEBHOOK_SECRET.encode()
    with TestClient(app) as client, psycopg.connect(get_settings().DATABASE_URL, autocommit=True) as db:
        try:
            for payment_id, payload in webhooks:
                body = json.dumps(payload).encode()
                event_id = f"fixture-{uuid4()}"
                headers = {"X-Razorpay-Signature": hmac.new(secret, body, hashlib.sha256).hexdigest(),
                           "X-Razorpay-Event-Id": event_id}
                response = client.post("/webhooks/razorpay", content=body, headers=headers)
                assert response.json() == {"status": "accepted"}
                assert db.execute(
                    "SELECT gateway_payment_id FROM events WHERE gateway_event_id = %s", (event_id,)
                ).fetchone() == (payment_id,)
        finally:
            db.execute("DELETE FROM events WHERE gateway_event_id LIKE 'fixture-%'")
