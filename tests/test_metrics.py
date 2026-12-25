# Requires postgres running (docker compose up -d db)

import hashlib
import hmac
import json
import uuid

import psycopg
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families

from app.config import get_settings
from app.main import app


def sign(body_bytes: bytes) -> str:
    secret = get_settings().RAZORPAY_WEBHOOK_SECRET
    return hmac.new(secret.encode("utf-8"), body_bytes, hashlib.sha256).hexdigest()


def make_body(event_type: str, payment_id: str) -> bytes:
    payload = {
        "entity": "event",
        "event": event_type,
        "payload": {
            "payment": {
                "entity": {
                    "id": payment_id,
                    "order_id": "order_metrics_test",
                    "amount": 149900,
                    "currency": "INR",
                }
            }
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _read_webhook_counts(metrics_text: str) -> dict[str, float]:
    counts: dict[str, float] = {}
    for family in text_string_to_metric_families(metrics_text):
        if family.name == "paysentinel_webhook_requests":
            for sample in family.samples:
                if sample.name == "paysentinel_webhook_requests_total":
                    counts[sample.labels["result"]] = sample.value
    return counts


def _cleanup(conn: psycopg.Connection, event_ids: list[str], payment_id: str) -> None:
    conn.rollback()
    conn.execute(
        "DELETE FROM events WHERE gateway = 'razorpay' AND gateway_event_id = ANY(%s)",
        (event_ids,),
    )
    conn.execute(
        "DELETE FROM payments WHERE gateway = 'razorpay' AND gateway_payment_id = %s",
        (payment_id,),
    )
    conn.commit()


def test_metrics_endpoint_exposes_names() -> None:
    with TestClient(app) as client:
        response = client.get("/metrics")

    assert response.status_code == 200
    text = response.text

    expected_substrings = [
        "paysentinel_webhook_requests_total",
        "paysentinel_webhook_duration_seconds",
        "paysentinel_events_unprocessed",
        "paysentinel_oldest_unprocessed_event_age_seconds",
        'paysentinel_outbox_rows{status="pending"}',
        'paysentinel_outbox_rows{status="delivered"}',
        'paysentinel_outbox_rows{status="dead"}',
        "paysentinel_oldest_pending_outbox_age_seconds",
        "paysentinel_outbox_attempts_sum",
        'paysentinel_repairs{kind="missing"}',
        'paysentinel_repairs{kind="stale"}',
        'paysentinel_payments{state="created"}',
        'paysentinel_payments{state="authorized"}',
        'paysentinel_payments{state="captured"}',
        'paysentinel_payments{state="refunded"}',
        'paysentinel_payments{state="failed"}',
        'paysentinel_payments{state="partially_refunded"}',
        "paysentinel_events_dead",
        "paysentinel_metrics_db_up",
    ]
    for name in expected_substrings:
        assert name in text, f"missing {name!r} in /metrics output"


def test_webhook_counter_increments() -> None:
    event_id = str(uuid.uuid4())
    bad_sig_event_id = str(uuid.uuid4())
    payment_id = f"pay_metrics_{uuid.uuid4().hex[:10]}"
    body = make_body("payment.captured", payment_id)
    valid_headers = {
        "Content-Type": "application/json",
        "X-Razorpay-Signature": sign(body),
        "X-Razorpay-Event-Id": event_id,
    }
    bad_headers = {
        "Content-Type": "application/json",
        "X-Razorpay-Signature": "bad_signature",
        "X-Razorpay-Event-Id": bad_sig_event_id,
    }

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                before_resp = client.get("/metrics")
                assert before_resp.status_code == 200
                before = _read_webhook_counts(before_resp.text)

                first = client.post(
                    "/webhooks/razorpay", content=body, headers=valid_headers
                )
                assert first.status_code == 200

                second = client.post(
                    "/webhooks/razorpay", content=body, headers=valid_headers
                )
                assert second.status_code == 200

                bad = client.post(
                    "/webhooks/razorpay", content=body, headers=bad_headers
                )
                assert bad.status_code == 401

                after_resp = client.get("/metrics")
                assert after_resp.status_code == 200
                after = _read_webhook_counts(after_resp.text)

            assert after["accepted"] == before.get("accepted", 0.0) + 1
            assert after["duplicate"] == before.get("duplicate", 0.0) + 1
            assert after["bad_signature"] == before.get("bad_signature", 0.0) + 1
        finally:
            _cleanup(conn, [event_id, bad_sig_event_id], payment_id)
