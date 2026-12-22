# Requires postgres running (docker compose up -d db)

import hashlib
import hmac
import json
import uuid

import psycopg
from fastapi.testclient import TestClient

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
                    "order_id": "order_test1",
                    "amount": 149900,
                    "currency": "INR",
                }
            }
        },
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _cleanup_event(conn: psycopg.Connection, event_id: str) -> None:
    conn.rollback()
    conn.execute(
        "DELETE FROM events WHERE gateway = 'razorpay' AND gateway_event_id = %s",
        (event_id,),
    )
    conn.commit()


def test_valid_event_is_stored() -> None:
    event_id = str(uuid.uuid4())
    body = make_body("payment.captured", "pay_test_valid")

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                response = client.post(
                    "/webhooks/razorpay",
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Razorpay-Signature": sign(body),
                        "X-Razorpay-Event-Id": event_id,
                    },
                )
            assert response.status_code == 200
            assert response.json() == {"status": "accepted"}

            rows = conn.execute(
                """
                SELECT event_type, gateway_payment_id
                FROM events
                WHERE gateway = 'razorpay' AND gateway_event_id = %s
                """,
                (event_id,),
            ).fetchall()
            assert rows == [("payment.captured", "pay_test_valid")]
        finally:
            _cleanup_event(conn, event_id)


def test_duplicate_event_is_ignored() -> None:
    event_id = str(uuid.uuid4())
    body = make_body("payment.captured", "pay_test_dup")
    headers = {
        "Content-Type": "application/json",
        "X-Razorpay-Signature": sign(body),
        "X-Razorpay-Event-Id": event_id,
    }

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                first = client.post("/webhooks/razorpay", content=body, headers=headers)
                second = client.post("/webhooks/razorpay", content=body, headers=headers)

            assert first.status_code == 200
            assert first.json() == {"status": "accepted"}
            assert second.status_code == 200
            assert second.json() == {"status": "duplicate"}

            count = conn.execute(
                """
                SELECT COUNT(*)
                FROM events
                WHERE gateway = 'razorpay' AND gateway_event_id = %s
                """,
                (event_id,),
            ).fetchone()[0]
            assert count == 1
        finally:
            _cleanup_event(conn, event_id)


def test_bad_signature_rejected() -> None:
    event_id = str(uuid.uuid4())
    body = make_body("payment.captured", "pay_test_bad_sig")

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                response = client.post(
                    "/webhooks/razorpay",
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Razorpay-Signature": "bad_signature",
                        "X-Razorpay-Event-Id": event_id,
                    },
                )
            assert response.status_code == 401
            assert response.json() == {"error": "invalid_signature"}

            count = conn.execute(
                """
                SELECT COUNT(*)
                FROM events
                WHERE gateway = 'razorpay' AND gateway_event_id = %s
                """,
                (event_id,),
            ).fetchone()[0]
            assert count == 0
        finally:
            _cleanup_event(conn, event_id)


def test_missing_signature_rejected() -> None:
    event_id = str(uuid.uuid4())
    body = make_body("payment.captured", "pay_test_no_sig")

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                response = client.post(
                    "/webhooks/razorpay",
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Razorpay-Event-Id": event_id,
                    },
                )
            assert response.status_code == 401
            assert response.json() == {"error": "invalid_signature"}
        finally:
            _cleanup_event(conn, event_id)


def test_missing_event_id() -> None:
    event_id = str(uuid.uuid4())
    body = make_body("payment.captured", "pay_test_no_event_id")

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                response = client.post(
                    "/webhooks/razorpay",
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Razorpay-Signature": sign(body),
                    },
                )
            assert response.status_code == 400
            assert response.json() == {"error": "missing_event_id"}
        finally:
            _cleanup_event(conn, event_id)


def test_invalid_json() -> None:
    event_id = str(uuid.uuid4())
    body = b"not json"

    with psycopg.connect(get_settings().DATABASE_URL) as conn:
        try:
            with TestClient(app) as client:
                response = client.post(
                    "/webhooks/razorpay",
                    content=body,
                    headers={
                        "Content-Type": "application/json",
                        "X-Razorpay-Signature": sign(body),
                        "X-Razorpay-Event-Id": event_id,
                    },
                )
            assert response.status_code == 400
            assert response.json() == {"error": "invalid_json"}
        finally:
            _cleanup_event(conn, event_id)
