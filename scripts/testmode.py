"""Tools for a Razorpay Test Mode run. Instructions: docs/testmode.md.

    python -m scripts.testmode check                  compare PaySentinel with Razorpay,
                                                      and require that webhooks arrived
    python -m scripts.testmode export DIR             save redacted payloads as test fixtures
    python -m scripts.testmode refund PAYMENT PAISE   refund, and watch what Razorpay reports
"""

import argparse
import json
import sys
import time
from pathlib import Path

import httpx
import psycopg

from app.config import get_settings

RAZORPAY = "https://api.razorpay.com"
LOCAL = ("http://localhost", "http://127.0.0.1")
# A string is kept only under one of these keys. Any other may identify a person.
KEEP = frozenset({"entity", "event", "contains", "id", "payment_id", "order_id", "status",
                  "currency", "method", "refund_status", "speed_processed", "speed_requested"})


def redact(value: object, key: str = "") -> object:
    """Keep the shape of a payload and drop customer details."""
    if key in ("notes", "card"):
        return {}
    if isinstance(value, dict):
        return {name: redact(item, name) for name, item in value.items()}
    if isinstance(value, list):
        return [redact(item, key) for item in value]
    if isinstance(value, str) and key not in KEEP:
        return "redacted"
    return value


def expected(payment: dict, refunds: list[dict]) -> tuple[str | None, int]:
    """What PaySentinel should hold: (state, refunded paise). No state while a refund is pending."""
    processed = sum(r["amount"] for r in refunds if r["status"] == "processed")
    if any(r["status"] == "pending" for r in refunds):
        return None, processed
    failed = any(r["status"] == "failed" for r in refunds)
    if processed >= payment["amount"] or (payment["status"] == "refunded" and not failed):
        return "refunded", payment["amount"]
    if processed:
        return "partially_refunded", processed
    return payment["status"], 0


def webhook_problem(events: dict[str, dict[str, int]], allowed: int) -> str | None:
    """Why this run has not shown that webhooks work, or None.

    `events` maps each payment to its event count by source. The reconciler fills
    in what webhooks miss, so states can match when not one webhook arrived.
    """
    missing = [payment_id for payment_id, by_source in events.items() if not by_source.get("webhook")]
    if events and len(missing) == len(events):
        return ("No webhook arrived for any payment. Check the webhook URL, secret and "
                "enabled events in the Dashboard.")
    if len(missing) > allowed:
        return f"No webhook for {', '.join(missing)} (payments allowed without one: {allowed})."
    return None


def connect(base_url: str) -> httpx.Client:
    settings = get_settings()
    if not settings.RAZORPAY_KEY_ID.startswith("rzp_test_") and not base_url.startswith(LOCAL):
        sys.exit("Refusing to run: RAZORPAY_KEY_ID is not a Test Mode key (rzp_test_...).")
    auth = (settings.RAZORPAY_KEY_ID, settings.RAZORPAY_KEY_SECRET)
    return httpx.Client(base_url=base_url, auth=auth, timeout=15)


def get(api: httpx.Client, path: str, **params: int) -> dict:
    return api.get(path, params=params or None).raise_for_status().json()


def known_payments(db: psycopg.Connection, api: httpx.Client):
    """Each payment PaySentinel knows, with Razorpay's view of it."""
    rows = db.execute(
        "SELECT gateway_payment_id, state, refunded_paise FROM payments "
        "WHERE gateway = 'razorpay' ORDER BY id"
    ).fetchall()
    for payment_id, state, refunded in rows:
        response = api.get(f"/v1/payments/{payment_id}")
        if response.status_code in (400, 404):
            print(f"{payment_id}  unknown to Razorpay (old simulator data?), skipped")
            continue
        payment = response.raise_for_status().json()
        refunds = get(api, f"/v1/payments/{payment_id}/refunds", count=100)["items"]
        yield payment_id, state, refunded, payment, refunds
        time.sleep(0.2)


def check(db: psycopg.Connection, api: httpx.Client, merchant: str, allow_no_webhook: int) -> int:
    fulfilled = None
    if merchant:
        fulfilled = httpx.get(f"{merchant}/received").raise_for_status().json()["fulfilments"]
    total = wrong = 0
    events: dict[str, dict[str, int]] = {}
    for payment_id, state, refunded, payment, refunds in known_payments(db, api):
        want, want_refunded = expected(payment, refunds)
        if want is None:
            print(f"{payment_id}  a refund is still pending, check again later")
            continue
        problems = []
        if (state, refunded) != (want, want_refunded):
            problems.append(f"PaySentinel has {state} {refunded}")
        if fulfilled is not None:
            count = fulfilled.get(payment_id, 0)
            allowed = {"captured": {1}, "partially_refunded": {1}, "refunded": {0, 1}}.get(want, {0})
            if count not in allowed:
                problems.append(f"merchant fulfilled it {count} times")
        total += 1
        wrong += bool(problems)
        verdict = "WRONG: " + "; ".join(problems) if problems else "ok"
        events[payment_id] = dict(db.execute(
            "SELECT source, COUNT(*) FROM events WHERE gateway = 'razorpay' "
            "AND gateway_payment_id = %s GROUP BY source", (payment_id,),
        ).fetchall())
        print(f"{payment_id}  {want} {want_refunded} "
              f"(amount_refunded={payment.get('amount_refunded')}) "
              f"webhooks={events[payment_id].get('webhook', 0)} "
              f"repairs={events[payment_id].get('reconciler', 0)}  {verdict}")
    print(f"{total - wrong}/{total} match Razorpay")
    problem = webhook_problem(events, allow_no_webhook)
    if problem:
        print(problem)
    return 1 if wrong or problem or not total else 0


def export(db: psycopg.Connection, api: httpx.Client, directory: Path) -> int:
    """One file per payment. The expected result is Razorpay's, not PaySentinel's."""
    directory.mkdir(parents=True, exist_ok=True)
    written = 0
    for payment_id, _, _, payment, refunds in known_payments(db, api):
        state, refunded = expected(payment, refunds)
        if state is None:
            continue
        events = db.execute(
            "SELECT event_type, source, payload FROM events WHERE gateway = 'razorpay' "
            "AND gateway_payment_id = %s ORDER BY received_at, id",
            (payment_id,),
        ).fetchall()
        fixture = {
            "payment_id": payment_id,
            "expected": {"state": state, "refunded_paise": refunded},
            "events": [{"type": kind, "source": source, "payload": redact(payload)}
                       for kind, source, payload in events],
        }
        (directory / f"{payment_id}.json").write_text(json.dumps(fixture, indent=2) + "\n")
        written += 1
    print(f"wrote {written} fixtures to {directory}. Read them before committing.")
    return 0 if written else 1


def refund(api: httpx.Client, payment_id: str, paise: int) -> int:
    body = {"amount": paise, "speed": "normal"}
    response = api.post(f"/v1/payments/{payment_id}/refund", json=body)
    if response.is_error:
        print(response.text)
        return 1
    item = response.json()

    def show(label: str) -> None:
        payment = get(api, f"/v1/payments/{payment_id}")
        print(f"{label:<10} refund={item['status']:<9} payment={payment['status']:<9} "
              f"amount_refunded={payment.get('amount_refunded')} "
              f"refund_status={payment.get('refund_status')}", flush=True)

    for _ in range(60):
        show("now")
        if item["status"] != "pending":
            time.sleep(10)
            show("10s later")
            return 0
        time.sleep(2)
        item = get(api, f"/v1/refunds/{item['id']}")
    print("still pending after two minutes")
    return 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Razorpay Test Mode tools")
    parser.add_argument("--api", default=RAZORPAY)
    parser.add_argument("--merchant", default="http://localhost:9000", help='"" to skip')
    commands = parser.add_subparsers(dest="command", required=True)
    checking = commands.add_parser("check")
    checking.add_argument("--allow-no-webhook", type=int, default=0, metavar="N",
                          help="payments that may have been repaired without any webhook")
    commands.add_parser("export").add_argument("directory", type=Path)
    refunding = commands.add_parser("refund")
    refunding.add_argument("payment_id")
    refunding.add_argument("paise", type=int)
    args = parser.parse_args()

    with connect(args.api) as api:
        if args.command == "refund":
            return refund(api, args.payment_id, args.paise)
        with psycopg.connect(get_settings().DATABASE_URL) as db:
            if args.command == "check":
                return check(db, api, args.merchant, args.allow_no_webhook)
            return export(db, api, args.directory)


if __name__ == "__main__":
    sys.exit(main())
