"""Pure invariant evaluation and Markdown report rendering for chaos runs."""


UNPAID_STATES = ("created", "failed", "authorized")
PAID_STATES = ("captured", "partially_refunded")


def payments_reported_paid_twice(merchant_events: list[dict]) -> set[str]:
    """Payments for which two updates both said the money had just arrived.

    The merchant mock ships once whatever it is told, so this looks at what the
    server actually sent.
    """
    seen: set[str] = set()
    twice: set[str] = set()
    for event in merchant_events:
        payload = event["payload"]
        if (
            payload.get("from_state") in UNPAID_STATES
            and payload.get("to_state") in PAID_STATES
            and payload.get("reason") != "refund_failed"
        ):
            payment_id = payload["gateway_payment_id"]
            (twice if payment_id in seen else seen).add(payment_id)
    return twice


def expected_state(info: dict) -> str:
    """The PaySentinel state a gateway payment should end in."""
    return info.get("expected_state", info["status"])


def evaluate_invariants(
    truth: dict[str, dict],
    ps_states: dict[str, str],
    unprocessed_events: int,
    outbox_counts: dict[str, int],
    outbox_keys: set[str],
    merchant: dict,
) -> list[dict]:
    """Evaluate invariants I1-I7 against collected run data."""
    total = len(truth)
    matched = 0
    missing_ids: list[str] = []
    mismatched_ids: list[str] = []
    for payment_id, info in truth.items():
        if payment_id not in ps_states:
            missing_ids.append(payment_id)
        elif ps_states[payment_id] != expected_state(info):
            mismatched_ids.append(payment_id)
        else:
            matched += 1
    i1_passed = not missing_ids and not mismatched_ids
    i1_detail = (
        f"{matched}/{total} matched, "
        f"{len(missing_ids)} missing, "
        f"{len(mismatched_ids)} mismatched"
    )
    if not i1_passed:
        examples = (missing_ids + mismatched_ids)[:3]
        i1_detail += f" (examples: {', '.join(examples)})"

    i2_passed = unprocessed_events == 0
    i2_detail = f"{unprocessed_events} unprocessed"

    pending = outbox_counts.get("pending", 0)
    delivered = outbox_counts.get("delivered", 0)
    dead = outbox_counts.get("dead", 0)
    i3_passed = pending == 0 and dead == 0 and delivered > 0
    i3_detail = f"pending={pending}, delivered={delivered}, dead={dead}"

    merchant_events = merchant["events"]
    merchant_keys = {event["idempotency_key"] for event in merchant_events}
    outbox_key_set = set(outbox_keys)
    missing_at_merchant = outbox_key_set - merchant_keys
    unexpected_at_merchant = merchant_keys - outbox_key_set
    i4_passed = not missing_at_merchant and not unexpected_at_merchant
    i4_detail = (
        f"{len(missing_at_merchant)} missing at merchant, "
        f"{len(unexpected_at_merchant)} unexpected at merchant"
    )

    fulfilments = merchant["fulfilments"]
    dup_violations = {pid for pid, count in fulfilments.items() if count > 1}
    captured_violations = {
        pid
        for pid, info in truth.items()
        if expected_state(info) in ("captured", "partially_refunded") and fulfilments.get(pid, 0) != 1
    }
    i5_violations = (
        dup_violations | captured_violations | payments_reported_paid_twice(merchant_events)
    )
    i5_passed = not i5_violations
    i5_detail = f"{len(i5_violations)} violations"

    # What the merchant received last, in arrival order, is what it now believes.
    # Using the highest version instead would hide out-of-order delivery.
    latest_by_payment: dict[str, str] = {
        event["payload"]["gateway_payment_id"]: event["payload"]["to_state"]
        for event in merchant_events
    }

    i6_violations = 0
    for payment_id, to_state in latest_by_payment.items():
        if payment_id not in truth or to_state != expected_state(truth[payment_id]):
            i6_violations += 1
    for payment_id in truth:
        if payment_id not in latest_by_payment:
            i6_violations += 1
    i6_passed = i6_violations == 0
    i6_detail = f"{i6_violations} violations"

    # truth["amount_refunded"] holds processed refunds only, so anything above it
    # is a refund the merchant was told about that never happened.
    never_refunded = {
        payload["gateway_payment_id"]
        for payload in (event["payload"] for event in merchant_events)
        if (payload.get("amount_refunded_paise") or 0)
        > truth.get(payload["gateway_payment_id"], {}).get("amount_refunded", float("inf"))
    }
    i7_passed = not never_refunded
    i7_detail = f"{len(never_refunded)} violations"

    return [
        {
            "id": "I1",
            "name": "state matches gateway truth",
            "passed": i1_passed,
            "detail": i1_detail,
        },
        {
            "id": "I2",
            "name": "no unprocessed events",
            "passed": i2_passed,
            "detail": i2_detail,
        },
        {
            "id": "I3",
            "name": "all deliveries completed",
            "passed": i3_passed,
            "detail": i3_detail,
        },
        {
            "id": "I4",
            "name": "merchant keys equal outbox keys",
            "passed": i4_passed,
            "detail": i4_detail,
        },
        {
            "id": "I5",
            "name": "no duplicate effects",
            "passed": i5_passed,
            "detail": i5_detail,
        },
        {
            "id": "I6",
            "name": "merchant final state equals truth",
            "passed": i6_passed,
            "detail": i6_detail,
        },
        {
            "id": "I7",
            "name": "no refund reported that never happened",
            "passed": i7_passed,
            "detail": i7_detail,
        },
    ]


def refunded_without_captured_delivery(truth: dict[str, dict], merchant: dict) -> int:
    """Count refunded payments whose merchant fulfilment count is 0 (informational)."""
    fulfilments = merchant["fulfilments"]
    return sum(
        1
        for payment_id, info in truth.items()
        if info["status"] == "refunded" and fulfilments.get(payment_id, 0) == 0
    )


def render_report(config: dict, facts: dict, results: list[dict]) -> str:
    """Render a Markdown chaos test report from config, facts, and invariant results."""
    failed_ids = [result["id"] for result in results if not result["passed"]]
    if not failed_ids:
        verdict = (
            f"**0 lost and 0 duplicate effects across {facts['payments']} payments "
            f"({facts['events_generated']} gateway events) under the fault "
            f"configuration below.**"
        )
    else:
        verdict = "**FAILED: " + ", ".join(failed_ids) + "**"

    lines = [
        "# PaySentinel Chaos Report",
        "",
        verdict,
        "",
        "## Fault configuration",
        "",
        "| Parameter | Value |",
        "| --- | --- |",
    ]
    for key, value in config.items():
        lines.append(f"| {key} | {value} |")

    lines.extend(
        [
            "",
            "## What happened",
            "",
            "| Metric | Value |",
            "| --- | --- |",
        ]
    )
    for key, value in facts.items():
        lines.append(f"| {key} | {value} |")

    lines.extend(
        [
            "",
            "## Invariants",
            "",
            "| ID | Name | Status | Detail |",
            "| --- | --- | --- | --- |",
        ]
    )
    for result in results:
        status = "PASS" if result["passed"] else "FAIL"
        lines.append(
            f"| {result['id']} | {result['name']} | {status} | {result['detail']} |"
        )

    refunded_count = facts["refunded_without_captured"]
    lines.extend(
        [
            "",
            "## Notes",
            "",
            (
                "Refunded payments whose `captured` event was lost are repaired "
                "straight to `refunded`, so the merchant may never see a `captured` "
                f"transition for them (informational count: {refunded_count})."
            ),
            "",
        ]
    )
    return "\n".join(lines)
