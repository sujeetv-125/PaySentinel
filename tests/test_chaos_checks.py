from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

from chaos_checks import evaluate_invariants, render_report


def _make_scenario() -> dict:
    truth = {
        "pay_cap": {"status": "captured"},
        "pay_fail": {"status": "failed"},
        "pay_ref": {"status": "refunded"},
    }
    ps_states = {
        "pay_cap": "captured",
        "pay_fail": "failed",
        "pay_ref": "refunded",
    }
    merchant_events = [
        {
            "idempotency_key": "razorpay:pay_cap:v1",
            "payload": {
                "gateway_payment_id": "pay_cap",
                "version": 1,
                "to_state": "captured",
            },
        },
        {
            "idempotency_key": "razorpay:pay_fail:v1",
            "payload": {
                "gateway_payment_id": "pay_fail",
                "version": 1,
                "to_state": "failed",
            },
        },
        {
            "idempotency_key": "razorpay:pay_ref:v1",
            "payload": {
                "gateway_payment_id": "pay_ref",
                "version": 1,
                "to_state": "captured",
            },
        },
        {
            "idempotency_key": "razorpay:pay_ref:v2",
            "payload": {
                "gateway_payment_id": "pay_ref",
                "version": 2,
                "to_state": "refunded",
            },
        },
    ]
    outbox_keys = {event["idempotency_key"] for event in merchant_events}
    outbox_counts = {"pending": 0, "delivered": len(outbox_keys), "dead": 0}
    merchant = {
        "unique": len(merchant_events),
        "duplicates": 0,
        "fulfilments": {"pay_cap": 1, "pay_ref": 1},
        "events": merchant_events,
    }
    return {
        "truth": truth,
        "ps_states": ps_states,
        "unprocessed_events": 0,
        "outbox_counts": outbox_counts,
        "outbox_keys": outbox_keys,
        "merchant": merchant,
    }


def _by_id(results: list[dict]) -> dict[str, dict]:
    return {result["id"]: result for result in results}


def _sample_report_meta() -> tuple[dict, dict]:
    config = {"drop_rate": 0.2, "duplicate_rate": 0.3}
    facts = {
        "payments": 3,
        "events_generated": 5,
        "refunded_without_captured": 0,
    }
    return config, facts


def test_all_invariants_pass_on_correct_run() -> None:
    scenario = _make_scenario()
    results = evaluate_invariants(**scenario)
    assert [r["id"] for r in results] == ["I1", "I2", "I3", "I4", "I5", "I6", "I7"]
    assert all(r["passed"] for r in results)

    config, facts = _sample_report_meta()
    report = render_report(config, facts, results)
    assert "0 lost and 0 duplicate effects" in report


def test_i1_detects_missing_and_mismatched_payment() -> None:
    scenario = _make_scenario()
    del scenario["ps_states"]["pay_cap"]
    by_id = _by_id(evaluate_invariants(**scenario))
    assert not by_id["I1"]["passed"]
    assert all(by_id[inv]["passed"] for inv in ("I2", "I3", "I4", "I5", "I6"))

    scenario2 = _make_scenario()
    scenario2["ps_states"]["pay_fail"] = "authorized"
    by_id2 = _by_id(evaluate_invariants(**scenario2))
    assert not by_id2["I1"]["passed"]


def test_i2_detects_unprocessed_events() -> None:
    scenario = _make_scenario()
    scenario["unprocessed_events"] = 1
    by_id = _by_id(evaluate_invariants(**scenario))
    assert not by_id["I2"]["passed"]
    assert all(by_id[inv]["passed"] for inv in ("I1", "I3", "I4", "I5", "I6"))


def test_i3_detects_pending_and_dead_rows() -> None:
    scenario_pending = _make_scenario()
    scenario_pending["outbox_counts"]["pending"] = 1
    assert not _by_id(evaluate_invariants(**scenario_pending))["I3"]["passed"]

    scenario_dead = _make_scenario()
    scenario_dead["outbox_counts"]["dead"] = 1
    assert not _by_id(evaluate_invariants(**scenario_dead))["I3"]["passed"]


def test_i4_detects_missing_and_extra_merchant_keys() -> None:
    scenario_missing = _make_scenario()
    scenario_missing["merchant"]["events"].pop(0)
    assert not _by_id(evaluate_invariants(**scenario_missing))["I4"]["passed"]

    scenario_extra = _make_scenario()
    scenario_extra["merchant"]["events"].append(
        {
            "idempotency_key": "razorpay:pay_extra:v1",
            "payload": {
                "gateway_payment_id": "pay_extra",
                "version": 1,
                "to_state": "captured",
            },
        }
    )
    assert not _by_id(evaluate_invariants(**scenario_extra))["I4"]["passed"]


def test_i5_detects_duplicate_and_missing_fulfilment() -> None:
    scenario_dup = _make_scenario()
    scenario_dup["merchant"]["fulfilments"]["pay_cap"] = 2
    assert not _by_id(evaluate_invariants(**scenario_dup))["I5"]["passed"]

    scenario_missing = _make_scenario()
    scenario_missing["merchant"]["fulfilments"]["pay_cap"] = 0
    assert not _by_id(evaluate_invariants(**scenario_missing))["I5"]["passed"]


def test_i6_detects_wrong_merchant_final_state() -> None:
    scenario = _make_scenario()
    for event in scenario["merchant"]["events"]:
        if (
            event["payload"]["gateway_payment_id"] == "pay_ref"
            and event["payload"]["version"] == 2
        ):
            event["payload"]["to_state"] = "captured"
    by_id = _by_id(evaluate_invariants(**scenario))
    assert not by_id["I6"]["passed"]
    assert all(by_id[inv]["passed"] for inv in ("I1", "I2", "I3", "I4", "I5"))


def test_failed_report_has_no_zero_loss_claim() -> None:
    scenario = _make_scenario()
    scenario["unprocessed_events"] = 1
    results = evaluate_invariants(**scenario)
    config, facts = _sample_report_meta()
    report = render_report(config, facts, results)
    assert "FAILED" in report
    assert "0 lost and 0 duplicate effects" not in report


def test_i5_detects_a_server_that_reports_one_payment_paid_twice() -> None:
    scenario = _make_scenario()
    for event in scenario["merchant"]["events"]:
        if event["payload"]["gateway_payment_id"] == "pay_ref":
            event["payload"]["from_state"] = "authorized"
            event["payload"]["to_state"] = (
                "captured" if event["payload"]["version"] == 1 else "partially_refunded"
            )
    assert not _by_id(evaluate_invariants(**scenario))["I5"]["passed"]


def test_i7_detects_a_refund_the_gateway_never_processed() -> None:
    scenario = _make_scenario()
    scenario["truth"]["pay_cap"]["amount_refunded"] = 0
    scenario["merchant"]["events"][0]["payload"]["amount_refunded_paise"] = 2000
    by_id = _by_id(evaluate_invariants(**scenario))
    assert not by_id["I7"]["passed"]
    assert all(by_id[inv]["passed"] for inv in ("I1", "I2", "I3", "I4", "I5", "I6"))
