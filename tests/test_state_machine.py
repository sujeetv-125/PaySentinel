import itertools

import pytest

from app.state_machine import apply_event, fold_events, refund_progress


def test_normal_lifecycle():
    assert fold_events(["payment.authorized", "payment.captured"]) == "captured"


def test_captured_before_authorized():
    assert fold_events(["payment.captured", "payment.authorized"]) == "captured"
    result = apply_event("captured", "payment.authorized")
    assert result.new_state == "captured"
    assert result.changed is False
    assert result.outcome == "ignored_stale"


def test_duplicate_event_is_stale():
    result = apply_event("captured", "payment.captured")
    assert result.new_state == "captured"
    assert result.changed is False
    assert result.outcome == "ignored_stale"


def test_refunded_before_captured():
    assert fold_events(["payment.refunded", "payment.captured"]) == "refunded"


def test_failed_from_created():
    result = apply_event("created", "payment.failed")
    assert result.new_state == "failed"
    assert result.changed is True
    assert result.outcome == "applied"


def test_late_authorization_moves_failed_forward() -> None:
    assert fold_events(["payment.failed", "payment.authorized", "payment.captured"]) == "captured"
    assert fold_events(["payment.captured", "payment.failed"]) == "captured"


def test_partial_refund_is_not_a_full_refund() -> None:
    result = apply_event("captured", "refund.processed", partial=True)
    assert result.new_state == "partially_refunded"
    assert apply_event(result.new_state, "refund.processed").new_state == "refunded"
    assert apply_event("refunded", "refund.processed", partial=True).changed is False


def test_refund_progress_is_independent_of_arrival_order() -> None:
    first = {"status": "captured", "refund_status": "partial", "amount_refunded": 100}
    second = {"status": "captured", "refund_status": "partial", "amount_refunded": 300}
    assert refund_progress(first, 1000, 100, 0) == (100, True)
    assert refund_progress(second, 1000, 300, 100) == (300, True)
    assert refund_progress(second, 1000, 200, 0) == (300, True)
    assert refund_progress(first, 1000, 300, 300) == (300, True)
    assert refund_progress({"status": "refunded"}, 1000, 0, 0) == (1000, False)
    assert refund_progress({}, 1000, 0, 0) == (1000, False)


def test_unknown_event_ignored():
    result = apply_event("authorized", "payment.something_new")
    assert result.new_state == "authorized"
    assert result.changed is False
    assert result.outcome == "ignored_unknown"


def test_refund_processed_alias():
    result = apply_event("captured", "refund.processed")
    assert result.new_state == "refunded"
    assert result.changed is True
    assert result.outcome == "applied"


def test_order_independence():
    event_lists = [
        ["payment.authorized", "payment.captured"],
        ["payment.authorized", "payment.captured", "payment.refunded"],
        ["payment.authorized", "payment.failed"],
        ["payment.captured", "payment.failed"],
        ["payment.authorized", "payment.captured", "payment.captured"],
        ["payment.authorized", "payment.captured", "payment.failed", "payment.refunded"],
    ]
    for events in event_lists:
        results = {fold_events(list(perm)) for perm in itertools.permutations(events)}
        assert len(results) == 1


def test_unknown_current_state_raises():
    with pytest.raises(ValueError):
        apply_event("bogus", "payment.captured")
