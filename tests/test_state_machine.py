import itertools

import pytest

from app.state_machine import EVENT_TO_STATE, apply_event, fold_events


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


def test_failed_after_captured_is_conflict():
    assert fold_events(["payment.captured", "payment.failed"]) == "conflict"


def test_captured_after_failed_is_conflict():
    assert fold_events(["payment.failed", "payment.captured"]) == "conflict"


def test_conflict_is_absorbing():
    for event_type in EVENT_TO_STATE:
        result = apply_event("conflict", event_type)
        assert result.new_state == "conflict"
        assert result.changed is False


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
