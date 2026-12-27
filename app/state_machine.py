"""Pure-Python payment state machine.

States are totally ordered:

    created < failed < authorized < captured < partially_refunded < refunded

An event only ever moves a payment forward, so the final state depends on which
events arrived, not on their order. "failed" ranks below "authorized" because
Razorpay can authorize a payment after reporting it as failed (late
authorization).

The one exception is a failed refund: see state_after_failed_refund.
"""

from dataclasses import dataclass

CREATED = "created"
FAILED = "failed"
AUTHORIZED = "authorized"
CAPTURED = "captured"
PARTIALLY_REFUNDED = "partially_refunded"
REFUNDED = "refunded"

STATES = (CREATED, FAILED, AUTHORIZED, CAPTURED, PARTIALLY_REFUNDED, REFUNDED)
RANK: dict[str, int] = {state: rank for rank, state in enumerate(STATES)}

REFUND_EVENTS = frozenset({"refund.processed", "payment.refunded"})
REFUND_FAILED = "refund.failed"

EVENT_TO_STATE: dict[str, str] = {
    "payment.authorized": AUTHORIZED,
    "payment.captured": CAPTURED,
    "payment.failed": FAILED,
    "payment.refunded": REFUNDED,
    "refund.processed": REFUNDED,
}


@dataclass(frozen=True)
class TransitionResult:
    new_state: str
    changed: bool
    outcome: str  # "applied", "ignored_stale", "ignored_unknown"


def apply_event(current_state: str, event_type: str, *, partial: bool = False) -> TransitionResult:
    """Apply one event. `partial` marks a refund that covers less than the payment."""
    if current_state not in RANK:
        raise ValueError(f"unknown current_state: {current_state!r}")

    target = EVENT_TO_STATE.get(event_type)
    if target is None:
        return TransitionResult(current_state, changed=False, outcome="ignored_unknown")
    if partial and target == REFUNDED:
        target = PARTIALLY_REFUNDED

    if RANK[target] > RANK[current_state]:
        return TransitionResult(target, changed=True, outcome="applied")
    return TransitionResult(current_state, changed=False, outcome="ignored_stale")


def refund_progress(
    payment: dict, amount: int | None, known_total: int, already: int
) -> tuple[int, bool]:
    """Return (refunded total, is_partial) after a refund event.

    `payment` is the payment entity in the event, `known_total` the sum of the
    distinct refunds seen so far, `already` the total stored on the payment.
    Taking the maximum keeps the result independent of arrival order. An event
    that carries no refund information at all counts as a full refund.
    """
    reported = payment.get("amount_refunded")
    reported = reported if type(reported) is int and reported > 0 else 0
    total = max(already, known_total, reported)

    refund_status = payment.get("refund_status")
    full = (
        payment.get("status") == "refunded"
        or refund_status == "full"
        or (amount is not None and total >= amount)
        or (total == 0 and refund_status != "partial")
    )
    if full:
        return (amount if amount is not None else total), False
    return total, True


def state_after_failed_refund(amount: int | None, processed: int, *, captured: bool) -> str:
    """The state of a payment with a failed refund, from its processed refunds only.

    A payment can move backwards here, because money reported as refunded never
    left. `captured` is False when Razorpay was automatically refunding an
    authorization that had never been captured.
    """
    if processed <= 0:
        return CAPTURED if captured else AUTHORIZED
    if amount is not None and processed >= amount:
        return REFUNDED
    return PARTIALLY_REFUNDED


def fold_events(event_types: list[str], start: str = CREATED) -> str:
    """Apply events in order and return the final state."""
    state = start
    for event_type in event_types:
        state = apply_event(state, event_type).new_state
    return state
