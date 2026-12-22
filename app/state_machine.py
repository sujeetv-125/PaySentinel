"""Pure-Python payment state machine.

The final state depends only on the SET of events received, not their order.
A "failed" event contradicts any non-created state (authorized, captured, or
refunded), transitioning the payment into "conflict". A "conflict" state is
absorbing and must be resolved by asking the gateway (reconciler, later step).
"""

from dataclasses import dataclass

CREATED, AUTHORIZED, CAPTURED, REFUNDED, FAILED, CONFLICT = (
    "created",
    "authorized",
    "captured",
    "refunded",
    "failed",
    "conflict",
)

RANK = {"created": 0, "authorized": 1, "captured": 2, "refunded": 3}

EVENT_TO_STATE = {
    "payment.authorized": "authorized",
    "payment.captured": "captured",
    "payment.failed": "failed",
    "payment.refunded": "refunded",
    "refund.processed": "refunded",
}

_KNOWN_STATES = frozenset({CREATED, AUTHORIZED, CAPTURED, REFUNDED, FAILED, CONFLICT})


@dataclass(frozen=True)
class TransitionResult:
    new_state: str
    changed: bool
    outcome: str  # one of: "applied", "ignored_stale", "ignored_unknown", "conflict"


def apply_event(current_state: str, event_type: str) -> TransitionResult:
    if current_state not in _KNOWN_STATES:
        raise ValueError(f"Unknown payment state: {current_state!r}")

    target = EVENT_TO_STATE.get(event_type)
    if target is None:
        return TransitionResult(current_state, False, "ignored_unknown")

    if current_state == CONFLICT:
        return TransitionResult(CONFLICT, False, "ignored_stale")

    if target == FAILED:
        if current_state == CREATED:
            return TransitionResult(FAILED, True, "applied")
        if current_state == FAILED:
            return TransitionResult(FAILED, False, "ignored_stale")
        return TransitionResult(CONFLICT, True, "conflict")

    if current_state == FAILED:
        return TransitionResult(CONFLICT, True, "conflict")
    if RANK[target] > RANK[current_state]:
        return TransitionResult(target, True, "applied")
    return TransitionResult(current_state, False, "ignored_stale")


def fold_events(event_types: list[str], start: str = "created") -> str:
    state = start
    for event_type in event_types:
        state = apply_event(state, event_type).new_state
    return state
