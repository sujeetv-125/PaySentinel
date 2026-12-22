from hypothesis import given, settings
from hypothesis import strategies as st

from app.state_machine import EVENT_TO_STATE, RANK, fold_events

EVENT_TYPES = list(EVENT_TO_STATE) + ["payment.weird"]
events_strategy = st.lists(st.sampled_from(EVENT_TYPES), max_size=8)


def expected_state(events: list[str]) -> str:
    mapped = {EVENT_TO_STATE[e] for e in events if e in EVENT_TO_STATE}
    if "failed" in mapped and mapped - {"failed"}:
        return "conflict"
    if "failed" in mapped:
        return "failed"
    if not mapped:
        return "created"
    return max(mapped, key=lambda s: RANK[s])


@given(events_strategy, st.data())
@settings(max_examples=300)
def test_any_permutation_gives_same_state(events: list[str], data: st.DataObject) -> None:
    perm = data.draw(st.permutations(events))
    assert fold_events(perm) == fold_events(events)


@given(events_strategy)
@settings(max_examples=300)
def test_matches_oracle(events: list[str]) -> None:
    assert fold_events(events) == expected_state(events)


@given(events_strategy)
@settings(max_examples=300)
def test_replay_is_idempotent(events: list[str]) -> None:
    final = fold_events(events)
    assert fold_events(events, start=final) == final


@given(events_strategy)
@settings(max_examples=300)
def test_conflict_is_absorbing(events: list[str]) -> None:
    assert fold_events(events, start="conflict") == "conflict"
