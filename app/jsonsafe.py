"""Make parsed JSON from outside safe to store in a jsonb column."""

import math


def storable(value: object) -> object:
    """Drop what jsonb rejects (NUL, unpaired surrogates, NaN, Infinity).

    Storing such a value unchanged would fail on every retry, losing the record.
    """
    if isinstance(value, str):
        return value.replace("\x00", "").encode("utf-8", "replace").decode("utf-8")
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {storable(key): storable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [storable(item) for item in value]
    return value
