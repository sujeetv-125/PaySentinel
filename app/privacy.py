"""Customer details PaySentinel never needs, removed before anything is stored."""

PRIVATE_KEYS = frozenset({
    "email", "contact", "vpa", "card", "card_id", "customer_id", "token_id",
    "notes", "description", "acquirer_data",
})


def without_customer_details(value: object) -> object:
    """A copy of a gateway payload with every private field dropped, at any depth."""
    if isinstance(value, dict):
        return {
            key: without_customer_details(item)
            for key, item in value.items()
            if key not in PRIVATE_KEYS
        }
    if isinstance(value, list):
        return [without_customer_details(item) for item in value]
    return value
