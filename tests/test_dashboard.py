# Requires postgres running (docker compose up -d db)

from fastapi.testclient import TestClient

from app.main import app


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def test_dashboard_summary_shape() -> None:
    with TestClient(app) as client:
        response = client.get("/dashboard/summary")

    assert response.status_code == 200
    data = response.json()

    assert set(data.keys()) == {
        "db_up",
        "demo_mode",
        "payments_by_state",
        "events",
        "outbox",
        "repairs",
    }
    assert data["db_up"] is True

    expected_states = {
        "created",
        "authorized",
        "captured",
        "refunded",
        "failed",
        "partially_refunded",
    }
    assert set(data["payments_by_state"].keys()) == expected_states
    for state in expected_states:
        assert _is_int(data["payments_by_state"][state])

    assert set(data["events"].keys()) == {
        "total",
        "unprocessed",
        "dead",
        "oldest_unprocessed_age_seconds",
    }
    assert _is_int(data["events"]["total"])
    assert _is_int(data["events"]["unprocessed"])
    assert _is_number(data["events"]["oldest_unprocessed_age_seconds"])

    assert set(data["outbox"].keys()) == {
        "pending",
        "delivered",
        "dead",
        "oldest_pending_age_seconds",
    }
    assert _is_int(data["outbox"]["pending"])
    assert _is_int(data["outbox"]["delivered"])
    assert _is_int(data["outbox"]["dead"])
    assert _is_number(data["outbox"]["oldest_pending_age_seconds"])

    assert set(data["repairs"].keys()) == {"total", "missing", "stale"}
    assert _is_int(data["repairs"]["total"])
    assert _is_int(data["repairs"]["missing"])
    assert _is_int(data["repairs"]["stale"])


def test_dashboard_page_is_self_contained() -> None:
    with TestClient(app) as client:
        response = client.get("/dashboard")

    assert response.status_code == 200
    assert "text/html" in response.headers.get("content-type", "")
    html = response.text
    assert "PaySentinel" in html
    assert 'src="http' not in html
    assert 'href="http' not in html
    assert "innerHTML" not in html
