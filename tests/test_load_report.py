from scripts.load_report import parse_acked_ids, parse_locust_stats, render_report


def test_parse_locust_stats() -> None:
    csv_text = (
        "Type,Name,Request Count,Failure Count,Median Response Time,Average Response Time,"
        "Min Response Time,Max Response Time,Average Content Size,Requests/s,Failures/s,"
        "50%,66%,75%,80%,90%,95%,98%,99%,99.9%,99.99%,100%\n"
        "POST,webhook_duplicate,1800,0,12,14.5,3,68,24,30.0,0.0,12,14,17,19,24,29,42,55,68,68,68\n"
        "POST,webhook_new,4122,0,14,16.2,4,75,23,68.7,0.0,14,16,19,21,26,32,46,59,75,75,75\n"
        ",Aggregated,5922,0,13,15.7,3,75,23.3,98.7,0.0,13,15,18,20,25,31,45,58,75,75,75\n"
    )

    stats = parse_locust_stats(csv_text)

    assert set(stats.keys()) == {"webhook_duplicate", "webhook_new", "Aggregated"}
    assert stats["Aggregated"] == {
        "name": "Aggregated",
        "requests": 5922,
        "failures": 0,
        "rps": 98.7,
        "p50": 13.0,
        "p95": 31.0,
        "p99": 58.0,
    }
    assert stats["webhook_new"]["requests"] == 4122
    assert stats["webhook_new"]["p95"] == 32.0
    assert stats["webhook_duplicate"]["requests"] == 1800
    assert stats["webhook_duplicate"]["p99"] == 55.0


def test_render_report() -> None:
    config = {
        "label": "20u_5r",
        "users": 20,
        "rate_per_user": 5,
        "target_rps": 100,
        "duration": 60,
        "workers": 3,
        "delivery_workers": 2,
        "merchant_faults": False,
    }
    stats = {
        "Aggregated": {
            "name": "Aggregated",
            "requests": 5922,
            "failures": 0,
            "rps": 98.7,
            "p50": 13.0,
            "p95": 31.0,
            "p99": 58.0,
        },
        "webhook_new": {
            "name": "webhook_new",
            "requests": 4122,
            "failures": 0,
            "rps": 68.7,
            "p50": 14.0,
            "p95": 32.0,
            "p99": 59.0,
        },
        "webhook_duplicate": {
            "name": "webhook_duplicate",
            "requests": 1800,
            "failures": 0,
            "rps": 30.0,
            "p50": 12.0,
            "p95": 29.0,
            "p99": 55.0,
        },
    }
    checks = [
        {"id": "L1", "name": "no failed requests", "passed": True, "detail": "0 failures"},
        {
            "id": "L2",
            "name": "nothing lost",
            "passed": True,
            "detail": "events_in_db=4122, webhook_new=4122",
        },
        {"id": "L3", "name": "fully processed", "passed": True, "detail": "0 unprocessed"},
        {
            "id": "L4",
            "name": "fully delivered",
            "passed": True,
            "detail": "pending=0, delivered=4122, dead=0",
        },
        {
            "id": "L5",
            "name": "no duplicate effects",
            "passed": True,
            "detail": "max_fulfilments=1, dup_violations=0, missing_keys=0, unexpected_keys=0",
        },
    ]
    facts = {"lost": 0, "duplicate_effects": 0, "drain_seconds": 4.2}

    report = render_report(config, stats, checks, facts)

    for check_id in ("L1", "L2", "L3", "L4", "L5"):
        assert check_id in report
    for latency in ("13", "31", "58", "14", "32", "59", "12", "29", "55"):
        assert latency in report
    assert (
        "Sustained 98.7 req/s (target 100) for 60s: "
        "p95 31 ms, p99 58 ms, 0 failed, 0 lost, 0 duplicate effects."
    ) in report


def test_parse_acked_ids() -> None:
    text = "\nevt_b  \n   \n\tevt_a\t\r\n\nevt_c \n\n"

    assert parse_acked_ids(text) == ["evt_b", "evt_a", "evt_c"]
