import argparse
from concurrent.futures import ThreadPoolExecutor
import os
import sys

import httpx


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Compare simulator truth against PaySentinel payment states."
    )
    parser.add_argument("--sim", default="http://localhost:9100")
    parser.add_argument("--app", default="http://localhost:8000")
    args = parser.parse_args()

    sim_url = args.sim.rstrip("/")
    app_url = args.app.rstrip("/")

    password = os.environ.get("ADMIN_PASSWORD")
    auth = (os.environ.get("ADMIN_USERNAME", "admin"), password) if password else None
    with httpx.Client(timeout=10.0, auth=auth) as client:
        truth_resp = client.get(f"{sim_url}/sim/truth")
        truth_resp.raise_for_status()
        truth: dict[str, dict] = truth_resp.json()

        def check_one(item: tuple[str, dict]) -> tuple[str, str, str | None, list[str], bool]:
            payment_id, info = item
            resp = client.get(f"{app_url}/payments/{payment_id}")
            has_lost = len(info.get("lost_events", [])) > 0
            expected = info.get("expected_state", info["status"])
            if resp.status_code == 404:
                return payment_id, expected, None, info["events"], has_lost
            resp.raise_for_status()
            state = resp.json()["state"]
            return payment_id, expected, state, info["events"], has_lost

        with ThreadPoolExecutor(max_workers=20) as executor:
            results = list(executor.map(check_one, truth.items()))

    total = len(results)
    matched = 0
    mismatched = 0
    missing = 0
    explained = 0
    unexplained = 0
    payments_with_lost_events = 0
    unexplained_examples: list[tuple[str, str, str, list[str]]] = []

    for payment_id, truth_status, app_state, events, has_lost in results:
        if has_lost:
            payments_with_lost_events += 1
        if app_state is None:
            missing += 1
            if has_lost:
                explained += 1
            else:
                unexplained += 1
                if len(unexplained_examples) < 5:
                    unexplained_examples.append((payment_id, truth_status, "missing", events))
        elif app_state == truth_status:
            matched += 1
        else:
            mismatched += 1
            if has_lost:
                explained += 1
            else:
                unexplained += 1
                if len(unexplained_examples) < 5:
                    unexplained_examples.append((payment_id, truth_status, app_state, events))

    print(
        f"total: {total}\n"
        f"matched: {matched}\n"
        f"mismatched: {mismatched}\n"
        f"missing: {missing}\n"
        f"explained: {explained}\n"
        f"unexplained: {unexplained}\n"
        f"payments_with_lost_events: {payments_with_lost_events}"
    )

    if unexplained_examples:
        print("unexplained examples:")
        for payment_id, truth_status, app_state, events in unexplained_examples:
            print(
                f"  id={payment_id} truth={truth_status} app={app_state} events={events}"
            )

    return 1 if unexplained > 0 else 0


if __name__ == "__main__":
    sys.exit(main())
