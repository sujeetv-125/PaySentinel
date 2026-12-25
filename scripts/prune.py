"""Delete old delivered notifications and repair records (safe to run from cron).

Events and transitions are the audit trail and are kept.
    docker compose -f docker-compose.prod.yml exec app python -m scripts.prune --days 90
"""

import argparse

import psycopg

from app.config import get_settings


def prune(database_url: str, days: int) -> dict[str, int]:
    with psycopg.connect(database_url) as conn:
        outbox = conn.execute(
            "DELETE FROM outbox WHERE status = 'delivered' AND delivered_at < now() - make_interval(days => %s)",
            (days,),
        ).rowcount
        repairs = conn.execute(
            "DELETE FROM repairs WHERE created_at < now() - make_interval(days => %s)", (days,)
        ).rowcount
    return {"outbox": outbox, "repairs": repairs}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--days", type=int, default=90)
    print(prune(get_settings().DATABASE_URL, parser.parse_args().days))
