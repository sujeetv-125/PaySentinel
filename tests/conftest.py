"""Run the tests against their own database, never the one the app is using.

The tests create, process and "deliver" rows, so running them against a live
database would consume real queued work.
"""

import os

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql://paysentinel:paysentinel@localhost:5433/paysentinel_test",
)
NAME = conninfo_to_dict(URL).get("dbname", "")
if not NAME.endswith("_test"):
    pytest.exit(f"TEST_DATABASE_URL must name a database ending in _test, not {NAME!r}", 2)

# Set before the app reads its settings; these win over any .env file.
os.environ.update(DATABASE_URL=URL, APP_ENV="development", ADMIN_PASSWORD="", DEMO_MODE="false")


def _create_database() -> None:
    try:
        psycopg.connect(URL, connect_timeout=5).close()
        return
    except psycopg.OperationalError:
        pass
    with psycopg.connect(make_conninfo(URL, dbname="postgres"), autocommit=True) as conn:
        if not conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (NAME,)).fetchone():
            conn.execute(f"CREATE DATABASE \"{NAME}\" ENCODING 'UTF8' TEMPLATE template0")


_create_database()
