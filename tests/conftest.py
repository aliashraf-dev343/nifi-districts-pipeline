from pathlib import Path

import psycopg
import pytest
from nifi_client import load_settings, require

ROOT = Path(__file__).resolve().parent.parent


def connect():
    settings = load_settings()
    return psycopg.connect(
        host="127.0.0.1",
        port=settings.get("POSTGRES_PORT") or "5433",
        dbname=settings.get("POSTGRES_DB") or "covid",
        user=require(settings, "POSTGRES_USER"),
        password=require(settings, "POSTGRES_PASSWORD"),
        connect_timeout=5,
    )


def run_data_checks(connection):
    sql = (ROOT / "tests" / "data_checks.sql").read_text(encoding="utf-8")
    return dict(connection.execute(sql).fetchall())


@pytest.fixture
def db():
    """The project schema with empty tables, in a transaction that is always rolled back."""
    connection = connect()
    try:
        connection.execute("SET client_min_messages = warning")
        connection.execute("SET lock_timeout = '10s'")
        for _ in range(2):  # Twice, to prove that the scripts can be re-run.
            for path in sorted((ROOT / "sql").glob("*.sql")):
                connection.execute(path.read_text(encoding="utf-8"))
        connection.execute(
            "TRUNCATE etl.run_log, etl.rejected_records, staging.districts, mart.districts")
        yield connection
    finally:
        connection.rollback()
        connection.close()
