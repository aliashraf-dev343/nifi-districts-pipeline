"""End-to-end test through the running NiFi and PostgreSQL, using only the bundled CSVs.

It loads the sample into the real tables, removes the invented "Testland" rows
afterwards and puts the source settings back.
"""

import os
import subprocess
import sys
import time

import pytest
from conftest import ROOT, connect, run_data_checks
from nifi_client import load_settings

pytestmark = pytest.mark.e2e

SAMPLE_DIR = os.environ.get("E2E_SAMPLE_DIR", "/opt/nifi/sample")
TRIGGER_PORT = load_settings().get("TRIGGER_PORT") or "8081"


def script(name, *args, **env):
    result = subprocess.run([sys.executable, str(ROOT / "scripts" / name), *args],
                            env={**os.environ, **env}, capture_output=True, text=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr


def query(sql, *params):
    with connect() as connection:
        return connection.execute(sql, params).fetchall()


def run(first, last):
    """Trigger a run and return (run_id, log rows) once it has finished."""
    before = {row[0] for row in query("SELECT DISTINCT run_id FROM etl.run_log")}
    script("run_window.py", first, last)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        rows = query("SELECT run_id, status, rows_read, rows_loaded, rows_rejected"
                     " FROM etl.run_log ORDER BY run_date")
        new = [row for row in rows if row[0] not in before]
        if new and all(row[1] != "STARTED" for row in new):
            return new[0][0], [tuple(row[1:]) for row in new]
        time.sleep(0.5)
    pytest.fail("The run did not finish within 60 seconds. Check the NiFi log.")


@pytest.fixture(scope="module", autouse=True)
def restore():
    yield
    with connect() as connection:
        connection.execute("DELETE FROM mart.districts WHERE state = 'Testland'")
        connection.execute("DELETE FROM etl.run_log WHERE run_id IN"
                           " (SELECT run_id FROM etl.rejected_records WHERE state = 'Testland')")
        connection.execute("DELETE FROM etl.rejected_records WHERE state = 'Testland'")
    script("deploy_flow.py")


def test_sample_loads_and_a_repeat_adds_nothing():
    script("deploy_flow.py", SOURCE_MODE="file", SOURCE_FILE=f"{SAMPLE_DIR}/districts_sample.csv")
    snapshot = ("SELECT recorded_date, state, district, confirmed, recovered, deceased, other, tested"
                " FROM mart.districts ORDER BY 1, 2, 3")

    first, log = run("2021-10-29", "2021-10-31")
    assert log == [("SUCCEEDED", 16, 16, 0)] * 3
    assert query("SELECT count(*) FROM mart.districts WHERE run_id = %s", first) == [(48,)]
    after_first = query(snapshot)

    second, log = run("2021-10-29", "2021-10-31")
    assert second != first
    assert log == [("SUCCEEDED", 16, 16, 0)] * 3
    assert query(snapshot) == after_first


def test_bad_records_are_kept_with_reasons():
    script("deploy_flow.py", SOURCE_MODE="file", SOURCE_FILE=f"{SAMPLE_DIR}/districts_bad_records.csv")
    run_id, log = run("2021-10-31", "2021-10-31")
    assert log == [("SUCCEEDED_WITH_REJECTS", 9, 2, 7)]
    assert query("SELECT district FROM mart.districts WHERE run_id = %s ORDER BY 1", run_id) == [
        ("Good Blank Tested",), ("Good One",)]
    assert {reason for (reason,) in query(
        "SELECT reason FROM etl.rejected_records WHERE run_id = %s", run_id)} == {
        "NEGATIVE_RECOVERED", "NOT_AN_INTEGER_CONFIRMED", "MISSING_CONFIRMED", "MISSING_DISTRICT",
        "DUPLICATE_KEY", "INVALID_DATE", "MISSING_DATE"}


def test_failed_download_is_logged_and_publishes_nothing():
    # NiFi's own listener answers 404 for unknown paths, so no internet is needed.
    script("deploy_flow.py", SOURCE_MODE="http", SOURCE_URL=f"http://127.0.0.1:{TRIGGER_PORT}/missing.csv")
    run_id, log = run("2021-10-31", "2021-10-31")
    assert log == [("FAILED", 0, 0, 0)]
    error = query("SELECT error_message FROM etl.run_log WHERE run_id = %s", run_id)[0][0]
    assert "HTTP status 404" in error and "dead letter:" in error
    assert query("SELECT count(*) FROM mart.districts WHERE run_id = %s", run_id) == [(0,)]


def test_data_checks_pass():
    with connect() as connection:
        assert {k: v for k, v in run_data_checks(connection).items() if v} == {}
        assert connection.execute("SELECT count(*) FROM staging.districts").fetchone() == (0,)
