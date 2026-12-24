"""Tests of the SQL procedures and data checks. Nothing is committed."""

import uuid

import psycopg
import pytest
from conftest import run_data_checks

pytestmark = pytest.mark.database

DAY = "2021-10-31"


def start(db, first=DAY, last=DAY):
    run_id = str(uuid.uuid4())
    db.execute("CALL etl.start_run(%s, 'manual', %s, %s)", (run_id, first, last))
    return run_id


def stage(db, run_id, district="A", day=DAY, confirmed=10, recovered=5, tested=None, state="Testland"):
    db.execute(
        "INSERT INTO staging.districts (run_id, recorded_date, state, district, confirmed, recovered,"
        " deceased, other, tested) VALUES (%s, %s, %s, %s, %s, %s, 0, 0, %s)",
        (run_id, day, state, district, confirmed, recovered, tested))


def reject(db, run_id, day=DAY, state="Testland", district="A", confirmed="1", tested=None):
    db.execute(
        "INSERT INTO etl.rejected_records (run_id, recorded_date, state, district, confirmed, recovered,"
        " deceased, other, tested) VALUES (%s, %s, %s, %s, %s, '1', '1', '0', %s)",
        (run_id, day, state, district, confirmed, tested))


def finalize(db, run_id, selected):
    db.execute("CALL etl.set_window_rows(%s, %s)", (run_id, str(selected)))
    db.execute("CALL etl.finalize_run(%s)", (run_id,))
    return db.execute(
        "SELECT status, rows_read, rows_loaded, rows_rejected FROM etl.run_log"
        " WHERE run_id = %s ORDER BY run_date", (run_id,)).fetchall()


def reasons(db, run_id):
    return [r[0] for r in db.execute(
        "SELECT reason FROM etl.rejected_records WHERE run_id = %s ORDER BY rejected_id", (run_id,))]


def count(db, table):
    return db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_good_rows_are_published_with_types(db):
    run_id = start(db)
    stage(db, run_id, "A", tested=100)
    stage(db, run_id, "B")
    assert finalize(db, run_id, 2) == [("SUCCEEDED", 2, 2, 0)]
    assert db.execute("SELECT district, tested FROM mart.districts ORDER BY 1").fetchall() == [
        ("A", 100), ("B", None)]
    assert count(db, "staging.districts") == 0
    assert not any(run_data_checks(db).values())


def test_rerun_updates_instead_of_duplicating(db):
    for confirmed in (10, 12):
        run_id = start(db)
        stage(db, run_id, confirmed=confirmed)
        finalize(db, run_id, 1)
    assert db.execute("SELECT confirmed FROM mart.districts").fetchall() == [(12,)]


def test_business_rules_reject_with_reason(db):
    run_id = start(db)
    stage(db, run_id, "Good")
    stage(db, run_id, "Good", confirmed=11)
    stage(db, run_id, "Negative", confirmed=-1, recovered=-2, tested=-3)
    stage(db, run_id, " ")
    assert finalize(db, run_id, 4) == [("SUCCEEDED_WITH_REJECTS", 4, 1, 3)]
    assert sorted(reasons(db, run_id)) == [
        "DUPLICATE_KEY", "MISSING_DISTRICT", "NEGATIVE_CONFIRMED; NEGATIVE_RECOVERED; NEGATIVE_TESTED"]
    assert db.execute("SELECT confirmed FROM mart.districts").fetchall() == [(10,)]


def test_bad_row_does_not_block_a_good_row_with_the_same_key(db):
    run_id = start(db)
    stage(db, run_id, confirmed=-1)
    stage(db, run_id, confirmed=7)
    finalize(db, run_id, 2)
    assert reasons(db, run_id) == ["NEGATIVE_CONFIRMED"]
    assert db.execute("SELECT confirmed FROM mart.districts").fetchall() == [(7,)]


@pytest.mark.parametrize(("row", "reason"), [
    ({"day": None}, "MISSING_DATE"),
    ({"day": "31/10/2021"}, "INVALID_DATE"),
    ({"day": "2021-02-30"}, "INVALID_DATE"),
    ({"state": None}, "MISSING_STATE"),
    ({"district": " "}, "MISSING_DISTRICT"),
    ({"confirmed": None}, "MISSING_CONFIRMED"),
    ({"confirmed": "1.5"}, "NOT_AN_INTEGER_CONFIRMED"),
    ({"confirmed": "99999999999"}, "NOT_AN_INTEGER_CONFIRMED"),
    ({"confirmed": "x", "tested": "y"}, "NOT_AN_INTEGER_CONFIRMED; NOT_AN_INTEGER_TESTED"),
    ({}, "SCHEMA_INVALID"),
])
def test_schema_rejects_are_explained(db, row, reason):
    run_id = start(db)
    reject(db, run_id, **row)
    assert finalize(db, run_id, 1) == [("SUCCEEDED_WITH_REJECTS", 1, 0, 1)]
    assert reasons(db, run_id) == [reason]


def test_backfill_logs_each_date(db):
    run_id = start(db, "2021-10-29", "2021-10-31")
    stage(db, run_id, day="2021-10-29")
    stage(db, run_id, day="2021-10-31")
    reject(db, run_id, day="2021-10-31", confirmed="x")
    reject(db, run_id, day="unreadable")  # Counted against the first date.
    assert finalize(db, run_id, 4) == [
        ("SUCCEEDED_WITH_REJECTS", 2, 1, 1), ("NO_DATA", 0, 0, 0), ("SUCCEEDED_WITH_REJECTS", 2, 1, 1)]


def test_partial_load_is_refused(db):
    run_id = start(db)
    stage(db, run_id)
    assert finalize(db, run_id, 5) == [("FAILED", 0, 0, 0)]
    assert count(db, "mart.districts") == count(db, "staging.districts") == 0


def test_failed_run_is_never_published(db):
    run_id = start(db)
    stage(db, run_id)
    db.execute("CALL etl.fail_run(%s, 'boom')", (run_id,))
    assert finalize(db, run_id, 1) == [("FAILED", 0, 0, 0)]
    assert count(db, "mart.districts") == 0


def test_failure_without_a_run_id_is_ignored(db):
    run_id = start(db)
    db.execute("CALL etl.fail_run('', 'request was not valid JSON')")
    assert db.execute("SELECT status FROM etl.run_log WHERE run_id = %s", (run_id,)).fetchall() == [
        ("STARTED",)]


def test_finalize_can_be_repeated(db):
    run_id = start(db)
    stage(db, run_id)
    assert finalize(db, run_id, 1) == finalize(db, run_id, 1) == [("SUCCEEDED", 1, 1, 0)]


@pytest.mark.parametrize(("first", "last"), [
    ("2021-13-45", DAY), ("", DAY), ("31/10/2021", DAY), (DAY, "2021-10-01")])
def test_invalid_windows_are_refused(db, first, last):
    with pytest.raises(psycopg.Error), db.transaction():
        start(db, first, last)
    assert count(db, "etl.run_log") == 0


@pytest.mark.parametrize(("check", "damage"), [
    ("required_fields", "UPDATE mart.districts SET state = ' ' WHERE district = 'A'"),
    ("valid_dates", "UPDATE mart.districts SET recorded_date = '2019-01-01' WHERE district = 'A'"),
    ("non_negative_counts", "ALTER TABLE mart.districts DROP CONSTRAINT districts_confirmed_check;"
                            "UPDATE mart.districts SET confirmed = -1 WHERE district = 'A'"),
    ("duplicates", "UPDATE mart.districts SET district = 'a ' WHERE district = 'B'"),
    ("row_counts_match_run_log", "DELETE FROM mart.districts WHERE district = 'A'"),
    ("read_equals_loaded_plus_rejected", "UPDATE etl.run_log SET rows_read = 99"),
    ("rejects_have_a_reason", "UPDATE etl.rejected_records SET reason = NULL"),
    ("runs_stuck_over_one_hour", "UPDATE etl.run_log SET status = 'STARTED', started_at = '2021-01-01'"),
])
def test_data_checks_detect_damage(db, check, damage):
    run_id = start(db)
    for district in ("A", "B"):
        stage(db, run_id, district)
    stage(db, run_id, "C", confirmed=-1)
    finalize(db, run_id, 3)
    assert not any(run_data_checks(db).values())
    db.execute(damage)
    assert run_data_checks(db)[check] > 0
