-- Tables for the districts pipeline. Safe to run more than once.

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS etl;

-- One row per run and calendar date, so a backfill of N dates logs N rows.
CREATE TABLE IF NOT EXISTS etl.run_log (
    run_id         uuid        NOT NULL,
    run_date       date        NOT NULL,
    run_mode       text        NOT NULL CHECK (run_mode IN ('daily', 'manual')),
    status         text        NOT NULL DEFAULT 'STARTED'
        CHECK (status IN ('STARTED', 'SUCCEEDED', 'SUCCEEDED_WITH_REJECTS', 'NO_DATA', 'FAILED')),
    -- Rows NiFi selected for the whole run window. Used to detect partial loads.
    window_rows    integer,
    rows_read      integer     NOT NULL DEFAULT 0,
    rows_loaded    integer     NOT NULL DEFAULT 0,
    rows_rejected  integer     NOT NULL DEFAULT 0,
    error_message  text,
    started_at     timestamptz NOT NULL DEFAULT now(),
    finished_at    timestamptz,
    PRIMARY KEY (run_id, run_date)
);

CREATE INDEX IF NOT EXISTS run_log_run_date_idx ON etl.run_log (run_date, started_at DESC);

-- Typed landing area. Rows are removed when their run is finalized.
CREATE TABLE IF NOT EXISTS staging.districts (
    staging_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         uuid    NOT NULL,
    recorded_date  date    NOT NULL,
    state          text    NOT NULL,
    district       text    NOT NULL,
    confirmed      integer NOT NULL,
    recovered      integer NOT NULL,
    deceased       integer NOT NULL,
    other          integer NOT NULL,
    tested         integer
);

CREATE INDEX IF NOT EXISTS staging_districts_run_id_idx ON staging.districts (run_id);

-- Record-level dead letters. Values stay as text so that nothing is lost.
CREATE TABLE IF NOT EXISTS etl.rejected_records (
    rejected_id    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id         uuid        NOT NULL,
    recorded_date  text,
    state          text,
    district       text,
    confirmed      text,
    recovered      text,
    deceased       text,
    other          text,
    tested         text,
    reason         text,
    rejected_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS rejected_records_run_id_idx ON etl.rejected_records (run_id);

-- Final table. The primary key is what makes a repeated run idempotent.
CREATE TABLE IF NOT EXISTS mart.districts (
    recorded_date  date        NOT NULL,
    state          text        NOT NULL,
    district       text        NOT NULL,
    confirmed      integer     NOT NULL CHECK (confirmed >= 0),
    recovered      integer     NOT NULL CHECK (recovered >= 0),
    deceased       integer     NOT NULL CHECK (deceased >= 0),
    other          integer     NOT NULL CHECK (other >= 0),
    tested         integer     CHECK (tested >= 0),
    run_id         uuid        NOT NULL,
    loaded_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (recorded_date, state, district)
) PARTITION BY RANGE (recorded_date);

CREATE TABLE IF NOT EXISTS mart.districts_2020 PARTITION OF mart.districts
    FOR VALUES FROM ('2020-01-01') TO ('2021-01-01');
CREATE TABLE IF NOT EXISTS mart.districts_2021 PARTITION OF mart.districts
    FOR VALUES FROM ('2021-01-01') TO ('2022-01-01');
CREATE TABLE IF NOT EXISTS mart.districts_default PARTITION OF mart.districts DEFAULT;
