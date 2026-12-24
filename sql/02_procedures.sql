-- Procedures called by NiFi (PutSQL). Arguments are text because they arrive as
-- FlowFile attributes; each procedure casts and validates them.

-- Opens a run: validates the window and logs one row per date.
CREATE OR REPLACE PROCEDURE etl.start_run(
    p_run_id text, p_mode text, p_start text, p_end text
)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_start !~ '^\d{4}-\d{2}-\d{2}$' OR p_end !~ '^\d{4}-\d{2}-\d{2}$' THEN
        RAISE EXCEPTION 'Dates must be YYYY-MM-DD, got start=% end=%', p_start, p_end;
    END IF;
    IF p_end::date < p_start::date THEN
        RAISE EXCEPTION 'End date % is before start date %', p_end, p_start;
    END IF;

    -- ON CONFLICT: NiFi may retry a call that had already committed.
    INSERT INTO etl.run_log (run_id, run_date, run_mode)
    SELECT p_run_id::uuid, d::date, p_mode
    FROM generate_series(p_start::date, p_end::date, interval '1 day') AS d
    ON CONFLICT (run_id, run_date) DO NOTHING;
END;
$$;

-- Stores how many rows NiFi selected, before they are split into valid and invalid.
CREATE OR REPLACE PROCEDURE etl.set_window_rows(p_run_id text, p_rows text)
LANGUAGE sql AS $$
    UPDATE etl.run_log SET window_rows = p_rows::integer WHERE run_id = p_run_id::uuid;
$$;

-- Marks a run as failed. Does nothing if the run was never opened, which includes
-- requests that failed before they were given a run ID.
CREATE OR REPLACE PROCEDURE etl.fail_run(p_run_id text, p_error text)
LANGUAGE sql AS $$
    UPDATE etl.run_log
    SET status = 'FAILED', error_message = left(p_error, 2000), finished_at = now()
    WHERE run_id = nullif(p_run_id, '')::uuid AND status = 'STARTED';
$$;

-- Explains why a raw record failed schema validation.
CREATE OR REPLACE FUNCTION etl.schema_reject_reason(r etl.rejected_records)
RETURNS text
LANGUAGE sql STABLE AS $$
    SELECT coalesce(nullif(concat_ws('; ',
        CASE WHEN coalesce(btrim(r.recorded_date), '') = '' THEN 'MISSING_DATE'
             WHEN NOT pg_input_is_valid(r.recorded_date, 'date')
                  OR r.recorded_date !~ '^\d{4}-\d{2}-\d{2}$' THEN 'INVALID_DATE' END,
        CASE WHEN coalesce(btrim(r.state), '') = '' THEN 'MISSING_STATE' END,
        CASE WHEN coalesce(btrim(r.district), '') = '' THEN 'MISSING_DISTRICT' END,
        (SELECT string_agg(
                    CASE WHEN coalesce(btrim(c.val), '') = '' THEN 'MISSING_' ELSE 'NOT_AN_INTEGER_' END
                    || c.name, '; ' ORDER BY c.ord)
         FROM (VALUES (1, 'CONFIRMED', r.confirmed, true), (2, 'RECOVERED', r.recovered, true),
                      (3, 'DECEASED', r.deceased, true), (4, 'OTHER', r.other, true),
                      (5, 'TESTED', r.tested, false)) AS c(ord, name, val, required)
         WHERE (coalesce(btrim(c.val), '') = '' AND c.required)
            OR (coalesce(btrim(c.val), '') <> '' AND NOT pg_input_is_valid(c.val, 'integer')))
    ), ''), 'SCHEMA_INVALID');
$$;

-- Closes a run in one transaction: applies business rules, publishes to
-- mart.districts, records the counts and clears staging.
CREATE OR REPLACE PROCEDURE etl.finalize_run(p_run_id text)
LANGUAGE plpgsql AS $$
DECLARE
    v_run      uuid := p_run_id::uuid;
    v_expected integer;
    v_actual   integer;
BEGIN
    -- One publisher at a time; overlapping backfills queue here.
    PERFORM pg_advisory_xact_lock(hashtext('etl.finalize_run'));

    -- Nothing to do if the run failed earlier or was already finalized.
    PERFORM 1 FROM etl.run_log WHERE run_id = v_run AND status = 'STARTED';
    IF NOT FOUND THEN
        DELETE FROM staging.districts WHERE run_id = v_run;
        RETURN;
    END IF;

    SELECT max(window_rows) INTO v_expected FROM etl.run_log WHERE run_id = v_run;
    SELECT (SELECT count(*) FROM staging.districts WHERE run_id = v_run)
         + (SELECT count(*) FROM etl.rejected_records WHERE run_id = v_run)
      INTO v_actual;

    -- Refuse to publish a partial load.
    IF v_expected IS DISTINCT FROM v_actual THEN
        CALL etl.fail_run(p_run_id, format(
            'Row count mismatch: NiFi selected %s rows, database received %s',
            coalesce(v_expected::text, 'unknown'), v_actual));
        DELETE FROM staging.districts WHERE run_id = v_run;
        RETURN;
    END IF;

    UPDATE etl.rejected_records AS r
    SET reason = etl.schema_reject_reason(r)
    WHERE r.run_id = v_run AND r.reason IS NULL;

    -- Business rules: no blank keys, no negative counts, one row per key.
    WITH checked AS (
        SELECT s.*,
               nullif(concat_ws('; ',
                   CASE WHEN btrim(s.state) = '' THEN 'MISSING_STATE' END,
                   CASE WHEN btrim(s.district) = '' THEN 'MISSING_DISTRICT' END,
                   CASE WHEN s.confirmed < 0 THEN 'NEGATIVE_CONFIRMED' END,
                   CASE WHEN s.recovered < 0 THEN 'NEGATIVE_RECOVERED' END,
                   CASE WHEN s.deceased < 0 THEN 'NEGATIVE_DECEASED' END,
                   CASE WHEN s.other < 0 THEN 'NEGATIVE_OTHER' END,
                   CASE WHEN s.tested < 0 THEN 'NEGATIVE_TESTED' END), '') AS rule_reason
        FROM staging.districts AS s
        WHERE s.run_id = v_run
    ), ranked AS (
        -- Only rows that pass the other rules compete for the key.
        SELECT c.*,
               row_number() OVER (
                   PARTITION BY (c.rule_reason IS NULL), c.recorded_date, c.state, c.district
                   ORDER BY c.staging_id) AS key_rank
        FROM checked AS c
    ), removed AS (
        DELETE FROM staging.districts AS s
        USING ranked AS k
        WHERE s.staging_id = k.staging_id
          AND (k.rule_reason IS NOT NULL OR k.key_rank > 1)
        RETURNING s.*, coalesce(k.rule_reason, 'DUPLICATE_KEY') AS reject_reason
    )
    INSERT INTO etl.rejected_records
        (run_id, recorded_date, state, district, confirmed, recovered, deceased, other, tested, reason)
    SELECT run_id, recorded_date::text, state, district, confirmed::text, recovered::text,
           deceased::text, other::text, tested::text, reject_reason
    FROM removed;

    INSERT INTO mart.districts AS m
        (recorded_date, state, district, confirmed, recovered, deceased, other, tested, run_id)
    SELECT recorded_date, state, district, confirmed, recovered, deceased, other, tested, run_id
    FROM staging.districts
    WHERE run_id = v_run
    ON CONFLICT (recorded_date, state, district) DO UPDATE
    SET confirmed = excluded.confirmed,
        recovered = excluded.recovered,
        deceased  = excluded.deceased,
        other     = excluded.other,
        tested    = excluded.tested,
        run_id    = excluded.run_id,
        loaded_at = now();

    -- A rejected row whose date is unreadable or outside the window is counted
    -- against the first date of the run.
    WITH loaded AS (
        SELECT recorded_date AS d, count(*) AS n
        FROM staging.districts WHERE run_id = v_run GROUP BY 1
    ), rejected AS (
        SELECT coalesce(l.run_date, f.first_date) AS d, count(*) AS n
        FROM etl.rejected_records AS r
        CROSS JOIN (SELECT min(run_date) AS first_date FROM etl.run_log WHERE run_id = v_run) AS f
        LEFT JOIN etl.run_log AS l
               ON l.run_id = r.run_id AND l.run_date::text = r.recorded_date
        WHERE r.run_id = v_run
        GROUP BY 1
    ), totals AS (
        SELECT g.run_date, coalesce(l.n, 0) AS loaded, coalesce(r.n, 0) AS rejected
        FROM etl.run_log AS g
        LEFT JOIN loaded AS l ON l.d = g.run_date
        LEFT JOIN rejected AS r ON r.d = g.run_date
        WHERE g.run_id = v_run
    )
    UPDATE etl.run_log AS g
    SET rows_read     = t.loaded + t.rejected,
        rows_loaded   = t.loaded,
        rows_rejected = t.rejected,
        status        = CASE WHEN t.loaded + t.rejected = 0 THEN 'NO_DATA'
                             WHEN t.rejected > 0 THEN 'SUCCEEDED_WITH_REJECTS'
                             ELSE 'SUCCEEDED' END,
        finished_at   = now()
    FROM totals AS t
    WHERE g.run_id = v_run AND g.run_date = t.run_date;

    DELETE FROM staging.districts WHERE run_id = v_run;
END;
$$;
