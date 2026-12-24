-- Data quality checks. Every row should report 0 problems.
WITH latest AS (
    -- The most recent run that published each date.
    SELECT DISTINCT ON (run_date) run_date, run_id, rows_loaded
    FROM etl.run_log
    WHERE status IN ('SUCCEEDED', 'SUCCEEDED_WITH_REJECTS')
    ORDER BY run_date, finished_at DESC
)
SELECT 'required_fields' AS check_name, count(*) AS problems
FROM mart.districts
WHERE btrim(state) = '' OR btrim(district) = ''
UNION ALL
SELECT 'valid_dates', count(*)
FROM mart.districts
-- India confirmed its first case on 2020-01-30.
WHERE recorded_date < DATE '2020-01-30' OR recorded_date > current_date
UNION ALL
SELECT 'non_negative_counts', count(*)
FROM mart.districts
WHERE least(confirmed, recovered, deceased, other, tested) < 0
UNION ALL
-- The primary key stops exact duplicates; this finds ones that differ in case or spacing.
SELECT 'duplicates', count(*)
FROM (
    SELECT 1 FROM mart.districts
    GROUP BY recorded_date, lower(btrim(state)), lower(btrim(district))
    HAVING count(*) > 1
) AS d
UNION ALL
SELECT 'row_counts_match_run_log', count(*)
FROM latest AS l
WHERE l.rows_loaded <> (
    SELECT count(*) FROM mart.districts AS m
    WHERE m.recorded_date = l.run_date AND m.run_id = l.run_id)
UNION ALL
SELECT 'read_equals_loaded_plus_rejected', count(*)
FROM etl.run_log
WHERE rows_read <> rows_loaded + rows_rejected
UNION ALL
SELECT 'rejects_have_a_reason', count(*)
FROM etl.rejected_records AS r
JOIN (SELECT DISTINCT run_id FROM etl.run_log
      WHERE status = 'SUCCEEDED_WITH_REJECTS') AS g USING (run_id)
WHERE coalesce(r.reason, '') = ''
UNION ALL
SELECT 'runs_stuck_over_one_hour', count(*)
FROM etl.run_log
WHERE status = 'STARTED' AND started_at < now() - interval '1 hour';
