# Runbook

Run the commands in PowerShell from the project folder. They assume the default database
name and user from `.env.example`.

## Check recent runs

```powershell
docker compose exec postgres psql -U etl -d covid -c "SELECT run_id, run_date, status, rows_read, rows_loaded, rows_rejected, error_message FROM etl.run_log ORDER BY started_at DESC, run_date LIMIT 20"
```

| Status | Meaning | What to do |
|---|---|---|
| `SUCCEEDED` | Every row was loaded | Nothing |
| `SUCCEEDED_WITH_REJECTS` | Good rows were loaded, some were rejected | [Review the rejected rows](#review-rejected-rows) |
| `NO_DATA` | The source has no rows for that date | Check the date. The archive covers 2020-04-26 to 2021-10-31 |
| `FAILED` | Nothing was published | [Handle a failed run](#handle-a-failed-run) |
| `STARTED` | Still running or retrying | If it lasts over 10 minutes, see [Stuck runs](#stuck-runs) |

## Run the data checks

Every row should show 0 problems.

```powershell
Get-Content tests/data_checks.sql | docker compose exec -T postgres psql -U etl -d covid
```

## Backfill

```powershell
py scripts/run_window.py 2021-10-31              # one date
py scripts/run_window.py 2021-10-01 2021-10-31   # a range
```

- Repeating a date is safe. Existing rows are updated, not duplicated.
- Each request downloads the file once, so one long range is faster than many short ones.
- Requests are queued and processed one at a time.
- With `SOURCE_MODE=file`, only the three sample dates exist.

## Review rejected rows

```powershell
docker compose exec postgres psql -U etl -d covid -c "SELECT reason, count(*) FROM etl.rejected_records GROUP BY 1 ORDER BY 2 DESC"
```

Add `WHERE run_id = '...'` to see one run. The table keeps the original text of each row.
Fix the source, or accept the rejection, then run the date again. Older rejects stay as history.

## Handle a failed run

1. Read `error_message` in the run log.
2. List the dead letters. Each failure has a `.data` file and a matching `.reason.json`:

   ```powershell
   docker compose exec nifi ls -l /opt/nifi/dead-letter
   ```

3. Copy them out if you need a closer look:

   ```powershell
   docker compose cp nifi:/opt/nifi/dead-letter ./dead-letter
   ```

4. Fix the cause and run the same dates again. You don't need to clean up first.

| Error | Likely cause |
|---|---|
| `HTTP status 404` | `SOURCE_URL` is wrong. Fix `.env`, then run `py scripts/deploy_flow.py` |
| A timeout or connection error | Network problem that outlasted the retries. Run the dates again |
| `Row count mismatch` | Some rows never reached the database. Run the dates again, and check the NiFi log if it repeats |
| `date/time field value out of range` | The request had an impossible date. It appears only in the dead letters, not in the run log |
| A dead letter whose name starts with `_` | The request was not valid JSON, so it never got a run ID. Send it again with `run_window.py` |

NiFi doesn't delete dead letters. Remove old files once you have dealt with them.

## Stuck runs

After an error, a step retries up to five times, which takes about three minutes. If a
run is still `STARTED` after ten:

1. Check that both containers are healthy with `docker compose ps`.
2. Read the log with `docker compose logs --tail 100 nifi`.
3. Open <https://localhost:8443/nifi> and look for red markers or a growing queue.
4. Restart NiFi with `docker compose restart nifi`. Queued work is kept on disk.

If the run never finishes, close it by hand and run the dates again:

```powershell
docker compose exec postgres psql -U etl -d covid -c "CALL etl.fail_run('RUN_ID', 'Closed by hand')"
```

## Setup problems

| Symptom | Fix |
|---|---|
| `port is already allocated` | Change `POSTGRES_PORT` or `TRIGGER_PORT` in `.env`, then run `docker compose up --detach` and `py scripts/deploy_flow.py` |
| NiFi keeps restarting | It is probably out of memory. Close other programs and check `docker stats` |
| `NiFi rejected the username or password` | Match `.env`, then run `docker compose up --detach --force-recreate nifi` |
| Database password rejected | The password is set only when the database volume is created. Put the old one back, or change it with `ALTER ROLE` |
| NiFi fails after changing `NIFI_SENSITIVE_PROPS_KEY` | Put the old key back. Saved secrets were encrypted with it |

## Change the flow

1. Edit `scripts/build_flow.py`.
2. Build it on an empty NiFi, not the one you use. The script stops if the flow already exists.
3. Run `py scripts/build_flow.py`. It rewrites `nifi/flows/districts_pipeline.json`.
4. Run `py scripts/deploy_flow.py --replace`, then the tests.

## Delete everything

This permanently deletes the database, the NiFi state and the dead letters:

```powershell
docker compose down --volumes
```
