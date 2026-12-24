# Districts pipeline: Apache NiFi and PostgreSQL

[![CI](https://github.com/aliashraf-dev343/nifi-districts-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/aliashraf-dev343/nifi-districts-pipeline/actions/workflows/ci.yml)

By Ali Ashraf

This pipeline loads India's district-level COVID-19 history into PostgreSQL. It checks
every row, keeps the ones it rejects, and can be re-run for any date without creating
duplicates.

This is my portfolio project. The design is production-style, but it has not run in
production.

## The problem

I started from a tutorial design ([credited below](#credits-and-licences)): scrape a web
page for a CSV link, keep yesterday's rows and insert them into Hive. It no longer works,
so I redesigned it:

| Original design | Problem | This project |
|---|---|---|
| Scrape HTML to find the CSV | Breaks when the page changes | Configurable URL, pinned to a commit |
| Always load "yesterday" | The source ended on 2021-10-31, so nothing loads | Configurable date, plus backfills |
| Every failure goes to one log step | Failed data is lost | Retries, a reject table and a dead-letter folder |
| All columns are strings | Bad values go unnoticed | Explicit schema and typed tables |
| Plain inserts | Re-running creates duplicates | Primary key and upsert |
| Hardcoded connection details | Unsafe and hard to move | `.env` and a NiFi Parameter Context |
| NiFi 1.x and Hive 3 | Both are out of support | NiFi 2.13.0 and PostgreSQL 17 |

## Architecture

```mermaid
flowchart TD
    daily["Daily schedule, 02:00"] --> open["Open run"]
    manual["Manual run or backfill"] --> open
    open --> source{"Source mode"}
    source -->|http| download["Download CSV"]
    source -->|file| sample["Read sample CSV"]
    download --> window
    sample --> window
    subgraph group ["Validate and stage: one run at a time"]
        window["Select dates"] --> validate{"Matches schema?"}
        validate -->|yes| staging[("staging.districts")]
        validate -->|no| rejects[("etl.rejected_records")]
    end
    staging --> finalize["Finalize run, one transaction"]
    rejects --> finalize
    finalize --> mart[("mart.districts")]
    finalize -->|"broken business rule"| rejects
    finalize --> log[("etl.run_log")]
    download -.->|failure| dead["Dead-letter folder"]
    group -.->|failure| dead
    dead -.-> log
```

| Table | Purpose |
|---|---|
| `staging.districts` | Typed rows of the current run, emptied when it ends |
| `mart.districts` | Final data, one row per date, state and district, partitioned by year |
| `etl.rejected_records` | Rejected rows, stored as text with the reason |
| `etl.run_log` | Run ID, date, status, and rows read, loaded and rejected |

## Quick start (Windows)

You need [Docker Desktop](https://docs.docker.com/desktop/setup/install/windows-install/)
and [Python 3.12+](https://www.python.org/downloads/). The containers are limited to
about 2.3 GB of memory. Close heavy programs first if your PC is short of it.

1. Create your settings file, then replace every `change-me` in it:

   ```powershell
   Copy-Item .env.example .env
   notepad .env
   ```

   The NiFi password and key need at least 12 characters.

2. Start the containers. The first start downloads more than 1 GB:

   ```powershell
   docker compose up --detach --build --wait
   ```

3. Import and start the flow:

   ```powershell
   py scripts/deploy_flow.py
   ```

4. Load the bundled sample and look at the result:

   ```powershell
   py scripts/run_window.py 2021-10-29 2021-10-31
   docker compose exec postgres psql -U etl -d covid -c "SELECT run_date, status, rows_read, rows_loaded, rows_rejected FROM etl.run_log ORDER BY started_at DESC, run_date"
   ```

   Each of the three dates should show 16 rows read and loaded. If you changed `POSTGRES_USER`
   or `POSTGRES_DB`, use those names instead of `etl` and `covid`.

The NiFi canvas is at <https://localhost:8443/nifi>. Your browser will warn about the
certificate because NiFi creates its own. To stop, run `docker compose down`. Your data
stays in Docker volumes.

### Load the full history

Set `SOURCE_MODE=http` in `.env`, then:

```powershell
py scripts/deploy_flow.py
py scripts/run_window.py 2020-04-26 2021-10-31
```

## Configuration

Edit `.env`, then run `py scripts/deploy_flow.py` to apply the pipeline settings.

| Setting | Default | Meaning |
|---|---|---|
| `SOURCE_MODE` | `file` | `file` uses the sample offline, `http` downloads `SOURCE_URL` |
| `SOURCE_URL` | Pinned GitHub CSV | Any CSV with the same column names |
| `RUN_DATE` | `2021-10-31` | Date the daily run loads. Use `yesterday` with a live source |
| `TRIGGER_PORT` | `8081` | Local port for manual runs |
| `POSTGRES_PORT` | `5433` | Local port for PostgreSQL |
| `NIFI_HEAP_MAX` | `1g` | NiFi memory. The container limit is 2 GB |

## Tests

```powershell
py -m venv .venv
.venv\Scripts\pip install -r requirements-dev.txt
.venv\Scripts\pytest -m "not database and not e2e"   # no services needed
.venv\Scripts\pytest                                 # everything, with the stack running
```

- **Static tests** check the flow, schemas, sample data and Compose file.
- **Database tests** check the SQL in a transaction that is always rolled back. They
  lock the tables for a few seconds, so don't run them during a load.
- **The end-to-end test** drives the real flow: a repeated run, bad records and a failed
  download. It removes its invented rows but leaves the 48 sample rows loaded.
- **[Data checks](tests/data_checks.sql)** cover required fields, dates, negative
  counts, duplicates and row counts.

GitHub Actions also lints the code and scans for secrets.

### What has been tested

The flow and all tests were run on Windows against NiFi 2.13.0 and PostgreSQL 17.12,
installed without Docker. A full backfill loaded 358,607 of 358,633 rows and rejected 26 that
contain negative counts, which matched a separate count of the source file.

GitHub Actions runs the same tests on Linux. It builds the Docker Compose stack from scratch,
deploys the flow and runs the end-to-end test against it with the bundled sample. The full
backfill has not been run in Docker.

## Design decisions

- **PostgreSQL instead of Hive.** NiFi 2 has no Hive processors, and the data is under
  400,000 rows. PostgreSQL gives real keys, upserts and transactions in far less memory.
  Hive or a lakehouse would make sense for much larger data.
- **Two layers of validation.** NiFi enforces the schema. SQL applies the rules that
  need the whole batch, such as duplicates, and writes a precise reason for each row.
- **No partial publishing.** NiFi records how many rows it selected. If the database
  received a different number, the run fails and the final table is left unchanged.
- **Waiting for both branches.** Valid and rejected rows are stored in parallel. NiFi's
  Batch Output setting holds the run until both are done.
- **Temporary and permanent errors differ.** A failed connection is retried with
  increasing delays. An impossible date or a 404 goes straight to the dead letters.
- **The flow is built by code.** `scripts/build_flow.py` creates it through NiFi's API
  and exports the JSON, so changes can be reviewed and repeated.

## Limitations

- The source is a finished archive, so the daily schedule shows the pattern rather than
  bringing in new data.
- This is a single NiFi node and a single database, with no alerting.
- Rows with an unreadable date can't be matched to a day, so every run rejects them again.
- If the source removes a row, a re-run doesn't delete it from the final table.
- A decrease in a cumulative count is accepted, because the source contains real corrections.
- The manual trigger has no login. It is only reachable from your own computer.

## Project layout

```text
nifi/         NiFi image, flow definition and Avro schemas
sql/          Tables and procedures
scripts/      Build, deploy and trigger the flow
data/sample/  Offline sample and invented bad records
tests/        Static, database and end-to-end tests
docs/         Runbook
```

See the [runbook](docs/RUNBOOK.md) for failures and backfills.

## Credits and licences

- The original idea follows Velotio's article
  [Building an ETL Workflow Using Apache NiFi and Hive](https://www.velotio.com/engineering-blog/building-an-etl-workflow-using-apache-nifi-and-hive).
  The flow, code and documentation here were written separately.
- Data comes from the volunteers of [COVID19-India](https://github.com/covid19india/data),
  used under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). See
  [the sample data notes](data/sample/README.md) for the changes made.
- My code and documentation are (c) 2026 Ali Ashraf, under the [MIT licence](LICENSE).
  That licence does not cover `data/sample/districts_sample.csv`, which stays under CC BY 4.0.
