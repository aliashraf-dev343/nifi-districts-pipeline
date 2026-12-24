"""Build the pipeline in a running NiFi and export nifi/flows/districts_pipeline.json.

Only needed when changing the flow. To install the flow, use deploy_flow.py.
The export comes from NiFi itself, and NiFi leaves sensitive values out of it.
"""

import json

from nifi_client import DEFAULT_URL, ROOT, NiFi, load_settings, require

NAME = "districts-pipeline"
FLOW_FILE = ROOT / "nifi" / "flows" / "districts_pipeline.json"
CSV_URL = ("https://raw.githubusercontent.com/covid19india/data/"
           "ae592809b4e16f6c96c8f191f3b08657a0747552/csv/latest/districts.csv")

# name: (default, sensitive, description)
PARAMETERS = {
    "source.mode": ("file", False, "file = bundled sample, http = download source.url"),
    "source.url": (CSV_URL, False, "Districts CSV, pinned to a commit"),
    "source.file": ("/opt/nifi/sample/districts_sample.csv", False, "CSV used when source.mode is file"),
    "run.date": ("2021-10-31", False, "Date for the daily run: YYYY-MM-DD, or yesterday for a live source"),
    "trigger.port": ("8081", False, "Port of the manual run and backfill endpoint"),
    "dead.letter.dir": ("/opt/nifi/dead-letter", False, "Where failed FlowFiles and their reasons are kept"),
    "db.url": ("jdbc:postgresql://postgres:5432/covid", False, "Warehouse JDBC URL"),
    "db.driver": ("/opt/nifi/drivers/postgresql.jar", False, "JDBC driver file"),
    "db.user": ("etl", False, "Warehouse user"),
    "db.password": (None, True, "Warehouse password, set by deploy_flow.py"),
}

# Keeps rows inside the window, plus rows whose date is missing or not YYYY-MM-DD.
# Those can't be matched to a day, so they go on to validation and are rejected there.
WINDOW_SQL = """SELECT '${run_id}' AS "run_id", "Date" AS "recorded_date", "State" AS "state",
  "District" AS "district", "Confirmed" AS "confirmed", "Recovered" AS "recovered",
  "Deceased" AS "deceased", "Other" AS "other", "Tested" AS "tested"
FROM FLOWFILE
WHERE "Date" BETWEEN '${start_date}' AND '${end_date}'
   OR "Date" IS NULL
   OR "Date" NOT SIMILAR TO '[0-9]{4}-[0-9]{2}-[0-9]{2}'"""

FAILURE_REASON = (
    "${putdatabaserecord.error:replaceNull(${error.message}):replaceNull(${invokehttp.java.exception.message})"
    ":replaceNull(${invokehttp.status.code:isEmpty():ifElse("
    "'No error detail was attached. Check the NiFi log at this time.',"
    " ${invokehttp.status.code:prepend('HTTP status ')})})}")


class Builder:
    def __init__(self, nifi):
        self.nifi = nifi
        self.types = {t["type"].rsplit(".", 1)[-1]: t for kind in ("processor", "controller-service")
                      for t in nifi.get(f"/flow/{kind}-types")[
                          "processorTypes" if kind == "processor" else "controllerServiceTypes"]}

    def processor(self, group, kind, name, x, y, properties, terminate=(), retry=(), **config):
        spec = self.types[kind]
        if retry:
            config.update(retryCount=5, retriedRelationships=list(retry),
                          backoffMechanism="PENALIZE_FLOWFILE", maxBackoffPeriod="2 mins")
            config.setdefault("penaltyDuration", "5 sec")
        created = self.nifi.post(f"/process-groups/{group}/processors", {
            "revision": self.nifi.revision(),
            "component": {"type": spec["type"], "bundle": spec["bundle"], "name": name,
                          "position": {"x": x, "y": y},
                          "config": {"properties": properties,
                                     "autoTerminatedRelationships": list(terminate), **config}}})
        return {"id": created["id"], "groupId": group, "type": "PROCESSOR"}

    def service(self, group, kind, name, properties):
        spec = self.types[kind]
        return self.nifi.post(f"/process-groups/{group}/controller-services", {
            "revision": self.nifi.revision(),
            "component": {"type": spec["type"], "bundle": spec["bundle"], "name": name,
                          "properties": properties}})["id"]

    def group(self, parent, name, x, y, context, **options):
        created = self.nifi.post(f"/process-groups/{parent}/process-groups", {
            "revision": self.nifi.revision(),
            "component": {"name": name, "position": {"x": x, "y": y},
                          "parameterContext": {"id": context}}})
        if options:
            # NiFi ignores concurrency settings on create, so apply them as an update.
            self.nifi.put(f"/process-groups/{created['id']}", {
                "revision": created["revision"], "component": {"id": created["id"], **options}})
        return created["id"]

    def port(self, group, kind, name, x, y):
        created = self.nifi.post(f"/process-groups/{group}/{kind}-ports", {
            "revision": self.nifi.revision(),
            "component": {"name": name, "position": {"x": x, "y": y}}})
        return {"id": created["id"], "groupId": group, "type": f"{kind.upper()}_PORT"}

    def connect(self, group, source, target, relationships=()):
        """Connect with explicit back pressure: files are few but can be large."""
        self.nifi.post(f"/process-groups/{group}/connections", {
            "revision": self.nifi.revision(),
            "component": {"source": source, "destination": target,
                          "selectedRelationships": list(relationships),
                          "backPressureObjectThreshold": 100,
                          "backPressureDataSizeThreshold": "256 MB",
                          "flowFileExpiration": "0 sec"}})

    def call(self, group, name, x, y, pool, sql, retry=("retry", "failure"), **options):
        """PutSQL running one procedure per transaction, retried with backoff."""
        return self.processor(group, "PutSQL", name, x, y,
                              {"JDBC Connection Pool": pool, "SQL Statement": sql, "Batch Size": "1",
                               "Support Fragmented Transactions": "false"},
                              retry=retry, **options)

    def dead_letter(self, group, x, y, pool):
        """Keep the failed content, write its reason next to it, and fail the run."""
        describe = self.processor(group, "UpdateAttribute", "Describe failure", x, y, {
            "Delete Attributes Expression": r"sql\.args\..*", "error_reason": FAILURE_REASON,
            "filename": "${run_id}_${uuid}.data"})
        content = self.processor(group, "PutFile", "Save failed content", x, y + 200,
                                 {"Directory": "#{dead.letter.dir}"})
        to_json = self.processor(group, "AttributesToJSON", "Build failure report", x, y + 400, {
            "Attributes List": "run_id,run_mode,start_date,end_date,error_reason,filename",
            "Destination": "flowfile-content"})
        rename = self.processor(group, "UpdateAttribute", "Name failure report", x, y + 600, {
            "filename": "${filename:replace('.data', '.reason.json')}",
            "sql.args.1.type": "12", "sql.args.1.value": "${run_id}",
            "sql.args.2.type": "12", "sql.args.2.value": "${error_reason} [dead letter: ${filename}]"})
        report = self.processor(group, "PutFile", "Save failure report", x, y + 800,
                                {"Directory": "#{dead.letter.dir}"})
        # The evidence is already on disk, so this last step may give up after its retries.
        fail = self.call(group, "Mark run failed", x, y + 1000, pool, "CALL etl.fail_run(?, ?)",
                         terminate=("success", "failure", "retry"))
        self.connect(group, describe, content, ["success"])
        self.connect(group, content, to_json, ["success"])
        self.connect(group, to_json, rename, ["success"])
        self.connect(group, rename, report, ["success"])
        self.connect(group, report, fail, ["success"])
        # Never drop data: if the disk is unavailable, hold it in the queue.
        self.connect(group, content, content, ["failure"])
        self.connect(group, report, report, ["failure"])
        self.connect(group, to_json, to_json, ["failure"])
        return describe


def schema(name):
    path = ROOT / "nifi" / "schemas" / f"{name}.avsc"
    return json.dumps(json.loads(path.read_text(encoding="utf-8")), indent=2)


def build(nifi):
    if nifi.find_group(NAME) or nifi.find_context(NAME):
        raise SystemExit(f"'{NAME}' already exists in this NiFi. Build on an empty instance.")
    b = Builder(nifi)

    context = nifi.post("/parameter-contexts", {"revision": nifi.revision(), "component": {
        "name": NAME, "description": "Settings for the districts pipeline", "parameters": [
            {"parameter": {"name": k, "value": v, "sensitive": s, "description": d}}
            for k, (v, s, d) in PARAMETERS.items()]}})["id"]
    top = b.group(nifi.root_id(), NAME, 0, 0, context)

    pool = b.service(top, "DBCPConnectionPool", "Warehouse", {
        "Database Connection URL": "#{db.url}", "Database Driver Class Name": "org.postgresql.Driver",
        "Database Driver Locations": "#{db.driver}", "Database User": "#{db.user}",
        "Password": "#{db.password}", "Max Total Connections": "4", "Max Wait Time": "10 secs",
        "Validation Query": "SELECT 1"})
    text_schema = {"Schema Access Strategy": "schema-text-property"}
    csv_reader = b.service(top, "CSVReader", "Source CSV reader", {
        **text_schema, "Schema Text": schema("district_source"), "Treat First Line as Header": "true"})
    raw_reader = b.service(top, "JsonTreeReader", "Raw row reader", {
        **text_schema, "Schema Text": schema("district_raw")})
    writer = b.service(top, "JsonRecordSetWriter", "JSON writer", {"Date Format": "yyyy-MM-dd"})

    # --- top level: trigger -> open run -> fetch -> stage -> finalize ---
    daily = b.processor(top, "GenerateFlowFile", "Daily schedule (02:00)", 0, 0, {
        "run_mode": "daily",
        "start_date": '${#{run.date}:equals("yesterday"):ifElse('
                      '${now():toNumber():minus(86400000):format("yyyy-MM-dd")}, ${#{run.date}})}'},
        schedulingStrategy="CRON_DRIVEN", schedulingPeriod="0 0 2 * * ?")
    listen = b.processor(top, "ListenHTTP", "Manual run and backfill", 500, -200, {
        "Base Path": "runs", "Listening Port": "#{trigger.port}", "Return Code": "202",
        "Maximum Thread Pool Size": "8"})
    window = b.processor(top, "EvaluateJsonPath", "Read requested dates", 500, 0, {
        "Destination": "flowfile-attribute", "start_date": "$.start_date", "end_date": "$.end_date"},
        terminate=("unmatched",))
    prepare = b.processor(top, "UpdateAttribute", "Create run ID", 0, 200, {
        "run_id": "${UUID()}", "run_mode": "${run_mode:replaceNull('manual')}",
        "end_date": "${end_date:isEmpty():ifElse(${start_date}, ${end_date})}"})
    arguments = b.processor(top, "UpdateAttribute", "Set SQL arguments", 0, 400, {
        f"sql.args.{i}.{key}": value
        for i, name in enumerate(("run_id", "run_mode", "start_date", "end_date"), 1)
        for key, value in (("type", "12"), ("value", f"${{{name}}}"))})
    # A bad date fails permanently, so only transient errors are retried here.
    start = b.call(top, "Open run", 0, 600, pool, "CALL etl.start_run(?, ?, ?, ?)",
                   retry=("retry",))
    # PutSQL binds every sql.args.* attribute, so leftovers would break later calls.
    clear = b.processor(top, "UpdateAttribute", "Clear SQL arguments", 500, 600,
                        {"Delete Attributes Expression": r"sql\.args\..*"})
    route = b.processor(top, "RouteOnAttribute", "Choose source", 0, 800,
                        {"file": '${#{source.mode}:equals("file")}'})
    download = b.processor(top, "InvokeHTTP", "Download CSV", 0, 1000, {
        "HTTP URL": "#{source.url}", "Socket Read Timeout": "60 secs", "Connection Timeout": "10 secs"},
        terminate=("Original",), retry=("Retry", "Failure"))
    fetch = b.processor(top, "FetchFile", "Read sample CSV", 500, 1000,
                        {"File to Fetch": "#{source.file}"})
    finalize = b.call(top, "Finalize run", 0, 1500, pool, "CALL etl.finalize_run('${run_id}')",
                      terminate=("success",))
    dead = b.dead_letter(top, 1100, 400, pool)

    # Batch Output holds the finished FlowFile until every branch in this group is
    # done, so a run is only finalized once valid and invalid rows are both stored.
    stage = b.group(top, "Validate and stage", 0, 1250, context,
                    flowfileConcurrency="SINGLE_FLOWFILE_PER_NODE", flowfileOutboundPolicy="BATCH_OUTPUT")
    entry = b.port(stage, "input", "csv", 0, 0)
    exit_ = b.port(stage, "output", "staged", 600, 200)
    select = b.processor(stage, "QueryRecord", "Select run window", 0, 200, {
        "Record Reader": csv_reader, "Record Writer": writer,
        "Include Zero Record FlowFiles": "true", "window": WINDOW_SQL})
    # run_id and record.count are generated by NiFi, never taken from input.
    count = b.call(stage, "Log rows selected", 0, 500, pool,
                   "CALL etl.set_window_rows('${run_id}', '${record.count}')")
    validate = b.processor(stage, "ValidateRecord", "Validate against schema", 0, 800, {
        "Record Reader": raw_reader, "Record Writer": writer,
        "Schema Access Strategy": "schema-text-property", "Schema Text": schema("district"),
        "Allow Extra Fields": "false", "Strict Type Checking": "false"})
    load = {"Record Reader": raw_reader, "Database Type": "PostgreSQL", "Statement Type": "INSERT",
            "Database Connection Pooling Service": pool}
    valid = b.processor(stage, "PutDatabaseRecord", "Load staging", 0, 1000, {
        **load, "Schema Name": "staging", "Table Name": "districts",
        "Unmatched Field Behavior": "Fail on Unmatched Fields"},
        terminate=("success",), retry=("retry",))
    invalid = b.processor(stage, "PutDatabaseRecord", "Store rejected records", 500, 1000, {
        **load, "Schema Name": "etl", "Table Name": "rejected_records"},
        terminate=("success",), retry=("retry",))
    stage_dead = b.dead_letter(stage, 1100, 400, pool)

    b.connect(top, listen, window, ["success"])
    b.connect(top, window, prepare, ["matched"])
    b.connect(top, daily, prepare, ["success"])
    b.connect(top, prepare, arguments, ["success"])
    b.connect(top, arguments, start, ["success"])
    b.connect(top, start, clear, ["success"])
    b.connect(top, clear, route, ["success"])
    b.connect(top, route, fetch, ["file"])
    b.connect(top, route, download, ["unmatched"])
    b.connect(top, download, entry, ["Response"])
    b.connect(top, fetch, entry, ["success"])
    b.connect(top, exit_, finalize)
    b.connect(top, window, dead, ["failure"])
    b.connect(top, start, dead, ["failure", "retry"])
    b.connect(top, download, dead, ["Failure", "No Retry", "Retry"])
    b.connect(top, fetch, dead, ["failure", "not.found", "permission.denied"])
    b.connect(top, finalize, dead, ["failure", "retry"])

    b.connect(stage, entry, select)
    b.connect(stage, select, exit_, ["original"])
    b.connect(stage, select, count, ["window"])
    b.connect(stage, count, validate, ["success"])
    b.connect(stage, validate, valid, ["valid"])
    b.connect(stage, validate, invalid, ["invalid"])
    b.connect(stage, select, stage_dead, ["failure"])
    b.connect(stage, count, stage_dead, ["failure", "retry"])
    b.connect(stage, validate, stage_dead, ["failure"])
    b.connect(stage, valid, stage_dead, ["failure", "retry"])
    b.connect(stage, invalid, stage_dead, ["failure", "retry"])
    return top


def main():
    settings = load_settings()
    nifi = NiFi(settings.get("NIFI_URL", DEFAULT_URL))
    nifi.login(require(settings, "NIFI_USERNAME"), require(settings, "NIFI_PASSWORD"))
    group = build(nifi)
    export = nifi.get(f"/process-groups/{group}/download?includeReferencedServices=true")
    FLOW_FILE.parent.mkdir(parents=True, exist_ok=True)
    FLOW_FILE.write_text(json.dumps(export, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    print(f"Exported {FLOW_FILE.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
