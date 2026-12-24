"""Checks that need no running services."""

import csv
import datetime
import json
import re
import socket
import threading
from pathlib import Path

import build_flow
import deploy_flow
import pytest

ROOT = Path(__file__).resolve().parent.parent
FLOW_TEXT = (ROOT / "nifi/flows/districts_pipeline.json").read_text(encoding="utf-8")
FLOW = json.loads(FLOW_TEXT)
TOP = FLOW["flowContents"]
STAGE = TOP["processGroups"][0]
PARAMETERS = {p["name"]: p for p in FLOW["parameterContexts"]["districts-pipeline"]["parameters"]}
PROCESSORS = [(group["name"], p) for group in (TOP, STAGE) for p in group["processors"]]


def read_csv(name):
    with open(ROOT / "data/sample" / name, encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file))


@pytest.mark.parametrize("path", sorted((ROOT / "nifi").rglob("*.avsc")), ids=lambda p: p.name)
def test_schema_file_is_a_valid_record(path):
    schema = json.loads(path.read_text(encoding="utf-8"))
    names = [field["name"] for field in schema["fields"]]
    assert schema["type"] == "record"
    assert len(names) == len(set(names))


def test_flow_uses_the_current_schema_files():
    embedded = {json.loads(props["Schema Text"])["name"]: props["Schema Text"]
                for props in [c["properties"] for c in TOP["controllerServices"]]
                + [p["properties"] for _, p in PROCESSORS]
                if (props.get("Schema Text") or "").startswith("{")}
    assert set(embedded) == {"district", "district_raw", "district_source"}
    for name, text in embedded.items():
        assert json.loads(text) == json.loads(build_flow.schema(name)), f"re-run build_flow.py for {name}"


def test_flow_has_no_sensitive_values():
    assert PARAMETERS["db.password"]["sensitive"] is True
    assert not PARAMETERS["db.password"].get("value")
    pool = next(s for s in TOP["controllerServices"] if s["name"] == "Warehouse")
    assert pool["properties"].get("Password") in (None, "#{db.password}")


def test_every_parameter_is_defined_and_used():
    used = set(re.findall(r"#\{([\w.]+)\}", FLOW_TEXT))
    # NiFi may leave the sensitive reference out of an export.
    assert used | {"db.password"} == set(PARAMETERS)
    assert set(deploy_flow.OPTIONAL) <= set(PARAMETERS)


def test_failures_are_never_discarded():
    """Only the last step, whose evidence is already on disk, may drop a failure."""
    harmless = {"success", "Original", "unmatched"}
    dropping = {p["name"] for _, p in PROCESSORS if set(p["autoTerminatedRelationships"]) - harmless}
    assert dropping == {"Mark run failed"}


def test_remote_calls_retry_with_backoff():
    kinds = ("InvokeHTTP", "PutSQL", "PutDatabaseRecord")
    remote = [p for _, p in PROCESSORS if p["type"].endswith(kinds)]
    assert len(remote) == 8
    for p in remote:
        assert p["retriedRelationships"], p["name"]
        assert p["retryCount"] == 5
        assert p["backoffMechanism"] == "PENALIZE_FLOWFILE"


def test_connections_have_back_pressure():
    for connection in TOP["connections"] + STAGE["connections"]:
        assert connection["backPressureObjectThreshold"] == 100
        assert connection["backPressureDataSizeThreshold"] == "256 MB"


def test_staging_group_releases_a_run_only_when_complete():
    assert STAGE["flowFileConcurrency"] == "SINGLE_FLOWFILE_PER_NODE"
    assert STAGE["flowFileOutboundPolicy"] == "BATCH_OUTPUT"


def test_daily_schedule_is_2am():
    daily = next(p for _, p in PROCESSORS if p["type"].endswith("GenerateFlowFile"))
    assert (daily["schedulingStrategy"], daily["schedulingPeriod"]) == ("CRON_DRIVEN", "0 0 2 * * ?")


def test_compose_pins_images_and_binds_to_localhost():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    dockerfile = (ROOT / "nifi/Dockerfile").read_text(encoding="utf-8")
    images = re.findall(r"^\s*image:\s*(\S+)", compose, re.M) + re.findall(r"^FROM\s+(\S+)", dockerfile, re.M)
    assert len(images) == 3
    assert all(re.search(r":\d+\.\d+", image) for image in images), images
    ports = re.findall(r'^\s+- "([^"]*:\$?\{?[\w:-]+\}?)"$', compose, re.M)
    assert len(ports) == 3
    assert all(port.startswith("127.0.0.1:") for port in ports), ports


def test_env_example_has_no_real_secrets():
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    secrets = re.findall(r"^(\w*(?:PASSWORD|KEY))=(.*)$", text, re.M)
    assert len(secrets) == 3
    assert all(value == "change-me" for _, value in secrets)


def test_sample_is_clean():
    rows = read_csv("districts_sample.csv")
    keys = {(r["Date"], r["State"], r["District"]) for r in rows}
    assert len(rows) == len(keys) == 48
    for row in rows:
        datetime.date.fromisoformat(row["Date"])
        assert row["State"] and row["District"]
        assert all(int(row[c]) >= 0 for c in ("Confirmed", "Recovered", "Deceased", "Other"))
        assert row["Tested"] == "" or int(row["Tested"]) >= 0


def test_bad_records_are_all_invented():
    assert {r["State"] for r in read_csv("districts_bad_records.csv")} == {"Testland"}


def test_deploy_waits_until_the_trigger_answers():
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(10)
        answered = []

        def serve():
            server.accept()[0].close()  # Dropped, as when the port is open but NiFi is not ready.
            connection, _ = server.accept()
            with connection:
                connection.recv(4096)
                answered.append(True)
                connection.sendall(b"HTTP/1.1 404 Missing\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        deploy_flow.wait_for_trigger(server.getsockname()[1], wait_seconds=10)
        thread.join(timeout=10)
    assert answered == [True]


def test_deploy_fails_if_the_trigger_never_answers():
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
    with pytest.raises(SystemExit, match="did not answer"):
        deploy_flow.wait_for_trigger(port, wait_seconds=0)
