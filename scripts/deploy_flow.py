"""Import the flow into NiFi, apply settings from .env and start it.

Run it again after editing .env to apply new settings. An existing flow is kept
unless --replace is given.
"""

import argparse
import http.client
import time
import urllib.error
import urllib.request

from nifi_client import DEFAULT_URL, ROOT, NiFi, load_settings, require

NAME = "districts-pipeline"
FLOW_FILE = ROOT / "nifi" / "flows" / "districts_pipeline.json"

# NiFi parameter: .env setting that overrides its default
OPTIONAL = {
    "source.mode": "SOURCE_MODE",
    "source.url": "SOURCE_URL",
    "source.file": "SOURCE_FILE",
    "run.date": "RUN_DATE",
    "trigger.port": "TRIGGER_PORT",
    "dead.letter.dir": "DEAD_LETTER_DIR",
    "db.url": "DB_URL",
    "db.driver": "DB_DRIVER",
}


def remove(nifi, group):
    """Delete the group and its parameter context. Refuses if data is still queued."""
    group_id = group["id"]
    queued = nifi.get(f"/flow/process-groups/{group_id}/status")[
        "processGroupStatus"]["aggregateSnapshot"]["flowFilesQueued"]
    if queued:
        raise SystemExit(f"{queued} FlowFile(s) are still queued. Let them finish, then retry.")
    nifi.set_running(group_id, "STOPPED")
    time.sleep(3)
    nifi.set_services(group_id, "DISABLED")
    version = nifi.get(f"/process-groups/{group_id}")["revision"]["version"]
    nifi.request("DELETE", f"/process-groups/{group_id}?version={version}&clientId={nifi.client_id}")
    context = nifi.find_context(NAME)
    if context:
        version = context["revision"]["version"]
        nifi.request("DELETE",
                     f"/parameter-contexts/{context['id']}?version={version}&clientId={nifi.client_id}")


def wait_for_trigger(port, wait_seconds=60):
    """Wait until the manual trigger answers. NiFi reports it as running before its port is open."""
    deadline = time.monotonic() + wait_seconds
    while True:
        try:
            # A GET outside /runs never starts a run. The listener answers it with a 404.
            urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5).close()
            return
        except urllib.error.HTTPError:
            return
        except (OSError, http.client.HTTPException) as error:
            if time.monotonic() > deadline:
                raise SystemExit(f"Trigger port {port} did not answer in {wait_seconds}s: {error}") from None
            time.sleep(0.5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--replace", action="store_true", help="delete the deployed flow and import it again")
    args = parser.parse_args()

    settings = load_settings()
    nifi = NiFi(settings.get("NIFI_URL", DEFAULT_URL))
    nifi.login(require(settings, "NIFI_USERNAME"), require(settings, "NIFI_PASSWORD"))

    group = nifi.find_group(NAME)
    if group and args.replace:
        remove(nifi, group)
        group = None
    if group:
        print("Flow already deployed; updating its settings.")
    else:
        group = nifi.upload_group(NAME, FLOW_FILE)
        print("Flow imported.")
    group_id = group["id"]

    values = {name: settings[env] for name, env in OPTIONAL.items() if settings.get(env)}
    if "db.url" not in values and settings.get("POSTGRES_DB"):
        values["db.url"] = f"jdbc:postgresql://postgres:5432/{settings['POSTGRES_DB']}"
    values["db.user"] = require(settings, "POSTGRES_USER")
    values["db.password"] = require(settings, "POSTGRES_PASSWORD")
    nifi.set_parameters(NAME, values, sensitive={"db.password"})

    nifi.set_services(group_id, "ENABLED")
    deadline = time.monotonic() + 30
    while (invalid := nifi.invalid_components(group_id)) and time.monotonic() < deadline:
        time.sleep(1)
    if invalid:
        raise SystemExit(f"Invalid processors: {invalid}")
    nifi.set_running(group_id, "RUNNING")
    wait_for_trigger(settings.get("TRIGGER_PORT") or "8081")
    print("Flow is running.")


if __name__ == "__main__":
    main()
