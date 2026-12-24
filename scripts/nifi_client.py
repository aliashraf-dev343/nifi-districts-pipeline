"""Small NiFi REST client. Standard library only, so there is nothing to install."""

import json
import os
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Not localhost: Windows tries IPv6 first, which adds about 2 seconds per call.
DEFAULT_URL = "https://127.0.0.1:8443"


def load_settings():
    """Read .env, letting real environment variables win."""
    settings = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                settings[key.strip()] = value.strip().strip("'\"")
    settings.update(os.environ)
    return settings


def require(settings, key):
    value = settings.get(key, "")
    if not value or value.startswith("change-me"):
        raise SystemExit(f"{key} is not set. Copy .env.example to .env and fill it in.")
    return value


class NiFi:
    def __init__(self, base_url):
        self.api = base_url.rstrip("/") + "/nifi-api"
        self.token = None
        self.client_id = str(uuid.uuid4())
        self.context = ssl.create_default_context()
        host = urllib.parse.urlparse(base_url).hostname
        if host in ("localhost", "127.0.0.1"):
            # NiFi generates a self-signed certificate on first start. Skipping
            # verification is limited to this machine.
            self.context.check_hostname = False
            self.context.verify_mode = ssl.CERT_NONE

    def request(self, method, path, body=None, headers=None, raw=None):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        headers = dict(headers or {})
        if body is not None:
            headers["Content-Type"] = "application/json"
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        req = urllib.request.Request(self.api + path, data=data, method=method, headers=headers)
        try:
            with urllib.request.urlopen(req, context=self.context, timeout=60) as response:
                text = response.read().decode()
        except urllib.error.HTTPError as error:
            detail = error.read().decode(errors="replace")[:1000]
            raise RuntimeError(f"{method} {path} -> HTTP {error.code}: {detail}") from None
        try:
            return json.loads(text)
        except ValueError:
            return text

    def get(self, path):
        return self.request("GET", path)

    def post(self, path, body):
        return self.request("POST", path, body)

    def put(self, path, body):
        return self.request("PUT", path, body)

    def login(self, username, password, wait_seconds=300):
        """Log in, waiting for NiFi to finish starting."""
        form = urllib.parse.urlencode({"username": username, "password": password}).encode()
        headers = {"Content-Type": "application/x-www-form-urlencoded"}
        deadline = time.monotonic() + wait_seconds
        while True:
            try:
                self.token = self.request("POST", "/access/token", raw=form, headers=headers)
                return
            except (RuntimeError, OSError) as error:
                if "HTTP 400" in str(error) or "HTTP 401" in str(error):
                    raise SystemExit("NiFi rejected the username or password.") from None
                if time.monotonic() > deadline:
                    raise SystemExit(f"NiFi was not ready after {wait_seconds}s: {error}") from None
                time.sleep(3)

    def revision(self, version=0):
        return {"clientId": self.client_id, "version": version}

    def root_id(self):
        return self.get("/flow/process-groups/root")["processGroupFlow"]["id"]

    def find_group(self, name):
        flow = self.get("/flow/process-groups/root")["processGroupFlow"]["flow"]
        return next((g for g in flow["processGroups"] if g["component"]["name"] == name), None)

    def upload_group(self, name, path):
        """Import a flow definition file as a new process group on the root canvas."""
        boundary = uuid.uuid4().hex
        fields = {"groupName": name, "positionX": "0", "positionY": "0",
                  "clientId": self.client_id, "disconnectedNodeAcknowledged": "false"}
        parts = [f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'
                 for k, v in fields.items()]
        parts.append(f'--{boundary}\r\nContent-Disposition: form-data; name="file"; '
                     f'filename="{path.name}"\r\nContent-Type: application/json\r\n\r\n')
        raw = "".join(parts).encode() + path.read_bytes() + f"\r\n--{boundary}--\r\n".encode()
        return self.request("POST", f"/process-groups/{self.root_id()}/process-groups/upload", raw=raw,
                            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})

    def find_context(self, name):
        contexts = self.get("/flow/parameter-contexts")["parameterContexts"]
        return next((c for c in contexts if c["component"]["name"] == name), None)

    def set_parameters(self, name, values, sensitive=()):
        """Update parameters. NiFi restarts the components that use them."""
        context = self.get(f"/parameter-contexts/{self.find_context(name)['id']}")
        body = {
            "id": context["id"],
            "revision": context["revision"],
            "component": {"id": context["id"], "name": name, "parameters": [
                {"parameter": {"name": key, "value": value, "sensitive": key in sensitive}}
                for key, value in values.items()]},
        }
        base = f"/parameter-contexts/{context['id']}/update-requests"
        update = self.post(base, body)["request"]
        deadline = time.monotonic() + 120
        while not update["complete"]:
            if time.monotonic() > deadline:
                raise SystemExit("Timed out while updating parameters.")
            time.sleep(0.5)
            update = self.get(f"{base}/{update['requestId']}")["request"]
        self.request("DELETE", f"{base}/{update['requestId']}")
        if update.get("failureReason"):
            raise SystemExit(f"Parameter update failed: {update['failureReason']}")

    def set_services(self, group_id, state):
        self.put(f"/flow/process-groups/{group_id}/controller-services", {"id": group_id, "state": state})
        deadline = time.monotonic() + 60
        while True:
            services = self.get(f"/flow/process-groups/{group_id}/controller-services")["controllerServices"]
            waiting = [s["component"] for s in services if s["component"]["state"] != state]
            if not waiting:
                return
            if time.monotonic() > deadline:
                detail = [(s["name"], s["state"], s.get("validationErrors")) for s in waiting]
                raise SystemExit(f"Controller services did not become {state}: {detail}")
            time.sleep(1)

    def set_running(self, group_id, state):
        self.put(f"/flow/process-groups/{group_id}", {"id": group_id, "state": state})

    def invalid_components(self, group_id):
        """List (name, errors) for every invalid processor, including child groups."""
        flow = self.get(f"/flow/process-groups/{group_id}")["processGroupFlow"]["flow"]
        found = [(p["component"]["name"], p["component"].get("validationErrors"))
                 for p in flow["processors"] if p["component"]["validationStatus"] == "INVALID"]
        for child in flow["processGroups"]:
            found += self.invalid_components(child["id"])
        return found
