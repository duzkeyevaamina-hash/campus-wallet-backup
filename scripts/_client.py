"""Tiny HTTP client + helpers shared by the experiment scripts.

Standard library only, so every script runs on the host (Windows/macOS/Linux,
any Python 3.9+) without `pip install`. One keep-alive connection per thread.
"""
from __future__ import annotations

import datetime as _dt
import http.client
import json
import os
import pathlib
import subprocess
import threading
import time
import urllib.parse
import uuid

API_URL = os.getenv("API_URL", "http://127.0.0.1:8000")
REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
RESULTS_DIR = REPO_ROOT / "evidence"


def _dotenv(name: str) -> str | None:
    """Read one value from the repo's .env (so scripts on the host need no exported variables)."""
    path = REPO_ROOT / ".env"
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.strip().startswith(f"{name}="):
            return line.split("=", 1)[1].strip().strip('"').strip("'")
    return None


ADMIN_TOKEN = os.getenv("ADMIN_TOKEN") or _dotenv("ADMIN_TOKEN") or ""
RUN_ID = os.getenv("RUN_ID") or _dotenv("RUN_ID") or ""


class Api:
    def __init__(self, base: str = API_URL, timeout: float = 30.0):
        parsed = urllib.parse.urlparse(base)
        self.host, self.port = parsed.hostname, parsed.port or 80
        self.timeout = timeout
        self._local = threading.local()

    def _conn(self) -> http.client.HTTPConnection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
            self._local.conn = conn
        return conn

    def _drop(self) -> None:
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
        self._local.conn = None

    def request(self, method: str, path: str, body=None, headers: dict | None = None,
                raw_body: bytes | None = None) -> tuple[int, object, dict]:
        """Returns (status, parsed JSON or text, headers). status 0 = no HTTP answer at all."""
        hdrs = dict(headers or {})
        if method in ("POST", "DELETE", "PUT") and ADMIN_TOKEN:
            hdrs.setdefault("X-Admin-Token", ADMIN_TOKEN)
        data = raw_body
        if body is not None:
            data = json.dumps(body).encode()
            hdrs["Content-Type"] = "application/json"
        for attempt in (1, 2):  # one reconnect if the keep-alive socket was closed by the server
            try:
                conn = self._conn()
                conn.request(method, path, body=data, headers=hdrs)
                resp = conn.getresponse()
                payload = resp.read()
                ctype = resp.getheader("Content-Type", "")
                parsed = json.loads(payload) if "json" in ctype and payload else payload.decode("utf-8", "replace")
                return resp.status, parsed, {k.lower(): v for k, v in resp.getheaders()}
            except (ConnectionError, http.client.HTTPException, OSError) as exc:
                self._drop()
                if attempt == 2 or isinstance(exc, TimeoutError):
                    return 0, {"error": "no_response", "detail": repr(exc)}, {}
        return 0, {}, {}

    def get(self, path: str):
        return self.request("GET", path)

    def post(self, path: str, body=None, key: str | None = None):
        return self.request("POST", path, body=body if body is not None else {},
                            headers={"Idempotency-Key": key} if key else None)

    def delete(self, path: str):
        return self.request("DELETE", path)

    def upload(self, path: str, filename: str, content: bytes, content_type: str = "text/plain"):
        boundary = "----campus" + uuid.uuid4().hex
        body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"{filename}\"\r\n"
                f"Content-Type: {content_type}\r\n\r\n").encode() + content + f"\r\n--{boundary}--\r\n".encode()
        return self.request("POST", path, raw_body=body,
                            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"})


def new_key(prefix: str = "k") -> str:
    return f"{prefix}-{uuid.uuid4().hex}"


def ensure(cond: bool, message: str) -> None:
    if not cond:
        raise SystemExit(f"FAILED: {message}")


def wait_healthy(api: Api, timeout: float = 300) -> float:
    start = time.time()
    while time.time() - start < timeout:
        status, body, _ = api.get("/health")
        if status == 200 and isinstance(body, dict) and body.get("database", True) and body.get("status") == "ok":
            return time.time() - start
        time.sleep(2)
    raise SystemExit(f"API not healthy after {timeout}s - is the stack running? (docker compose ps)")


def make_funded_accounts(api: Api, n: int, kzt_each: str, prefix: str) -> list[str]:
    """n accounts, each with initial_balance kzt_each (e.g. "100000.00"), paid from the treasury."""
    ids = []
    for i in range(n):
        status, acc, _ = api.post("/accounts", {"owner_name": f"{prefix}-{i}", "initial_balance": kzt_each})
        ensure(status == 201, f"create account: {status} {acc}")
        ids.append(acc["id"])
    return ids


def wait_until_quiet(api: Api, timeout: float = 180) -> float:
    """Wait until every receipt is generated and no backup job is pending/running."""
    start = time.time()
    while time.time() - start < timeout:
        _, rec, _ = api.get("/wallet/reconcile")
        jobs = rec.get("backup_jobs", {}) if isinstance(rec, dict) else {}
        if (isinstance(rec, dict) and not rec.get("receipts", {}).get("pending_generation")
                and not jobs.get("pending") and not jobs.get("running")):
            return round(time.time() - start, 1)
        time.sleep(2)
    return round(time.time() - start, 1)


def compose(*args: str, check: bool = True, capture: bool = True, timeout: float | None = None
            ) -> subprocess.CompletedProcess:
    """Run `docker compose ...` in the repo root."""
    try:
        proc = subprocess.run(["docker", "compose", *args], cwd=REPO_ROOT, text=True, timeout=timeout,
                              capture_output=capture, encoding="utf-8", errors="replace")
    except subprocess.TimeoutExpired:
        if check:
            raise SystemExit(f"docker compose {' '.join(args)} timed out after {timeout}s")
        return subprocess.CompletedProcess(args, 124, "", f"timed out after {timeout}s")
    if check and proc.returncode != 0:
        raise SystemExit(f"docker compose {' '.join(args)} failed:\n{proc.stdout}\n{proc.stderr}")
    return proc


def stamp() -> str:
    return _dt.datetime.now().strftime("%Y%m%d-%H%M%S")


def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def save_json(name: str, data) -> pathlib.Path:
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / name
    path.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    return path


def save_text(name: str, text: str) -> pathlib.Path:
    RESULTS_DIR.mkdir(exist_ok=True)
    path = RESULTS_DIR / name
    path.write_text(text, encoding="utf-8")
    return path


def percentile(sorted_values: list[float], p: float) -> float:
    if not sorted_values:
        return float("nan")
    k = max(0, min(len(sorted_values) - 1, round(p / 100 * (len(sorted_values) - 1))))
    return sorted_values[k]


def kzt(tiyn: int) -> str:
    return f"{tiyn / 100:,.2f} KZT"


def service_of_worker(worker_id: str) -> str:
    """WORKER_ID worker-1 runs in the Compose service backup-worker-1."""
    return f"backup-{worker_id}"


YB_NODES = ("yb1", "yb2", "yb3")


def container_id(service: str) -> str:
    return compose("ps", "-a", "-q", service, check=False).stdout.strip()


def cluster_up(timeout: float = 420) -> float:
    """Start the whole stack on EXISTING volumes without the depends_on deadlock.

    `docker compose up -d` starts yb2 only after yb1 is healthy. On a fresh cluster that is fine
    (yb1 is the only master at first). But a cluster that already has three masters needs a Raft
    majority (2 of 3) before yb1 can serve SQL, so yb1 never becomes healthy alone and compose waits
    for ever. So: create the containers, start all three nodes TOGETHER with plain `docker start`
    (ignores depends_on), wait until all three are healthy, then let compose start the rest.
    Returns the seconds it took."""
    t0 = time.time()
    compose("up", "-d", "--no-start")                      # create containers + network, start nothing
    ids = [container_id(n) for n in YB_NODES]
    if not all(ids):
        raise SystemExit(f"yb containers not found: {dict(zip(YB_NODES, ids))}")
    subprocess.run(["docker", "start", *ids], check=True, capture_output=True, text=True, timeout=120)
    print("  started yb1, yb2, yb3 together; waiting until all three are healthy ...")
    while True:
        states = []
        for cid in ids:
            r = subprocess.run(["docker", "inspect", "-f", "{{.State.Health.Status}}", cid],
                               capture_output=True, text=True, timeout=30)
            states.append(r.stdout.strip())
        if all(s == "healthy" for s in states):
            break
        if time.time() - t0 > timeout:
            raise SystemExit(f"yb nodes not healthy after {timeout}s: {dict(zip(YB_NODES, states))}")
        time.sleep(3)
    print(f"  all three nodes healthy after {time.time() - t0:.1f} s; starting the rest ...")
    compose("up", "-d", capture=False)
    return round(time.time() - t0, 1)
