"""Run with `python3 e2e/bench/stream-memory.py` on macOS or Linux.

Two release endpoints retain the same 100 mounted, prewarmed databases. A gate
controls successful replica subscriptions while each node's ordinary SQL and
backup workers continue running. The system ps reports RSS in KiB. The test
executable's allocator counts live and peak requested Rust allocation bytes.
"""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket
from statistics import median
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.request import Request, urlopen


COUNT = 100
ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "target/release/examples/stream_memory"


def request(url, payload=None, token=None, method=None):
    headers = {"content-type": "application/json"}
    if token:
        headers["authorization"] = "Bearer " + token
    body = json.dumps(payload).encode() if payload is not None else None
    with urlopen(Request(url, body, headers, method=method), timeout=3) as response:
        data = response.read()
        return json.loads(data) if data else None


def eventually(check):
    deadline = time.monotonic() + 45
    while not check():
        if time.monotonic() >= deadline:
            raise TimeoutError("profile phase did not settle")
        time.sleep(0.25)


def sql(base, index, statement, read_only=False):
    endpoint = "replica/v1/pipeline" if read_only else "v1/pipeline"
    result = request(
        f"{base}/databases/t{index}/{endpoint}",
        {"requests": [{"type": "execute", "stmt": {"sql": statement}}]},
        "bench-client",
    )
    response = result["results"][0]
    if response["type"] != "ok":
        raise RuntimeError(response)
    return response["response"]["result"]


def revision(base, index, key):
    url = f"{base}/databases/t{index}/cluster/v1/status?brief=true"
    return request(url, token="bench-peers").get(key)


def sample(stage, endpoints):
    samples = {role: [] for role in endpoints}
    for _ in range(9):
        for role, (process, url) in endpoints.items():
            metrics = request(url + "/measure")
            rss_kib = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(process.pid)], text=True
            )
            metrics["rss"] = int(rss_kib.strip()) * 1024
            samples[role].append(metrics)
        time.sleep(0.13)
    for role, rows in samples.items():
        result = {key: int(median(row[key] for row in rows)) for key in rows[0]}
        result["peak"] = max(row["peak"] for row in rows)
        for key in ("live", "rss"):
            values = [row[key] for row in rows]
            result[key + "_range"] = [min(values), max(values)]
        print(json.dumps({"stage": stage, "role": role, **result}), flush=True)


def run(directory):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        address = "http://127.0.0.1:" + str(reservation.getsockname()[1])
    endpoints = {}

    def start(role):
        with (directory / (role + ".log")).open("w") as log:
            process = subprocess.Popen(
                [BINARY, role, directory, address, str(COUNT)],
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
            )
        url = process.stdout.readline().strip()
        endpoints[role] = (process, url)
        if not url.startswith("http://127.0.0.1:"):
            raise RuntimeError((directory / (role + ".log")).read_text()[-2000:])
        return url

    def reset_peaks():
        for _, url in endpoints.values():
            request(url + "/reset-peak", method="POST")

    try:
        (directory / "archive").mkdir()
        writer = start("writer")
        with ThreadPoolExecutor(max_workers=4) as pool:
            def all_databases(action):
                return list(pool.map(action, range(COUNT)))

            def all_at(url, key, value):
                return all(n == value for n in all_databases(lambda i: revision(url, i, key)))

            eventually(lambda: all_at(writer, "write_ready", True))
            all_databases(lambda i: sql(writer, i, "CREATE TABLE entries(id INTEGER PRIMARY KEY, body BLOB)"))
            eventually(lambda: all_at(writer, "archived_revision", 1))
            follower = start("replica")
            eventually(lambda: all_at(follower, "applied_revision", 1))

            for count in (0, 1, COUNT):
                reset_peaks()
                request(f"{writer}/permit/{count}", method="POST")
                eventually(lambda: request(writer + "/measure")["streams"] == count)
                time.sleep(1)
                sample(f"idle_{count}", endpoints)

            reset_peaks()
            all_databases(lambda i: sql(writer, i, "INSERT INTO entries VALUES(1, randomblob(4096))"))
            eventually(lambda: all_at(follower, "applied_revision", 2))
            sample("after_100_writes_4KiB", endpoints)

            reset_peaks()
            sql(writer, 0, "INSERT INTO entries VALUES(2, randomblob(2097152))")
            eventually(lambda: revision(follower, 0, "applied_revision") == 3)
            sample("after_one_2MiB_write", endpoints)
            metrics = request(writer + "/measure")
            assert metrics["subscriptions"] == COUNT and metrics["h2_connections"] == 1, metrics
            replay = sql(follower, 0, "SELECT length(body) FROM entries WHERE id=2", read_only=True)
            assert replay["rows"][0][0]["value"] == "2097152"
    finally:
        for process, _ in reversed(list(endpoints.values())):
            process.kill()
            process.wait()


if __name__ == "__main__":
    subprocess.run(
        [
            "cargo", "build", "--locked", "--release", "-p", "limebase-server",
            "--example", "stream_memory", "--target-dir", ROOT / "target",
        ],
        cwd=ROOT,
        check=True,
    )
    with TemporaryDirectory(prefix="limebase-stream-memory-") as root:
        run(Path(root))
