"""Serial loopback smoke benchmark. Run after building the release binary."""
import http.client
import json
import os
from pathlib import Path
import runpy
import statistics
import tempfile
import time

os.environ.setdefault("LIMEBASE_BIN", "target/release/limebase")
helpers = runpy.run_path(str(Path(__file__).with_name("test-ha.py")))
Lab = helpers["Lab"]
wait = helpers["wait"]


def sample(lab, mode, node, query, replica=False):
    """One connection, 20 warmups and 200 measured HTTP pipeline requests."""
    client = http.client.HTTPConnection("127.0.0.1", lab.ports[node], timeout=15)
    path = "/sql/shop" + ("-replica" if replica else "") + "/v1/pipeline"
    body = json.dumps({"requests": [
        {"type": "execute", "stmt": {"sql": query}}, {"type": "close"}
    ]})
    headers = {
        "Authorization": "Bearer " + lab.env["LIMEBASE_AUTH_TOKEN"],
        "Content-Type": "application/json",
    }
    times = []
    try:
        for i in range(220):
            start = time.perf_counter()
            client.request("POST", path, body, headers)
            response = client.getresponse()
            raw = response.read()
            duration = (time.perf_counter() - start) * 1000
            assert response.status == 200 and json.loads(raw)["results"][0]["type"] == "ok", raw
            if i >= 20:
                times.append(duration)
    finally:
        client.close()
    print(mode, query, "replica" if replica else "primary", "p50/p99 ms",
          round(statistics.median(times), 3), round(sorted(times)[197], 3), flush=True)


def run(mode, lab):
    if mode == "local":
        lab.start(1, lab.root / "local")
        wait(lambda: lab.sql(1, "SELECT 1"))
    else:
        for i in range(1, lab.voters + 1):
            lab.start(i)
        wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY,data BLOB)")
    sample(lab, mode, 1, "INSERT INTO jobs(data) VALUES (randomblob(256))")
    if mode != "local":
        lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    sample(lab, mode, 1, "SELECT id FROM jobs WHERE id=48")
    if mode == "raft":
        wait(lambda: lab.count(3, 220, True))
        sample(lab, mode, 3, "SELECT id FROM jobs WHERE id=48", True)


if __name__ == "__main__":
    for mode in ("local", "pitr", "raft"):
        with tempfile.TemporaryDirectory() as tmp:
            lab = Lab(tmp, 3 if mode == "raft" else 1)
            try:
                run(mode, lab)
            finally:
                for node in list(lab.nodes):
                    lab.kill(node)
