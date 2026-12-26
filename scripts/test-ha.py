"""Exercise actual voter processes with fresh keys, loopback ports and private disks."""
import argparse
import asyncio
import base64
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import tempfile
import time
import uuid

binary = str(Path(os.environ.get("LIMEBASE_BIN", "target/debug/limebase")).resolve())


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait(check, seconds=20):
    end = time.monotonic() + seconds
    last = None
    while time.monotonic() < end:
        try:
            last = check()
            if last:
                return last
        except (OSError, http.client.HTTPException, AssertionError) as error:
            last = error
        time.sleep(0.1)
    raise AssertionError(f"timed out, last result {last!r}")


class Lab:
    def __init__(self, root, voters, rustfs=False):
        self.root = Path(root)
        self.archive = str(self.root / "archive")
        self.env = dict(os.environ, TOKIO_WORKER_THREADS="3", RUST_BACKTRACE="1")
        for var in ["LIMEBASE_AUTH_TOKEN", "LIMEBASE_RAFT_TOKEN", "LIMEBASE_ENCRYPTION_KEY"]:
            self.env[var] = base64.b64encode(os.urandom(32)).decode()
        self.ports = {}
        for i in range(1, voters + 2):
            while (number := port()) in self.ports.values():
                pass
            self.ports[i] = number
        self.voters = voters
        self.voter_ports = self.ports
        self.nodes = {}
        self.cluster = str(uuid.uuid4())
        self.source = ["--archive-dir", self.archive]
        self.storage = self.source
        if rustfs:
            if not self.env.get("LIMEBASE_STORAGE_ENDPOINT", "").startswith("http://127.0.0.1:"):
                raise RuntimeError("the test requires the loopback RustFS fixture")
            self.source = ["--storage-prefix", "quorum-" + self.cluster]
            self.storage = ["--bucket", *self.source]

    def start(self, i, restored=None, extra=()):
        args = [binary, "--listen", f"127.0.0.1:{self.ports[i]}"]
        if restored:
            args += ["--dir", str(restored)]
        else:
            args += ["--dir", str(self.root / str(i)), *self.storage]
            if self.voters == 1:
                args += ["--pitr"]
            else:
                args += ["--cluster-id", self.cluster, "--node-id", str(i)]
                for j in range(1, 4):
                    args += ["--voter", f"http://127.0.0.1:{self.voter_ports[j]}"]
        self.nodes[i] = subprocess.Popen([*args, *extra], env=self.env, cwd=self.root)

    def kill(self, i):
        proc = self.nodes.pop(i)
        proc.kill()
        proc.wait(10)

    def call(self, i, path, data=None, method=None, expected=200):
        conn = http.client.HTTPConnection("127.0.0.1", self.ports[i], timeout=120)
        try:
            headers = {"Authorization": "Bearer " + self.env["LIMEBASE_AUTH_TOKEN"]}
            if isinstance(data, dict):
                headers["Content-Type"] = "application/json"
                data = json.dumps(data).encode()
            conn.request(method or ("POST" if data is not None else "GET"), path, data, headers)
            r = conn.getresponse()
            body = r.read()
            assert r.status == expected, (i, path, r.status, body[:512])
            if r.getheader("content-type", "").startswith("application/json"):
                body = json.loads(body)
            return body, r.getheader("x-limebase-commit-micros")
        finally:
            conn.close()

    def sql(self, i, sql, replica=False, name="shop"):
        endpoint = name + ("-replica" if replica else "")
        body, stamp = self.call(i, f"/sql/{endpoint}/v1/pipeline", {
            "requests": [{"type": "execute", "stmt": {"sql": sql}}, {"type": "close"}]})
        r = body["results"][0]
        assert r["type"] == "ok", r
        return r["response"]["result"]["rows"], stamp

    def count(self, i, n, replica=False):
        rows, _ = self.sql(i, "SELECT count(*) FROM jobs", replica)
        return int(rows[0][0]["value"]) == n

    def leader(self):
        for i in list(self.nodes):
            try:
                if self.call(i, "/cluster/v1/raft/status")[0]["ready"]:
                    return i
            except (OSError, http.client.HTTPException):
                pass

    def preferred_ready(self):
        # A leader can be ready with two votes before the third voter
        # has received the first heartbeat. The next call may use any node.
        states = [self.call(i, "/cluster/v1/raft/status")[0]
                  for i in range(1, self.voters + 1)]
        return states[0]["ready"] and all(
            st["leader"] == 1 and st["term"] == states[0]["term"] for st in states
        )

    def restore(self, stamp, accepted=True):
        dest = self.root / f"restore-{stamp}-{uuid.uuid4()}"
        cmd = [binary, "recover", *self.source, "--database", "shop",
               "--dir", str(dest), "--at", str(stamp)]
        result = subprocess.run(cmd, env=self.env, cwd=self.root, capture_output=True, timeout=180)
        if accepted:
            assert result.returncode == 0, result.stderr
            self.start(self.voters + 1, dest)
        else:
            assert result.returncode and not (dest / "sql/shop/data").exists()
            return result.stderr

    def query_journal(self, sql):
        with sqlite3.connect(self.root / "1/raft.sqlite") as conn:
            return conn.execute(sql).fetchall()

    def run(self):
        try:
            for i in range(1, self.voters + 1):
                self.start(i)
            wait(self.preferred_ready)
            assert "max_bytes" in self.call(1, "/v1/statement-cache")[0]
            print("preferred leader elected", flush=True)
            peer = self.voters
            # The shared client token must not authenticate peer traffic.
            self.call(peer, "/cluster/v1/raft/step", b"", "POST", 401)
            self.sql(peer, "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data TEXT)")
            _, stamp = self.sql(peer, "INSERT INTO jobs VALUES(1, hex(randomblob(20)))")
            assert stamp
            self.call(peer, "/sql/shop/cluster/v1/backup", b"")
            self.sql(peer, "DELETE FROM jobs")
            self.call(peer, "/sql/shop/cluster/v1/backup", b"")
            assert self.count(peer, 0)
            self.call(peer, "/kv/jobs/work", b"scheduled", "PUT", 204)
            self.call(peer, "/cluster/v1/kv/jobs/backup", b"")
            self.call(peer, "/kv/jobs-replica/work", b"forbidden", "PUT", 405)
            before = self.call(peer, "/cluster/v1/kv/jobs/diagnostics")[0]
            self.call(peer, "/kv/jobs/work", b"running", "PUT", 204)
            def drained():
                status = self.call(1, "/cluster/v1/raft/status")[0]
                return (status["voter_lag_entries"] == [0] * self.voters
                        and status["archive_lag_entries"] == 0
                        and status["journal_bytes"] > 0)
            wait(drained)
            if self.voters == 3:
                follower = self.call(2, "/cluster/v1/raft/status")[0]
                assert follower["archive_lag_entries"] is None and follower["voter_lag_entries"] is None
            print("SQL and KV writes confirmed", flush=True)
            if self.voters == 3:
                wait(lambda: self.call(2, "/kv/jobs-replica/work")[0] == b"running")
                wait(lambda: self.count(3, 0, True))
                assert self.call(1, "/cluster/v1/kv/jobs/diagnostics")[0]["archived_revision"] == before["archived_revision"]
                self.kill(1)
                live = wait(self.leader)
                assert live in [2, 3]
                print("automatic failover to", live, flush=True)
                self.sql(live, "INSERT INTO jobs VALUES(2,'after failover')")
                assert self.call(live, "/kv/jobs/work")[0] == b"running"
                self.call(live, "/kv/jobs/work", b"done", "PUT", 204)
                self.kill(5 - live)
                time.sleep(2)
                self.call(live, "/kv/jobs/work", b"minority", "PUT", 503)
                print("minority refused writes", flush=True)
                self.start(5 - live)
                wait(self.leader)
                self.start(1)
                wait(self.preferred_ready, 30)
                assert self.call(1, "/kv/jobs/work")[0] == b"done"
                assert self.count(1, 1)
                print("preferred leader caught up and resumed", flush=True)
            else:
                self.kill(1)
                self.start(1)
                wait(self.leader)
                assert self.count(1, 0)
                assert self.call(1, "/kv/jobs/work")[0] == b"running"
            self.call(1, "/sql/shop/cluster/v1/backup", b"")
            self.restore(stamp)
            wait(lambda: self.count(peer + 1, 1))
            assert self.sql(peer + 1, "SELECT id FROM jobs")[0][0][0]["value"] == "1"
            for t in ("1", "9999999999999999"):
                self.restore(t, accepted=False)
            print("SQL point before delete restored, out-of-range targets rejected", flush=True)
            self.kill(peer + 1)
            dest = self.root / "kv-copy"
            subprocess.run([binary, "recover", *self.source, "--kv", "jobs", "--dir", str(dest)],
                           env=self.env, cwd=self.root, check=True, timeout=120)
            self.start(peer + 1, dest)
            wait(lambda: self.call(peer + 1, "/kv/jobs/work")[0] == b"scheduled")
            print("KV restored just the confirmed full image", flush=True)
        finally:
            for i in list(self.nodes):
                self.kill(i)


def retention(lab):
    lab.start(1, extra=["--full-backup-interval", "1", "--prune-backups"])
    wait(lab.leader)
    lab.sql(1, "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data BLOB)")

    def images():
        return lab.query_journal(
            "SELECT name,count(*) FROM log WHERE image=1 AND final=1 AND export=1 "
            "GROUP BY name ORDER BY name"
        )

    stamps = []
    for j in range(4):
        _, stamp = lab.sql(1, f"INSERT INTO jobs VALUES({j},'test')")
        stamps.append(stamp)
        lab.call(1, "/kv/jobs/first", str(j).encode(), "PUT", 204)
        wait(lambda: len(images()) == 2 and min(c for _, c in images()) >= j + 2)
        time.sleep(0.7)
    before = images()
    time.sleep(3)
    assert images() == before, "idle database rotated"
    assert b"precedes retained history" in lab.restore(stamps[0], accepted=False)
    lab.restore(list(archive_markers(lab))[-1]["point"]["micros"])
    wait(lambda: lab.count(2, 4))
    print("Expired point rejected, recent point restored, idle stores skipped", flush=True)


def concurrent_writes(lab):
    for i in (1, 2, 3):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(2, "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data BLOB)")

    lab.call(1, "/sql/shop/cluster/v1/backup", b"")

    def put(i):
        return int(lab.sql(1 + i % 3, f"INSERT INTO jobs VALUES({i},'value')")[1])

    with ThreadPoolExecutor(max_workers=6) as pool:
        stamps = list(pool.map(put, range(36)))
    lab.call(2, "/sql/shop/cluster/v1/backup", b"")
    points = [m["point"]["micros"] for m in archive_markers(lab)]
    times = sorted(set(stamps))
    for target in times[::max(1, len(times) // 4)]:
        lab.restore(target)
        point = max(t for t in points if t <= target)
        expected = {i for i, stamp in enumerate(stamps) if stamp <= point}
        wait(lambda: lab.count(4, len(expected)))
        rows, _ = lab.sql(4, "SELECT id FROM jobs")
        assert {int(row[0]["value"]) for row in rows} == expected
        lab.kill(4)
    print("Restored exact concurrent commit sets at published boundaries", flush=True)


def restart(lab):
    for i in (2, 3, 1):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(2, "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data BLOB)")
    for j in range(145):
        lab.sql(2, f"INSERT INTO jobs VALUES({j},randomblob(40))")
        if j in (12, 72):
            lab.call(2, "/kv/jobs/first", str(j).encode(), "PUT", 204)
    lab.call(2, "/sql/shop/cluster/v1/backup", b"")
    for j in range(91):
        lab.call(2, "/kv/jobs/first", str(j).encode(), "PUT", 204)
        if j in (0, 40, 90):
            lab.call(2, "/cluster/v1/kv/jobs/backup", b"")
    assert lab.query_journal("SELECT floor FROM state")[0][0] > 100
    wait(lambda: lab.count(2, 145, True))
    lab.kill(3)
    for j in range(145, 161):
        lab.sql(1, f"INSERT INTO jobs VALUES({j},'offline')")
    lab.kill(2)
    lab.kill(1)
    lab.start(3)
    lab.start(2)
    live = wait(lab.leader)
    assert lab.count(live, 161)
    assert lab.call(live, "/kv/jobs/first")[0] == b"90"
    wait(lambda: lab.count(3, 161, True))
    lab.start(1)
    wait(lab.preferred_ready)
    assert lab.count(1, 161)
    print("Restarted compacted disks including a stale voter", flush=True)

    def status(i):
        return lab.call(i, "/cluster/v1/raft/status")[0]

    os.kill(lab.nodes[1].pid, signal.SIGSTOP)
    new = wait(lambda: next((i for i in (2, 3) if status(i)["ready"]), None))
    lab.sql(new, "INSERT INTO jobs VALUES (162,'new leader')")
    os.kill(lab.nodes[1].pid, signal.SIGCONT)
    wait(lambda: all(status(i)["leader"] == 1 for i in (1, 2, 3)) and status(1)["ready"])
    assert lab.count(1, 162)
    print("Paused old leader caught up before handoff", flush=True)


def minority(lab):
    """Crash between local proposal persistence and majority replication."""
    for i in (1, 2, 3):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    wait(lambda: lab.count(3, 0, True))
    # The exporter can hold a second log for its private view. Only the
    # serving log can advance while we hold the journal writer lock.
    sizes = {f: f.stat().st_size for f in (lab.root / "1/working").rglob("main.db-log")}
    assert sizes
    journal = lab.root / "1/raft.sqlite"
    with ThreadPoolExecutor(max_workers=1) as pool, sqlite3.connect(journal) as conn:
        # Keep the Raft writer waiting once Turso has synced the private
        # commit. Stop both peers after ReadIndex and before the first send.
        conn.execute("BEGIN IMMEDIATE")
        old = conn.execute("SELECT max(i) FROM log").fetchone()[0]
        write = pool.submit(lab.sql, 1, "INSERT INTO jobs VALUES(1,'private')")
        try:
            wait(lambda: any(f.exists() and f.stat().st_size > n for f, n in sizes.items()), 3)
            for i in (2, 3):
                os.kill(lab.nodes[i].pid, signal.SIGSTOP)
            conn.commit()
            wait(lambda: lab.query_journal("SELECT max(i) FROM log")[0][0] > old, 3)
            lab.kill(1)
        finally:
            conn.rollback()
            for i in (2, 3):
                os.kill(lab.nodes[i].pid, signal.SIGCONT)
        assert write.exception(timeout=5) is not None
    live = wait(lab.leader)
    assert lab.count(live, 0)
    _, stamp = lab.sql(live, "INSERT INTO jobs VALUES(2,'majority')")
    lab.start(1)
    wait(lab.preferred_ready)
    assert lab.sql(1, "SELECT id FROM jobs")[0] == [[{"type": "integer", "value": "2"}]]
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    lab.restore(stamp)
    wait(lambda: lab.count(4, 1))
    assert lab.sql(4, "SELECT id FROM jobs")[0][0][0]["value"] == "2"
    print("Uncommitted minority write excluded after restart and PITR", flush=True)


def point_fields(header):
    cursor = iter(header[4:])
    fields = []
    for _ in range(6):
        value = 0
        for shift in range(0, 64, 7):
            byte = next(cursor)
            value |= (byte & 127) << shift
            if byte < 128:
                break
        else:
            raise ValueError("invalid unsigned varint")
        fields.append(value)
    return fields


def archive_markers(lab):
    path = Path(lab.archive) / "sql/shop/archive/v1/through"
    for file in sorted(path.glob("[0-9]*")):
        data = file.read_bytes()
        length = int.from_bytes(data[:2], "little")
        header = data[34:2 + length]
        if header.startswith(b"LBP3"):
            seq, base, index, micros, size, image_len = point_fields(header)
            yield {"sequence": seq, "checkpoint": base, "size": size,
                   "point": {"index": index, "micros": micros, "delta": {"len": image_len}}}
        else:
            yield json.loads(header)


def batched_pitr(lab):
    lab.start(1)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs (id INTEGER PRIMARY KEY)")
    lab.sql(1, "CREATE TABLE jobs (id INTEGER PRIMARY KEY)", name="other")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    # Keep the exporter offline until both interleaved streams are complete.
    # A target within this window must round down to the previous point.
    archive = Path(lab.archive)
    saved = archive.with_name("paused")
    archive.rename(saved)
    archive.touch()
    try:
        for j in range(50):
            _, stamp = lab.sql(1, f"INSERT INTO jobs VALUES({j})")
            if j == 24:
                middle = stamp
            lab.sql(1, f"INSERT INTO jobs VALUES({j})", name="other")
    finally:
        archive.unlink()
        saved.rename(archive)
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    markers = list(archive_markers(lab))
    assert all(m.get("after") is None for m in markers)
    assert markers[-1]["point"]["micros"] == int(stamp)
    assert markers[-1]["point"]["delta"]
    assert markers[-1]["size"] < 16384
    assert not list((archive / "sql/shop/archive/v1/data").glob("%020d-*" % markers[-1]["sequence"]))
    for t, count in [(middle, 0), (stamp, 50)]:
        lab.restore(t)
        wait(lambda: lab.count(2, count))
        lab.kill(2)
    other = lab.call(1, "/sql/other/cluster/v1/diagnostics")[0]
    assert other["archived_revision"] == other["applied_revision"]
    # A damaged inline payload is never treated as a valid recovery point.
    f = archive / "sql/shop/archive/v1/through" / ("%020d" % markers[-1]["sequence"])
    body = f.read_bytes()
    f.write_bytes(body[:-1] + bytes([body[-1] ^ 1]))
    _, after = lab.sql(1, "DELETE FROM jobs")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    assert b"digest" in lab.restore(after, accepted=False)
    assert body[34:38] == b"LBP3" and int.from_bytes(body[:2], "little") < 384
    # Modify the signed Raft index while leaving the payload intact.
    modified = bytearray(body)
    modified[34 + 4 + 2] ^= 1
    f.write_bytes(modified)
    assert b"signature" in lab.restore(int(after) - 1, accepted=False)
    f.write_bytes(body)
    print("Interleaved interval recovery, rounding and inline tamper rejection passed", flush=True)


def warm_publisher(lab):
    """A warm exporter must still authenticate the remote history before writing."""
    lab.start(1)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)")
    backup = "/sql/shop/cluster/v1/backup"
    lab.call(1, backup, b"")
    root = Path(lab.archive) / "sql/shop"
    loose = root / "archive/v1/through"
    for i in (1, 2):
        latest = max(loose.glob("[0-9]*"))
        path = root / "storage-owner" if i == 1 else latest
        original = path.read_bytes()
        bad = bytearray(original)
        bad[4] ^= 1
        with ThreadPoolExecutor(1) as pool:
            path.write_bytes(bad)
            try:
                _, stamp = lab.sql(1, f"INSERT INTO jobs VALUES({i})")
                pending = pool.submit(lab.call, 1, backup, b"")
                # A manual flush wakes the exporter, followed by a timed retry.
                time.sleep(1.3)
                assert not pending.done()
                assert max(loose.glob("[0-9]*")) == latest
            finally:
                path.write_bytes(original)
            pending.result(timeout=15)
        lab.restore(stamp)
        wait(lambda: lab.count(2, i))
        lab.kill(2)
    print("Warm exporter refused a corrupt owner and predecessor and resumed", flush=True)


def compacted_pitr(lab):
    """Restore through two closed bundles, their boundary and an open tail."""
    for i in (1, 2, 3):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    archive = Path(lab.archive) / "sql/shop/archive/v1"
    loose = archive / "through"
    first = archive / "intervals" / f"{1:020d}"
    stamps = {}
    for i in range(1, 133):
        value = "randomblob(300000)" if i == 5 else "randomblob(32)"
        _, stamp = lab.sql(1, f"INSERT INTO jobs VALUES({i},{value})")
        lab.call(1, "/sql/shop/cluster/v1/backup", b"")
        stamps[i] = int(stamp)
        if i == 10:
            old = loose / f"{5:020d}"
            saved = old.read_bytes()
    wait(lambda: first.exists() and not (loose / f"{128:020d}").exists(), 30)
    assert not old.exists()
    # Even a late PUT after collection cannot shadow the archived point.
    old.write_bytes(saved[:-1] + bytes([saved[-1] ^ 1]))
    lab.kill(1)
    leader = wait(lab.leader)
    lab.sql(leader, "DELETE FROM jobs")
    lab.call(leader, "/sql/shop/cluster/v1/backup", b"")
    for count in (4, 10, 62, 63, 64, 126, 127, 128, 132):
        lab.restore(stamps[count] + 1)
        wait(lambda: lab.count(4, count))
        size = lab.sql(4, "SELECT sum(length(data)) FROM jobs")[0][0][0]["value"]
        assert int(size) == count*32 + (300000-32 if count >= 5 else 0)
        lab.kill(4)
    raw = first.read_bytes()
    first.write_bytes(raw[:-1])
    try:
        assert b"bundle signature" in lab.restore(stamps[40], accepted=False)
    finally:
        first.write_bytes(raw)
    lab.restore(stamps[40])
    wait(lambda: lab.count(4, 40))
    print("Bundled timeline verified across leader loss, external data and corruption", flush=True)


def incremental(lab):
    lab.env["LIMEBASE_MAX_VALUE_BYTES"] = "20000000"
    lab.env["LIMEBASE_STATEMENT_TIMEOUT"] = "120"
    lab.start(1)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data BLOB)")
    for j in range(4):
        _, first = lab.sql(1, f"INSERT INTO jobs VALUES({j},randomblob(4500000))")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    first = list(archive_markers(lab))[-1]["point"]["micros"]
    lab.sql(1, "INSERT INTO jobs VALUES(4, randomblob(500000))")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    lab.kill(1)
    lab.start(1)
    wait(lab.preferred_ready)
    # Reuse the same pages. The large, unchanged prefix must not be sent again.
    for _ in range(36):
        lab.sql(1, "UPDATE jobs SET data=randomblob(500000) WHERE id=4")
    lab.sql(1, "DELETE FROM jobs WHERE id=4")
    _, last = lab.sql(1, "INSERT INTO jobs VALUES(5, randomblob(64))")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    history = list(archive_markers(lab))
    deltas = [m for m in history if m["point"].get("delta")]
    assert len(deltas) >= 3, len(deltas)
    assert all(m["checkpoint"] == 1 for m in history)
    assert deltas[-1]["size"] < 2_000_000, deltas[-1]["size"]
    value = "SELECT id,hex(substr(data,1,16)),length(data) FROM jobs ORDER BY id"
    actual = lab.sql(1, value)[0]
    lab.restore(last)
    wait(lambda: lab.count(2, 5))
    assert lab.sql(2, value)[0] == actual
    lab.kill(2)

    parts = Path(lab.archive) / "sql/shop/archive/v1/data"
    external = next(m for m in deltas if m["point"]["micros"] > first and m["size"] > 262144)
    part = next(parts.glob("%020d-*" % external["sequence"]))
    original = part.read_bytes()
    part.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    try:
        _, newer = lab.sql(1, "DELETE FROM jobs WHERE id=5")
        lab.call(1, "/sql/shop/cluster/v1/backup", b"")
        error = lab.restore(newer, accepted=False)
        assert b"signature" in error or b"authentication" in error or b"range" in error or b"mac" in error.lower(), error
        assert not any(f.is_file() for f in (parts.parent / "readers").rglob("*"))
        lab.restore(first)
        wait(lambda: lab.count(2, 4))
        lab.kill(2)
    finally:
        part.write_bytes(original)
    print("Compressed intervals, restart, page reuse and tamper rejection passed", flush=True)

    # A new independent image is the only event that can move the floor.
    # A restart after a local rotation must still treat the database as dirty.
    lab.kill(1)
    lab.start(1, extra=["--full-backup-interval", "1", "--prune-backups"])
    wait(lab.preferred_ready)

    def full_count():
        return sum(m["sequence"] == m["checkpoint"] for m in archive_markers(lab))

    wait(lambda: full_count() == 2, 60)
    _, recent = lab.sql(1, "INSERT INTO jobs VALUES(6, randomblob(128))")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    wait(lambda: full_count() >= 2 and any(m["point"]["micros"] > int(recent)
        and m["sequence"] == m["checkpoint"] for m in archive_markers(lab)), 60)
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    wait(lambda: not part.exists(), 90)
    lab.restore(recent)
    wait(lambda: lab.count(2, 5))
    assert lab.sql(2, "SELECT max(id) FROM jobs")[0][0][0]["value"] == "6"
    assert b"precedes retained history" in lab.restore(int(first) + 1, accepted=False)
    print("Pruning retired deltas only after two independently restorable full backups", flush=True)


def quorum_rounds(lab):
    """Concurrent successes must survive a leader kill. A minority cannot read."""
    for node in (1, 2, 3):
        lab.start(node)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, data INTEGER)")
    wait(lambda: lab.count(3, 0, True))

    def insert(i):
        return lab.sql(1, f"INSERT INTO jobs VALUES({i},{i*7})")[1]

    with ThreadPoolExecutor(max_workers=32) as pool:
        first = list(pool.map(insert, range(32)))
        assert all(first)
        writes = [pool.submit(insert, i) for i in range(32, 352)]
        wait(lambda: any(f.done() for f in writes), 10)
        lab.kill(1)
        confirmed = set(range(32))
        for i, future in enumerate(writes, 32):
            try:
                stamp = future.result(timeout=15)
            except (OSError, http.client.HTTPException):
                # A missing reply is ambiguous. Do not retry the operation.
                continue
            assert stamp
            confirmed.add(i)
    live = wait(lab.leader)
    assert live in (2, 3)

    def contents(node):
        rows, _ = lab.sql(node, "SELECT id,data FROM jobs ORDER BY id")
        values = {int(k["value"]): int(v["value"]) for k, v in rows}
        assert all(v == k*7 for k, v in values.items())
        return set(values)

    recovered = contents(live)
    assert confirmed <= recovered <= set(range(352))
    lab.sql(live, "INSERT INTO jobs VALUES(500,3500)")
    lab.start(1)
    wait(lab.preferred_ready, 40)
    assert contents(1) == recovered | {500}
    for node in (2, 3):
        os.kill(lab.nodes[node].pid, signal.SIGSTOP)
    try:
        # The leader still believes it is ready at the start of the partition.
        # A prior quorum reply cannot authorize these new primary reads.
        request = {"requests": [{"type": "execute", "stmt": {"sql": "SELECT count(*) FROM jobs"}}]}
        with ThreadPoolExecutor(max_workers=16) as pool:
            checks = [pool.submit(lab.call, 1, "/sql/shop/v1/pipeline", request,
                                  expected=503) for _ in range(16)]
            for check in checks:
                check.result(timeout=20)
    finally:
        for node in (2, 3):
            os.kill(lab.nodes[node].pid, signal.SIGCONT)
    wait(lab.preferred_ready, 40)
    assert contents(1) == recovered | {500}
    print(f"Recovered all {len(confirmed)} acknowledged writes, minority refused fresh primary reads", flush=True)


def checkpoint_churn(lab):
    """Rotate over a cold prefix, fold through several floors, restart and restore."""
    lab.env["LIMEBASE_MAX_VALUE_BYTES"] = "20000000"
    lab.env["LIMEBASE_STATEMENT_TIMEOUT"] = "120"
    for i in (1, 2, 3):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)")
    for j in range(4):
        lab.sql(1, f"INSERT INTO jobs VALUES({j}, randomblob(4500000))")
    lab.sql(1, "INSERT INTO jobs VALUES(4, randomblob(524288))")
    backup = "/sql/shop/cluster/v1/backup"
    lab.call(1, backup, b"")
    first = list(archive_markers(lab))[-1]["point"]["micros"]
    query = "SELECT id,hex(substr(data,1,32)),hex(substr(data,-32)),length(data) FROM jobs ORDER BY id"
    original = lab.sql(1, query)[0]
    for _ in range(34):
        lab.sql(1, "UPDATE jobs SET data=randomblob(524288) WHERE id=4")
    # Wait for the next operation to get past the writer's checkpoint gate.
    expected = lab.sql(1, query)[0]
    assert expected[:4] == original[:4] and expected[4] != original[4]
    index, raw = lab.query_journal(
        "SELECT i,meta FROM log WHERE name='/sql/shop' AND final=1 AND image=1 ORDER BY i DESC LIMIT 1"
    )[0]
    cp = json.loads(raw)["checkpoint"]
    assert cp["parent"] and 0 < cp["changed"] < cp["pages"] // 4, cp
    lab.call(1, backup, b"")
    last = list(archive_markers(lab))[-1]["point"]["micros"]
    for j in range(150):
        lab.sql(1, f"INSERT INTO jobs VALUES({100+j},randomblob(8))")
        if j % 32 == 0:
            lab.call(1, backup, b"")
    wait(lambda: lab.query_journal("SELECT floor FROM state")[0][0] >= index)
    wait(lambda: lab.count(3, 155, True))
    for i in (1, 2, 3):
        lab.kill(i)
    for i in (2, 3):
        lab.start(i)
    live = wait(lab.leader)
    assert lab.count(live, 155)
    assert lab.sql(live, query)[0][:5] == expected
    lab.start(1)
    wait(lab.preferred_ready, 45)
    lab.sql(1, "DELETE FROM jobs WHERE id>=100")
    assert lab.sql(1, query)[0] == expected
    for stamp, rows in [(first, original), (last, expected)]:
        lab.restore(stamp)
        wait(lambda: lab.count(4, 5))
        assert lab.sql(4, query)[0] == rows
        lab.kill(4)
    print(f"Checkpoint replicated {cp['changed']}/{cp['pages']} pages, survived trim, restart and PITR", flush=True)


def failed_local_commit(lab):
    """The leader must fence itself if its sync fails after sending entries."""
    lab.storage = []
    for node in (1, 2, 3):
        lab.start(node)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)")
    assert lab.sql(1, "INSERT INTO jobs VALUES(1)")[1]
    wait(lambda: lab.count(3, 1, True))
    journal = lab.root / "1/raft.sqlite"
    # The bundled SQLite enables foreign keys by default. A deferred
    # constraint fails COMMIT after the sender has queued the append.
    with sqlite3.connect(journal) as db:
        db.executescript("""
            CREATE TABLE test_parent(id INTEGER PRIMARY KEY);
            CREATE TABLE test_child(id INTEGER REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TRIGGER reject_commit AFTER INSERT ON log WHEN new.name='/sql/shop'
              BEGIN INSERT INTO test_child VALUES(new.i); END;
        """)
        before = db.execute("SELECT max(i) FROM log").fetchone()
    body, stamp = lab.call(1, "/sql/shop/v1/pipeline", {"requests": [
        {"type": "execute", "stmt": {"sql": "INSERT INTO jobs VALUES(2)"}}, {"type": "close"}]})
    assert stamp is None and body["results"][0]["error"]["code"] == "COMMIT_OUTCOME_UNKNOWN"
    assert not lab.call(1, "/cluster/v1/raft/status")[0]["ready"]
    with sqlite3.connect(journal) as db:
        assert db.execute("SELECT max(i) FROM log").fetchone() == before
        db.execute("DROP TRIGGER reject_commit")
    lab.kill(1)
    live = wait(lab.leader)
    assert lab.sql(live, "INSERT INTO jobs VALUES(3)")[1]
    query = "SELECT id FROM jobs ORDER BY id"
    rows, _ = lab.sql(live, query)
    # Both outcomes are legal for the interrupted request. Voters must agree.
    assert [int(row[0]["value"]) for row in rows] in ([1, 3], [1, 2, 3])
    lab.start(1)
    wait(lab.preferred_ready, 30)
    assert lab.sql(1, query)[0] == rows
    print("Failed journal commit fenced the leader and recovery converged", flush=True)


def slow_append(lab):
    """Block both outbound large appends for longer than an election."""
    lab.env["LIMEBASE_MAX_VALUE_BYTES"] = "20000000"
    lab.env["LIMEBASE_STATEMENT_TIMEOUT"] = "90"
    lab.voter_ports = {}

    async def exercise():
        armed = False
        paused = set()
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def pipe(reader, writer, node=None):
            try:
                while data := await reader.read(65536):
                    if armed and node in (2, 3) and len(data) > 4096:
                        paused.add(node)
                        if len(paused) == 2:
                            blocked.set()
                        await release.wait()
                    writer.write(data)
                    await writer.drain()
            except OSError:
                pass
            finally:
                writer.close()

        async def relay(reader, writer, node):
            try:
                upstream, target = await asyncio.open_connection("127.0.0.1", lab.ports[node])
                await asyncio.gather(pipe(reader, target, node), pipe(upstream, writer))
            except OSError:
                writer.close()

        def term():
            return lab.call(1, "/cluster/v1/raft/status")[0]["term"]

        servers = []
        try:
            for i in (1, 2, 3):
                server = await asyncio.start_server(
                    lambda r, w, node=i: relay(r, w, node), "127.0.0.1", 0)
                servers.append(server)
                lab.voter_ports[i] = server.sockets[0].getsockname()[1]
            for i in (1, 2, 3):
                lab.start(i)
            await asyncio.to_thread(wait, lab.preferred_ready)
            await asyncio.to_thread(lab.sql, 1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY,data BLOB)")
            await asyncio.to_thread(lab.sql, 1, "INSERT INTO jobs VALUES(1,randomblob(16))")
            await asyncio.to_thread(wait, lambda: lab.count(3, 1, True))
            initial = await asyncio.to_thread(term)
            armed = True
            write = asyncio.create_task(asyncio.to_thread(
                lab.sql, 1, "INSERT INTO jobs VALUES(2,randomblob(5000000))"))
            try:
                await asyncio.wait_for(blocked.wait(), 10)
                await asyncio.sleep(2)
                assert not write.done(), "write completed without replicating the entry"
                assert await asyncio.to_thread(lab.preferred_ready)
                assert await asyncio.to_thread(term) == initial
            finally:
                release.set()
                _, stamp = await write
            assert stamp and await asyncio.to_thread(term) == initial
            lab.kill(1)
            live = await asyncio.to_thread(wait, lab.leader)
            rows, _ = await asyncio.to_thread(lab.sql, live, "SELECT length(data) FROM jobs ORDER BY id")
            assert [int(row[0]["value"]) for row in rows] == [16, 5000000]
            print("Heartbeats survived stalled appends and acknowledged data survived failover", flush=True)
        finally:
            for server in servers:
                server.close()
            for node in list(lab.nodes):
                lab.kill(node)
            for server in servers:
                await server.wait_closed()

    asyncio.run(exercise())


def large_transaction(lab):
    """One SQL transaction spanning multiple entries must remain atomic through recovery."""
    lab.env["LIMEBASE_MAX_VALUE_BYTES"] = "10000000"
    lab.env["LIMEBASE_STATEMENT_TIMEOUT"] = "180"
    for voter in (1, 2, 3):
        lab.start(voter)
    wait(lab.preferred_ready)
    lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY, data BLOB)")
    _, seed = lab.sql(1, "INSERT INTO jobs VALUES(1,randomblob(200))")
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    values = ",".join(["(randomblob(7050000))"] * 5)
    _, stamp = lab.sql(1, "INSERT INTO jobs(data) VALUES" + values)
    assert seed and stamp

    def contents(node, replica=False):
        return lab.sql(node, "SELECT id, length(data), hex(substr(data,1,36)), "
                       "hex(substr(data,-36)) FROM jobs ORDER BY id", replica)[0]

    rows = contents(1)
    assert len(rows) == 6 and all(int(row[1]["value"]) == 7050000 for row in rows[1:])
    wait(lambda: contents(3, True) == rows, 90)
    lab.kill(1)
    live = wait(lab.leader, 60)
    assert contents(live) == rows
    lab.call(live, "/sql/shop/cluster/v1/backup", b"")
    assert lab.sql(live, "INSERT INTO jobs VALUES(100,NULL)")[1]
    lab.start(1)
    wait(lab.preferred_ready, 60)
    after = contents(1)
    assert len(after) == 7 and after[:6] == rows
    lab.call(1, "/sql/shop/cluster/v1/backup", b"")
    for point, expected in [(seed, rows[:1]), (stamp, rows)]:
        lab.restore(point)
        wait(lambda: contents(4) == expected, 90)
        lab.kill(4)
    print("35.25 MB transaction survived election, handback and both PITR checks", flush=True)

    # Commit the prefix through Raft, then fail the final insert
    # before the journal can dispatch it. The durable prefix is not a row.
    journal = lab.root / "1/raft.sqlite"
    with sqlite3.connect(journal) as db:
        db.execute("""CREATE TRIGGER reject_final BEFORE INSERT ON log
            WHEN new.name='/sql/shop' AND new.image=0 AND new.part>0 AND new.final=1
            BEGIN SELECT RAISE(ABORT, 'injected final part failure'); END""")
        before = db.execute("SELECT max(i) FROM log").fetchone()[0]
    body, failed = lab.call(1, "/sql/shop/v1/pipeline", {"requests": [
        {"type": "execute", "stmt": {"sql": "INSERT INTO jobs(data) VALUES" + values}},
        {"type": "close"}]})
    assert failed is None and body["results"][0]["error"]["code"] == "COMMIT_OUTCOME_UNKNOWN"
    with sqlite3.connect(journal) as db:
        prefix = db.execute("SELECT part,final FROM log WHERE i>? AND name='/sql/shop' "
                            "AND image=0 ORDER BY i", (before,)).fetchall()
        assert prefix == [(i, 0) for i in range(8)], prefix
        db.execute("DROP TRIGGER reject_final")
    lab.kill(1)
    live = wait(lab.leader, 60)
    assert contents(live) == after
    _, final = lab.sql(live, "INSERT INTO jobs VALUES(200,NULL)")
    assert final
    lab.call(live, "/sql/shop/cluster/v1/backup", b"")
    lab.restore(final)
    recovered = contents(live)
    assert len(recovered) == 8 and recovered[:7] == after
    wait(lambda: contents(4) == recovered, 90)
    lab.kill(4)
    lab.start(1)
    wait(lab.preferred_ready, 60)
    assert contents(1) == recovered
    print("Incomplete transaction stayed invisible after election, restore and handback", flush=True)


def multipart(lab):
    lab.env["LIMEBASE_MAX_VALUE_BYTES"] = "20000000"
    lab.env["LIMEBASE_STATEMENT_TIMEOUT"] = "120"
    for i in (1, 2, 3):
        lab.start(i)
    wait(lab.preferred_ready)
    lab.sql(2, "CREATE TABLE jobs(id INTEGER PRIMARY KEY,data BLOB)")
    lab.call(2, "/sql/shop/cluster/v1/backup", b"")
    archive = Path(lab.archive)
    parked = archive.with_name("parked")
    archive.rename(parked)
    archive.touch()
    try:
        for j in range(6):
            lab.sql(3, f"INSERT INTO jobs VALUES ({j},randomblob(100))")
        wait(lambda: lab.count(2, 6, True))
        time.sleep(0.5)
        lab.kill(1)
        live = wait(lab.leader)
        assert lab.count(live, 6)
        lab.sql(live, "INSERT INTO jobs VALUES(6,randomblob(100))")
    finally:
        archive.unlink()
        parked.rename(archive)
    lab.call(live, "/sql/shop/cluster/v1/backup", b"")
    info = lab.call(live, "/sql/shop/cluster/v1/diagnostics")[0]
    assert info["archived_revision"] == info["applied_revision"], info
    print("Recovered from archive outage across leader loss", flush=True)
    lab.start(1)
    wait(lab.preferred_ready)
    for j in range(7, 11):
        start = time.monotonic()
        _, stamp = lab.sql(1, f"INSERT INTO jobs VALUES({j},randomblob(5000000))")
        print("5 MB insert acknowledged in %.3f s" % (time.monotonic() - start), flush=True)
        wait(lambda: lab.count(3, j + 1, True))
    wait(lambda: lab.query_journal(
        "SELECT max(part) FROM log WHERE image=1 AND final=1")[0][0] >= 4, 120)
    print("Final checkpoint completed %.3f s after last insert started" %
          (time.monotonic() - start), flush=True)
    lab.call(2, "/sql/shop/cluster/v1/backup", b"")
    stamp = list(archive_markers(lab))[-1]["point"]["micros"]
    lab.kill(1)
    live = wait(lab.leader)
    assert lab.count(live, 11)
    lab.restore(stamp)
    wait(lambda: lab.count(4, 11))
    assert lab.sql(4, "SELECT sum(length(data)) FROM jobs")[0][0][0]["value"] == "20000700"
    lab.kill(4)
    _, later = lab.sql(live, "DELETE FROM jobs WHERE id=10")
    lab.call(live, "/sql/shop/cluster/v1/backup", b"")
    lab.restore(later)
    wait(lambda: lab.count(4, 10))
    assert any(m["point"].get("delta") for m in archive_markers(lab))
    print("Multi-part snapshot, failover and restore passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stress", action="store_true", help="Include larger fault-injection cases")
    parser.add_argument("--rustfs", action="store_true", help="Use the local RustFS fixture for failover and recovery")
    args = parser.parse_args()
    scenarios = [(1, Lab.run), (3, Lab.run), (3, concurrent_writes), (1, batched_pitr), (1, warm_publisher), (1, retention)]
    if args.rustfs:
        scenarios = [(3, Lab.run)]
    elif args.stress:
        scenarios.extend([
            (3, minority), (3, quorum_rounds), (3, failed_local_commit), (3, slow_append),
            (3, checkpoint_churn), (3, restart), (3, compacted_pitr), (3, multipart),
            (3, large_transaction), (1, incremental),
        ])
    for count, test in scenarios:
        with tempfile.TemporaryDirectory() as directory:
            lab = Lab(directory, count, args.rustfs)
            try:
                test(lab)
            finally:
                for i in list(lab.nodes):
                    lab.kill(i)
