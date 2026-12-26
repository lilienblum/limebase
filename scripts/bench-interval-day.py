"""Compare SQL backup volume and recovery for a reproducible day of tenant traffic.

Run via bun e2e/bench/interval-day.ts. Default skips idle time. --realtime runs
the same schedule on a wall clock with the normal timers active. --dense runs
one hot update per second for 23h 40m, then observes the daily full boundary.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import runpy
import signal
import shutil
import sqlite3
import subprocess
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ha = runpy.run_path("scripts/test-ha.py")
tool = os.environ.get("LITESTREAM_BIN", "litestream")
clock = time.monotonic
query = "SELECT id,state,hex(data) FROM jobs ORDER BY id"


def metrics(inventory=False):
    url = os.environ["METRICS"] + ("/objects" if inventory else "/stats")
    with urllib.request.urlopen(url, timeout=300) as response:
        result = json.load(response)
    objects = result.pop("objects")
    if inventory:
        for name in ("lb", "lt"):
            keys = {k: v for k, v in objects.items() if k.startswith("lt/") == (name == "lt")}
            totals = {}
            for key, size in keys.items():
                group = key.split("/")[1] if name == "lt" else key.split("/")[-2]
                pair = totals.setdefault(group, [0, 0])
                pair[0] += size
                pair[1] += 1
            result[name].update(bytes=sum(keys.values()), objects=len(keys), groups=totals)
    return result


def emit(event, **values):
    print(json.dumps(dict(event=event, **values)), flush=True)


def digest(rows):
    return hashlib.sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()


def schedule():
    # 8 parked hours, 16 hours processing one batch/minute, with 3 extra
    # batches on quarter hours. Jobs are claimed one interval after enqueue.
    for minute in range(16 * 60):
        yield minute * 60
        if minute % 15 == 0:
            for offset in (2, 4, 6):
                yield minute * 60 + offset


def run(root, args):
    lab = ha["Lab"](root, 1, True)
    source = root / "sqlite.db"
    cfg = root / "lt.yml"
    sock = root / "lt.sock"
    bucket = os.environ["LIMEBASE_STORAGE_BUCKET"]
    assert bucket == "limebase-integration"
    cfg.write_text(f"""socket:
  enabled: true
  path: {sock}
l0-retention: 24h
dbs:
  - path: {source}
    replica:
      type: s3
      bucket: {bucket}
      path: lt
      region: us-east-1
      endpoint: {os.environ['LT_ENDPOINT']}
      force-path-style: true
      access-key-id: ${{LIMEBASE_STORAGE_ACCESS_KEY_ID}}
      secret-access-key: ${{LIMEBASE_STORAGE_SECRET_ACCESS_KEY}}
""")
    con = sqlite3.connect(source, isolation_level=None)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA wal_autocheckpoint=0")
    rng = random.Random(20260401)
    latencies = []

    def write(sql):
        con.execute(sql)
        before = clock()
        _, stamp = lab.sql(1, sql)
        latencies.append(clock() - before)
        return int(stamp)

    def flush():
        future = executor.submit(lab.call, 1, "/sql/shop/cluster/v1/backup", b"")
        subprocess.run([tool, "sync", "-wait", "-socket", str(sock), str(source)],
                       stdout=subprocess.DEVNULL, timeout=60, check=True)
        future.result()

    def recover(name, expected, stamp=None):
        target = root / name
        before = metrics()
        start = clock()
        if name.startswith("lt"):
            subprocess.run([tool, "restore", "-config", str(cfg), "-o", str(target), str(source)],
                           check=True, timeout=1800, stdout=subprocess.DEVNULL)
            seconds = clock() - start
            with sqlite3.connect(target) as restored:
                actual = digest(restored.execute(query).fetchall())
                assert restored.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        else:
            cmd = [ha["binary"], "recover", *lab.source, "--database", "shop", "--dir", str(target)]
            if stamp:
                cmd += ["--at", str(stamp)]
            subprocess.run(cmd, env=lab.env, check=True, timeout=1800, stdout=subprocess.DEVNULL)
            seconds = clock() - start
            lab.start(2, target)
            rows = ha["wait"](lambda: lab.sql(2, query)[0], 30)
            actual = digest([(int(row[0]["value"]), row[1]["value"], row[2]["value"]) for row in rows])
            lab.kill(2)
        assert expected == actual, (expected, actual)
        which = name[:2]
        after = metrics()[which]
        changes = {k: v - before[which].get(k, 0) for k, v in after.items()}
        emit("restore", case=name, elapsed_s=seconds, requests=changes, sha256=actual)

    def blob(n):
        return "x'" + rng.randbytes(n).hex() + "'"

    lt = subprocess.Popen([tool, "replicate", "-config", str(cfg), "-log-level", "warn"],
                          stdout=subprocess.DEVNULL)
    try:
        lab.start(1, extra=["--full-backup-interval", "86400"])
        ha["wait"](lab.leader)
        ha["wait"](sock.exists)
        with ThreadPoolExecutor(1) as executor:
            write("CREATE TABLE jobs(id INTEGER PRIMARY KEY, state TEXT, data BLOB)")
            if args.hot:
                write(f"INSERT INTO jobs VALUES(0,'customer',{blob(args.hot_bytes)})")
            for n in range(0 if args.hot else 4):
                write("INSERT INTO jobs VALUES " + ",".join(
                    f"({i},'customer',{blob(256)})" for i in range(n*256, (n+1)*256)))
            flush()
            emit("seed", mode="realtime" if args.realtime else "accelerated",
                 workload="dense" if args.dense else "hot" if args.hot else "mixed", unix_start=time.time(),
                 hot_updates=args.hot_updates if args.hot else None,
                 hot_bytes=args.hot_bytes if args.hot else None,
                 binary_sha256=hashlib.sha256(Path(ha["binary"]).read_bytes()).hexdigest(),
                 stats=metrics(True))
            latencies.clear()
            started = clock()
            saved = {}
            events = range(85200) if args.dense else list(schedule())[:args.batches]
            per_hour = 3600 if args.dense else 72
            samples = (len(events)//4, len(events)//2, len(events)-1)
            for i, second in enumerate(events):
                assert lt.poll() is None
                if args.realtime:
                    time.sleep(max(0, started + second - clock()))
                if args.hot:
                    for _ in range(args.hot_updates):
                        stamp = write(f"UPDATE jobs SET data={blob(args.hot_bytes)} WHERE id=0")
                else:
                    # Hot status, scattered customer update and a rolling queue.
                    write(f"UPDATE jobs SET data={blob(64)} WHERE id=0")
                    write(f"UPDATE jobs SET data={blob(256)} WHERE id={rng.randrange(1, 1024)}")
                    if i >= 2:
                        write(f"DELETE FROM jobs WHERE id={10000+i-2}")
                    if i >= 1:
                        write(f"UPDATE jobs SET state='running' WHERE id={10000+i-1}")
                    stamp = write(f"INSERT INTO jobs VALUES({10000+i},'queued',{blob(512)})")
                # Accelerated replay has no idle gaps, so force both clients
                # to flush at the same logical boundaries. Use their normal
                # timers on the wall clock except at the three test points.
                if not args.realtime or i in samples:
                    flush()
                if i in samples:
                    saved[i] = stamp, digest(con.execute(query).fetchall())
                if args.dense and i % 600 == 0 and shutil.disk_usage(root).free < (1 << 30):
                    raise RuntimeError("stopping dense run before exhausting scratch space")
                if (i+1) % per_hour == 0:
                    emit("hour", batches=i+1, wall_s=clock()-started, stats=metrics(True))
            if args.realtime:
                for hour in range(24 if args.dense else 17, 24):
                    time.sleep(max(0, started + hour * 3600 - clock()))
                    assert lt.poll() is None and lab.nodes[1].poll() is None
                    emit("parked", hour=hour, wall_s=clock()-started, stats=metrics(True))
                # Capture the long chain before and after the scheduled daily full.
                if not args.dense:
                    time.sleep(max(0, started + 86400 - 120 - clock()))
                emit("before_rotation", wall_s=clock()-started, stats=metrics(True))
                expected = digest(con.execute(query).fetchall())
                for i in range(args.restores):
                    recover("lb-before-" + str(i), expected)
                    recover("lt-before-" + str(i), expected)
                emit("after_probes", wall_s=clock()-started, stats=metrics())
                time.sleep(max(0, started + 86405 - clock()))
                assert lt.poll() is None and lab.nodes[1].poll() is None
                flush()
            # Wait for the background queue to catch up, including final deletes.
            until = clock() + 150
            while True:
                stat = metrics(True)
                lb = stat["lb"]
                if args.legacy or (lb["groups"]["through"][1] <= 64
                        and lb.get("bundles", 0)*64 + lb["groups"]["through"][1] == lb["points"]):
                    break
                if clock() >= until:
                    raise RuntimeError(stat)
                time.sleep(1)
            latencies.sort()
            emit("archive", batches=len(events), writes=len(latencies), wall_s=clock()-started,
                 p50_ms=latencies[len(latencies)//2]*1000, p99_ms=latencies[int(.99*len(latencies))]*1000,
                 stats=stat)
            latest = digest(con.execute(query).fetchall())
            for i in range(args.restores):
                recover("lb-latest-" + str(i), latest)
                recover("lt-latest-" + str(i), latest)
            for i, (stamp, expected) in saved.items():
                recover("lb-at-" + str(i), expected, stamp)
            emit("verified")
    finally:
        for i in list(lab.nodes):
            lab.kill(i)
        if lt.poll() is None:
            lt.send_signal(signal.SIGTERM)
            try:
                lt.wait(20)
            except subprocess.TimeoutExpired:
                lt.kill()
                lt.wait()
        con.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--realtime", action="store_true")
    parser.add_argument("--dense", action="store_true", help="Run the full wall-clock day at one overwrite per second with a final restore window")
    parser.add_argument("--hot", action="store_true", help="Overwrite a single row instead of replaying mixed SQL")
    parser.add_argument("--hot-updates", type=int, default=1, help="Autocommits per hot-row batch")
    parser.add_argument("--hot-bytes", type=int, default=256, help="Random bytes per hot-row update")
    parser.add_argument("--legacy", action="store_true", help="Skip waiting for bundles on a pre-compaction binary")
    parser.add_argument("--batches", type=int, default=1152)
    parser.add_argument("--restores", type=int, default=3)
    options = parser.parse_args()
    if options.dense:
        options.hot = options.realtime = True
    if options.hot_updates < 1 or options.hot_bytes < 1:
        parser.error("hot-row sizes and update counts must be positive")
    if not options.hot and (options.hot_updates != 1 or options.hot_bytes != 256):
        parser.error("use --hot with hot-row options")
    if not 1 <= options.batches <= 1152 or options.restores < 1:
        parser.error("supply 1 to 1152 batches and at least one restore")
    with tempfile.TemporaryDirectory() as path:
        run(Path(path), options)
