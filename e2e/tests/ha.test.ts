import { test } from "bun:test";
import assert from "node:assert/strict";
import {
  readFileSync,
  readdirSync,
  writeFileSync,
  renameSync,
  mkdirSync,
} from "node:fs";
import { join } from "node:path";
import { buildTestServer } from "../helpers/fixtures";
import { execute } from "../helpers/cluster-scenarios";
import { withRustFS } from "../helpers/rustfs-container";
import { bucketResponse } from "../helpers/storage-gateway";
import { backupPath, raftFixture, until } from "../helpers/ha";
import {
  archiveRoot,
  flipped,
  key,
  markers,
  outage,
  retentionFlags,
} from "../helpers/ha-archive";

buildTestServer();
const table = "CREATE TABLE jobs (id INTEGER PRIMARY KEY, data TEXT)";

test("one seed bootstraps voters and readers, then the surviving pair can restart without it", async () => {
  await using lab = await raftFixture(3, { noArchive: true });
  await lab.start(1, ["--init-voter"]);
  const seed = ["--join", lab.peers[0]];
  assert.equal((await lab.status(1)).ready, false);
  await assert.rejects(
    lab.reader(5, seed, crypto.randomUUID()),
    /discover cluster/,
  );
  await assert.rejects(lab.start(2, seed), /missing member journal/);
  await lab.start(2, [...seed, "--init-voter"]);
  await lab.start(3, [...seed, "--init-voter"]);
  await lab.preferred();
  await lab.sql(1, table);
  await lab.sql(1, "INSERT INTO jobs VALUES(1,'original')");
  await lab.reader(4, seed);
  await until(async () => (await lab.count(4, true)) === 1);
  await Promise.all([1, 2, 3, 4].map((id) => lab.kill(id)));
  // A failed seed might sit behind a live gateway, or disappear mid-request.
  const gateway = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch: () => new Response(null, { status: 503 }),
  });
  const interrupted = Bun.listen({
    hostname: "127.0.0.1",
    port: 0,
    socket: {
      data(socket) {
        socket.end();
      },
    },
  });
  try {
    await lab.start(2, ["--join", gateway.url.origin, ...seed]);
    await lab.start(3, ["--join", "http://127.0.0.1:" + interrupted.port]);
  } finally {
    gateway.stop(true);
    interrupted.stop(true);
  }
  const next = await lab.leader([2, 3]);
  await lab.reader(4, seed);
  await lab.sql(next, "INSERT INTO jobs VALUES(2,'survived')");
  await until(async () => (await lab.count(4, true)) === 2);
  // The first seed is down. A follower can introduce a fresh reader.
  await lab.reader(5, [...seed, "--join", lab.peers[next === 2 ? 2 : 1]]);
  await until(async () => (await lab.count(5, true)) === 2);
  await lab.kill(4);
  const refused = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch: () => new Response(null, { status: 401 }),
  });
  try {
    await assert.rejects(
      lab.reader(4, ["--join", refused.url.origin, ...seed]),
      /discover cluster/,
    );
  } finally {
    refused.stop(true);
  }
  const cache = join(lab.root, "4", "working", "discovery");
  const corrupt = readFileSync(cache);
  corrupt[20] ^= 1;
  writeFileSync(cache, corrupt);
  await assert.rejects(lab.reader(4, seed), /invalid discovery signature/);
  await lab.reader(4, ["--join", lab.peers[next - 1]]);
  await until(async () => (await lab.count(4, true)) === 2);
}, 90_000);

test("mount pressure preserves live transactions and reopens idle stores from Raft", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await lab.boot();
  const shop = lab.peers[0] + "/sql/shop";
  await lab.sql(1, table);
  const tx = await execute(shop, "BEGIN CONCURRENT");
  assert(tx.baton);
  const write = await execute(shop, "INSERT INTO jobs VALUES (1, 'live')", {
    baton: tx.baton,
  });
  assert(write.baton);
  await lab.sql(1, table, false, "idle");
  await lab.sql(1, "INSERT INTO jobs VALUES (1, 'cold')", false, "idle");
  const scratch = join(lab.root, "1", "working");
  const initial = readdirSync(scratch);
  for (let i = 0; i < 48; ++i) {
    await lab.sql(1, "SELECT 1", false, "tenant" + i);
  }
  const remaining = readdirSync(scratch);
  assert(remaining.length <= 32);
  assert.equal(initial.filter((dir) => remaining.includes(dir)).length, 1);
  await execute(shop, "COMMIT", { baton: write.baton });
  assert.equal(await lab.count(1), 1);
  const cold = await lab.sql(1, "SELECT data FROM jobs", false, "idle");
  assert.deepEqual(cold.rows, [["cold"]]);
  await lab.sql(1, "INSERT INTO jobs VALUES (2, 'warm')", false, "idle");
}, 60_000);

test("a guarded follower recovers without a backup and can form a new majority", async () => {
  await using lab = await raftFixture(3, { noArchive: true, guarded: true });
  await lab.boot();
  await lab.sql(1, table);
  await lab.kill(3);
  const volume = join(lab.root, "3");
  const guard = join(lab.root, "guard-3", "vote");
  renameSync(volume, join(lab.root, "lost"));
  const vote = readFileSync(guard);
  writeFileSync(guard, vote.subarray(0, 17));
  await assert.rejects(lab.start(3), /incomplete voter guard/);
  await assert.rejects(lab.start(3, ["--init-voter-guard"]), /fresh guard/);
  writeFileSync(guard, vote);
  writeFileSync(join(volume, "identity"), "partial");
  await assert.rejects(lab.start(3), /partial voter disk/);
  renameSync(volume, join(lab.root, "partial"));
  mkdirSync(join(volume, "working", ".repair-aborted"), { recursive: true });
  await lab.sql(1, "INSERT INTO jobs VALUES(1,'saved')");
  await lab.request(1, "/kv/jobs/work", "saved", "PUT", 204);
  const times = (await lab.status(1)).latency;
  assert(times && times.journal_sync.count > 0 && times.replication.count > 0);
  await lab.start(3);
  await lab.preferred();
  await lab.kill(1);
  const live = await lab.leader([2, 3]);
  await lab.sql(live, "INSERT INTO jobs VALUES(2,'new')");
  const result = await lab.sql(live, "SELECT data FROM jobs ORDER BY id");
  assert.deepEqual(result.rows, [["saved"], ["new"]]);
  assert.equal(
    await (await lab.request(live, "/kv/jobs/work")).text(),
    "saved",
  );
}, 60_000);

test("a voter address cannot silently reinitialize a missing disk or take another vote", async () => {
  await using lab = await raftFixture(3, { noArchive: true });
  await lab.boot();
  await lab.kill(3);
  await assert.rejects(lab.start(3, ["--init-voter"]), /fresh member disk/);
  renameSync(join(lab.root, "3"), join(lab.root, "lost"));
  await assert.rejects(lab.start(3), /missing member journal/);
  renameSync(join(lab.root, "3"), join(lab.root, "blank"));
  await lab.kill(2);
  renameSync(join(lab.root, "2"), join(lab.root, "3"));
  await assert.rejects(lab.start(3), /member identity changed/);
}, 60_000);

test("a guarded replacement at a new URL rejoins and can form a quorum", async () => {
  await using lab = await raftFixture(3, { noArchive: true, guarded: true });
  await lab.boot();
  await lab.sql(1, table);
  await lab.sql(1, "INSERT INTO jobs VALUES(1,'saved')");
  const replacement = Bun.listen({
    hostname: "127.0.0.1",
    port: 0,
    socket: { data() {} },
  });
  lab.addresses[2] = "127.0.0.1:" + replacement.port;
  const url = "http://" + lab.addresses[2];
  const moved = ["--voter-route", lab.peers[2] + "=" + url];
  replacement.stop(true);
  await Promise.all(lab.ids.map((id) => lab.kill(id)));
  renameSync(join(lab.root, "3"), join(lab.root, "lost"));
  await lab.start(1, moved);
  await lab.start(2, moved);
  await lab.leader();
  await lab.start(3, ["--join", lab.peers[1]]);
  await lab.preferred();
  await until(async () => (await lab.count(3, true)) === 1);
  assert.equal((await lab.status(3)).address, new URL(url).href);
  await lab.kill(1);
  const leader = await lab.leader([2, 3]);
  await lab.sql(leader, "INSERT INTO jobs VALUES(2,'new')");
  assert.equal(await lab.count(leader), 2);
}, 90_000);

async function failover(voters: 1 | 3, rustfs?: NodeJS.ProcessEnv) {
  await using lab = await raftFixture(voters, { rustfs });
  await lab.boot();
  const peer = voters;
  assert("max_bytes" in (await lab.read<object>(1, "/v1/statement-cache")));
  await lab.request(peer, "/cluster/v1/raft/step", "", "POST", 401);
  await lab.sql(peer, table);
  const { stamp } = await lab.sql(
    peer,
    "INSERT INTO jobs VALUES(1,hex(randomblob(20)))",
  );
  assert(stamp > 0);
  const point = await lab.point(peer, stamp);
  await lab.sql(peer, "DELETE FROM jobs");
  await lab.flush(peer);
  assert.equal(await lab.count(peer), 0);
  const kv = "/kv/jobs/work";
  const revision = async () =>
    (
      await lab.read<{ archived_revision: number }>(
        1,
        "/cluster/v1/kv/jobs/diagnostics",
      )
    ).archived_revision;
  await lab.request(peer, kv, "scheduled", "PUT", 204);
  await lab.request(peer, "/cluster/v1/kv/jobs/backup", "");
  await lab.request(peer, "/kv/jobs-replica/work", "forbidden", "PUT", 405);
  const before = await revision();
  await lab.request(peer, kv, "running", "PUT", 204);
  await until(async () => {
    const status = await lab.status(1);
    return (
      status.archive_lag_entries === 0 &&
      status.journal_bytes > 0 &&
      status.voter_lag_entries !== null &&
      lab.peers.every(
        (url) => status.voter_lag_entries![new URL(url).href] === 0,
      )
    );
  });
  if (voters === 3) {
    const follower = await lab.status(2);
    assert.equal(follower.voter_lag_entries, null);
    assert.equal(follower.archive_lag_entries, null);
    await until(
      async () =>
        (await (await lab.request(2, "/kv/jobs-replica/work")).text()) ===
        "running",
    );
    await until(async () => (await lab.count(3, true)) === 0);
    assert.equal(await revision(), before);
    await lab.kill(1);
    const live = await lab.leader();
    assert([2, 3].includes(live));
    await lab.sql(live, "INSERT INTO jobs VALUES(2,'after failover')");
    assert.equal(await (await lab.request(live, kv)).text(), "running");
    await lab.request(live, kv, "done", "PUT", 204);
    await lab.kill(5 - live);
    await Bun.sleep(2000);
    await lab.request(live, kv, "minority", "PUT", 503);
    await lab.start(5 - live);
    await lab.leader();
    await lab.start(1);
    await lab.preferred();
    assert.equal(await (await lab.request(1, kv)).text(), "done");
    assert.equal(await lab.count(1), 1);
  } else {
    await lab.kill(1);
    await lab.boot();
    assert.equal(await lab.count(1), 0);
    assert.equal(await (await lab.request(1, kv)).text(), "running");
  }
  await lab.flush();
  await lab.restore(point);
  assert.deepEqual((await lab.sql(lab.copy, "SELECT id FROM jobs")).rows, [
    ["1"],
  ]);
  await lab.kill(lab.copy);
  for (const target of ["1", "9999999999999999"])
    await lab.recover(target, false, /./);
  await lab.restore(undefined, true);
  assert.equal(await (await lab.request(lab.copy, kv)).text(), "scheduled");
}

test(
  "one voter restarts with local writes and restores only confirmed history",
  () => failover(1),
  120_000,
);
test(
  "three voters fail over, fence the minority and hand back to the preferred voter",
  () => failover(3),
  180_000,
);
test(
  "Raft SQL recovery and full-only KV backups on RustFS",
  () => withRustFS((env) => failover(3, env)),
  240_000,
);

test("the new leader reconciles a workflow claim and fences a late worker", async () => {
  await using lab = await raftFixture(3);
  await lab.boot();
  await lab.sql(
    1,
    "CREATE TABLE jobs(id INTEGER PRIMARY KEY, token TEXT, expires INTEGER, done INTEGER)",
  );
  await lab.sql(
    1,
    "INSERT INTO jobs VALUES(1,NULL,0,0),(2,NULL,0,0),(3,NULL,0,0)",
  );
  // Deterministic lease times, independent of the election clock. One
  // dispatcher claims two jobs and hands them to separate workers.
  const claim = (token: string, now: number) =>
    `UPDATE jobs SET token='${token}',expires=${now + 10}
      WHERE id IN (SELECT id FROM jobs WHERE done=0 AND expires<=${now} ORDER BY id LIMIT 2)
      RETURNING id`;
  const owned = async (id: number, token: string) =>
    (
      await lab.sql(
        id,
        `SELECT id FROM jobs WHERE token='${token}' AND done=0 ORDER BY id`,
      )
    ).rows;
  const finish = async (id: number, job: number, token: string) =>
    (
      await lab.sql(
        id,
        `UPDATE jobs SET done=1 WHERE id=${job} AND token='${token}' AND done=0 RETURNING id`,
      )
    ).rows;
  // Discard the claim result. Reconcile by token after losing the leader.
  await lab.sql(1, claim("first", 1));
  await lab.kill(1);
  const live = await lab.leader();
  assert.deepEqual(await owned(live, "first"), [["1"], ["2"]]);
  const before = await lab.point(live);
  assert.deepEqual(await finish(live, 1, "first"), [["1"]]);
  const next = await lab.sql(live, claim("next", 11));
  assert.deepEqual(next.rows.sort(), [["2"], ["3"]]);
  assert.deepEqual(await finish(live, 2, "first"), []);
  assert.deepEqual(await finish(live, 2, "next"), [["2"]]);
  assert.deepEqual(await finish(live, 2, "next"), []);
  const after = await lab.point(live);
  await lab.restore(before);
  assert.deepEqual(await owned(lab.copy, "first"), [["1"], ["2"]]);
  await lab.kill(lab.copy);
  await lab.restore(after);
  assert.deepEqual(await owned(lab.copy, "first"), []);
  assert.deepEqual(await owned(lab.copy, "next"), [["3"]]);
  assert.deepEqual(
    (await lab.sql(lab.copy, "SELECT id FROM jobs WHERE done=1 ORDER BY id"))
      .rows,
    [["1"], ["2"]],
  );
}, 120_000);

test("concurrent commits recover exactly the rows in the preceding interval", async () => {
  await using lab = await raftFixture(3);
  await lab.boot();
  await lab.sql(2, table);
  await lab.flush();
  const stamps: number[] = [];
  await Promise.all(
    Array.from({ length: 6 }, async (_, lane) => {
      for (let i = lane; i < 36; i += 6) {
        const { stamp } = await lab.sql(
          1 + (i % 3),
          "INSERT INTO jobs VALUES(" + i + ",'value')",
        );
        assert(stamp > 0);
        stamps[i] = stamp;
      }
    }),
  );
  await lab.flush(2);
  const points = markers(lab).map((m) => m.point.micros);
  const times = [...new Set(stamps)].sort((a, b) => a - b);
  for (
    let i = 0;
    i < times.length;
    i += Math.max(1, Math.floor(times.length / 4))
  ) {
    const target = times[i];
    const point = points.findLast((t) => t <= target);
    assert(point);
    const expected = stamps.flatMap((t, j) =>
      t <= point ? [[String(j)]] : [],
    );
    await lab.restore(target);
    assert.deepEqual(
      (await lab.sql(lab.copy, "SELECT id FROM jobs ORDER BY id")).rows,
      expected,
    );
    await lab.kill(lab.copy);
  }
}, 120_000);

test("coalesced intervals round down and reject corrupt inline data and headers", async () => {
  await using lab = await raftFixture(1);
  await lab.boot();
  await lab.sql(1, table);
  await lab.sql(1, table, false, "other");
  await lab.flush();
  let middle = 0,
    last = 0;
  await outage(lab, async () => {
    for (let i = 0; i < 50; i++) {
      const sql = "INSERT INTO jobs VALUES(" + i + ",'test')";
      last = (await lab.sql(1, sql)).stamp;
      if (i === 24) middle = last;
      await lab.sql(1, sql, false, "other");
    }
  });
  await lab.flush();
  const history = markers(lab);
  assert(history.every((m) => m.after == null));
  const end = history.at(-1)!;
  assert.equal(end.point.micros, last);
  assert(end.point.delta && end.size < 16384);
  const root = archiveRoot(lab);
  assert(
    !readdirSync(join(root, "data")).some((n) =>
      n.startsWith(key(end.sequence) + "-"),
    ),
  );
  for (const [target, count] of [
    [middle, 0],
    [last, 50],
  ]) {
    await lab.restore(target);
    assert.equal(await lab.count(lab.copy), count);
    await lab.kill(lab.copy);
  }
  const other = await lab.diagnostics(1, "other");
  assert.equal(other.archived_revision, other.applied_revision);
  const file = join(root, "through", key(end.sequence));
  const body = readFileSync(file);
  assert.equal(body.toString("ascii", 34, 38), "LBP3");
  assert(body.readUInt16LE() < 384);
  writeFileSync(file, flipped(body));
  const { stamp } = await lab.sql(1, "DELETE FROM jobs");
  await lab.flush();
  await lab.recover(stamp, false, /digest/);
  writeFileSync(file, flipped(body, 40));
  await lab.recover(stamp - 1, false, /signature/);
  writeFileSync(file, body);
}, 120_000);

test("a warm exporter rejects a damaged owner or predecessor before publishing", async () => {
  await using lab = await raftFixture(1);
  await lab.boot();
  await lab.sql(1, table);
  await lab.flush();
  for (const id of [1, 2]) {
    const latest = markers(lab).at(-1)!.sequence;
    const file =
      id === 1
        ? join(lab.archive, "sql/shop/storage-owner")
        : join(archiveRoot(lab), "through", key(latest));
    const original = readFileSync(file);
    writeFileSync(file, flipped(original, 4));
    const { stamp } = await lab.sql(
      1,
      "INSERT INTO jobs VALUES(" + id + ",'job')",
    );
    const pending = lab.request(1, backupPath, "");
    try {
      assert.equal(
        await Promise.race([
          pending.then(() => true),
          Bun.sleep(1300).then(() => false),
        ]),
        false,
      );
      assert.equal(markers(lab).at(-1)!.sequence, latest);
    } finally {
      writeFileSync(file, original);
      await pending;
    }
    await lab.restore(stamp);
    assert.equal(await lab.count(lab.copy), id);
    await lab.kill(lab.copy);
  }
}, 90_000);

test("a packed Raft checkpoint survives restart, interval replay and point-in-time recovery", async () => {
  await using lab = await raftFixture(1);
  await lab.boot(["--full-backup-interval", "1"]);
  await lab.sql(
    1,
    "CREATE TABLE jobs AS SELECT 1 AS id, randomblob(150000) AS data, zeroblob(4194304) AS padding",
  );
  await lab.flush();
  await until(() => {
    const m = markers(lab).at(-1)!;
    return m.checkpoint === m.sequence && m.size > 4194304;
  }, 60);
  const base = markers(lab).at(-1)!;
  const first = base.point.micros;
  assert.equal(base.packed_v1?.codec, "zstd");
  const dir = join(archiveRoot(lab), "data");
  const parts = readdirSync(dir)
    .filter((file) => file.startsWith(key(base.sequence) + "-"))
    .map((file) => join(dir, file));
  assert.equal(parts.length, 2);
  assert(
    parts.reduce((sum, part) => sum + readFileSync(part).length, 0) <
      base.size / 2,
  );
  const query = "SELECT id, hex(data), length(padding) FROM jobs";
  const before = (await lab.sql(1, query)).rows;
  await lab.kill(1);
  await lab.boot();
  await lab.sql(1, "UPDATE jobs SET id=2");
  const last = await lab.point();
  const delta = markers(lab).at(-1)!;
  assert.equal(delta.checkpoint, base.sequence);
  assert(delta.point.delta);
  const after = (await lab.sql(1, query)).rows;
  await lab.kill(1);
  for (const [time, expected] of [
    [first, before],
    [last, after],
  ] as const) {
    await lab.restore(time);
    assert.deepEqual((await lab.sql(lab.copy, query)).rows, expected);
    await lab.kill(lab.copy);
  }
  writeFileSync(parts[0], flipped(readFileSync(parts[0])));
  await lab.recover(last, false, /./);
}, 120_000);

test("restart schedules a full backup for an idle database with pending changes", async () => {
  await using lab = await raftFixture(1);
  await lab.boot();
  await lab.sql(1, table);
  await lab.sql(1, "INSERT INTO jobs VALUES(1,'pending')");
  await lab.point();
  const tail = markers(lab).at(-1)!;
  assert(tail.sequence > tail.checkpoint);
  await lab.kill(1);

  // The new leader must discover pending work without a client opening the store.
  await lab.boot(retentionFlags);
  await until(() =>
    markers(lab).some(
      (m) => m.sequence > tail.sequence && m.sequence === m.checkpoint,
    ),
  );
  await lab.restore();
  assert.equal(await lab.count(lab.copy), 1);
}, 120_000);

test("retention expires old history and skips idle SQL and KV databases", async () => {
  await using lab = await raftFixture(1);
  await lab.boot(retentionFlags);
  await lab.sql(1, table);
  const images = () =>
    lab.journal<[string, number]>(
      "SELECT name,count(*) FROM log WHERE image=1 AND final=1 AND export=1 GROUP BY name ORDER BY name",
    );
  let first = 0;
  for (let i = 0; i < 4; i++) {
    const { stamp } = await lab.sql(
      1,
      "INSERT INTO jobs VALUES(" + i + ",'test')",
    );
    if (!i) first = stamp;
    await lab.request(1, "/kv/jobs/first", String(i), "PUT", 204);
    await until(() => {
      const rows = images();
      return rows.length === 2 && rows.every(([, count]) => count >= i + 2);
    });
    await Bun.sleep(700);
  }
  const before = images();
  await Bun.sleep(3000);
  assert.deepEqual(images(), before);
  await lab.recover(first, false, /precedes retained history/);
  await lab.restore(markers(lab).at(-1)!.point.micros);
  assert.equal(await lab.count(lab.copy), 4);
}, 120_000);

test("retention prunes receipts after the writer closes during an archive outage", async () => {
  await using lab = await raftFixture(1);
  await lab.boot(retentionFlags);
  await lab.sql(1, table);
  await lab.sql(1, "INSERT INTO jobs VALUES(1,'first')");
  await lab.flush();
  await until(
    () => markers(lab).filter((m) => m.sequence === m.checkpoint).length >= 2,
  );
  const owner = join(lab.archive, "sql/shop/storage-owner");
  const saved = readFileSync(owner);
  try {
    writeFileSync(owner, flipped(saved, 4));
    await lab.sql(1, "INSERT INTO jobs VALUES(2,'second')");
    await until(
      () =>
        lab.journal<[number]>(
          "SELECT i FROM log WHERE name='/sql/shop' AND image=1 AND final=1 AND rev=3",
        ).length > 0,
    );
    for (let i = 0; i < 40; i++)
      await lab.sql(1, "SELECT 1", false, "tenant" + i);
  } finally {
    writeFileSync(owner, saved);
  }
  // Revision 4 is the replicated maintenance commit for receipts before 2.
  await until(
    async () => (await lab.diagnostics(1)).archived_revision === 4,
    60,
  );
  await lab.restore();
  assert.equal(await lab.count(lab.copy), 2);
}, 90_000);

test("warm backups bound reads and recheck leadership after storage acknowledges", async () => {
  await withRustFS(async (env, endpoint) => {
    let headerBytes = 0;
    let measuring = false,
      ambiguous = false,
      stall = false;
    let range: string | null = null;
    const calls: string[] = [];
    const both = Promise.withResolvers<void>();
    const stored = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    let overlap = false,
      active = 0;
    const proxy = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      idleTimeout: 60,
      async fetch(req) {
        const u = new URL(req.url);
        const marker = u.pathname.includes("/through/");
        if (measuring) {
          calls.push(
            req.method +
              " " +
              (marker
                ? "marker"
                : u.pathname.endsWith("/storage-owner")
                  ? "owner"
                  : "other"),
          );
          if (req.method === "GET") {
            if (marker) range = req.headers.get("range");
            if (++active === 2) {
              overlap = true;
              both.resolve();
            }
            await Promise.race([both.promise, Bun.sleep(2000)]);
            active--;
          }
        }
        const body = req.body && (await req.arrayBuffer());
        const response = await fetch(endpoint + u.pathname + u.search, {
          method: req.method,
          headers: req.headers,
          body,
          decompress: false,
          redirect: "manual",
        });
        if (response.ok && marker && req.method === "PUT") {
          if (!measuring && body)
            headerBytes = 2 + new DataView(body).getUint16(0, true);
          if (ambiguous) {
            ambiguous = false;
            await response.arrayBuffer();
            return new Response(
              "<Error><Code>PreconditionFailed</Code></Error>",
              { status: 412 },
            );
          }
          if (stall) {
            stored.resolve();
            await release.promise;
          }
        }
        return bucketResponse(req, response);
      },
    });
    try {
      await using lab = await raftFixture(3, {
        rustfs: { ...env, LIMEBASE_STORAGE_ENDPOINT: proxy.url.origin },
      });
      await lab.boot();
      await lab.sql(1, table);
      await lab.flush();
      await lab.sql(1, "CREATE INDEX jobs_idx ON jobs(id)");
      await lab.flush();
      measuring = true;
      await lab.sql(1, "INSERT INTO jobs VALUES(1,'first')");
      await lab.flush();
      measuring = false;
      assert.deepEqual(calls.slice(0, 2).sort(), ["GET marker", "GET owner"]);
      assert.deepEqual(calls.slice(2), ["PUT marker"]);
      assert(overlap && headerBytes > 2);
      assert.equal(range, "bytes=0-" + (headerBytes - 1));
      // The store succeeded, but the publisher sees a duplicate-create response.
      ambiguous = true;
      await lab.sql(1, "INSERT INTO jobs VALUES(2,'second')");
      await lab.restore(await lab.point());
      assert(!ambiguous);
      assert.equal(await lab.count(lab.copy), 2);
      await lab.kill(lab.copy);
      stall = true;
      await lab.sql(1, "INSERT INTO jobs VALUES(3,'third')");
      const pending = lab.request(1, backupPath, "", "POST", 503);
      try {
        await Promise.race([
          stored.promise,
          Bun.sleep(15000).then(() => {
            throw Error("No upload observed");
          }),
        ]);
        await lab.pause(2, 3);
        release.resolve();
        await pending;
      } finally {
        release.resolve();
        lab.resume(2, 3);
      }
      await lab.preferred();
      await lab.restore(await lab.point());
      assert.equal(await lab.count(lab.copy), 3);
    } finally {
      release.resolve();
      await proxy.stop(true);
    }
  });
}, 180_000);
