// Build with cargo build --release -p limebase-server --bin limebase --example ha_faults.
// Release-only fault cases. Run all with bun e2e/manual/ha.ts or pass case names.
import assert from "node:assert/strict";
import { join, resolve } from "node:path";
import {
  existsSync,
  readFileSync,
  readdirSync,
  renameSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { eventually } from "../helpers/workspace";
import {
  raftFixture,
  release,
  until,
  pipeline,
  pipelinePath,
  type RaftFixture,
} from "../helpers/ha";
import {
  archiveRoot,
  flipped,
  key,
  markers,
  outage,
  retentionFlags,
} from "../helpers/ha-archive";
import { relayPeers } from "../helpers/ha-relay";

const schema = "CREATE TABLE jobs(id INTEGER PRIMARY KEY,data BLOB)";
const ids = "SELECT id FROM jobs ORDER BY id";
const lengths =
  "SELECT id,length(data),hex(substr(data,1,36)),hex(substr(data,-36)) FROM jobs ORDER BY id";
const latestIndex = "SELECT max(i) FROM log";
const floor = "SELECT floor FROM state";
function scalar(lab: RaftFixture, sql: string) {
  return lab.journal<[number]>(sql)[0][0];
}
async function unknown(lab: RaftFixture, sql: string) {
  const res = await lab.request(1, pipelinePath, pipeline(sql));
  assert(!res.headers.has("x-limebase-commit-micros"));
  const { results } = (await res.json()) as {
    results: { error: { code: string } }[];
  };
  assert.equal(results[0].error.code, "COMMIT_OUTCOME_UNKNOWN");
}
function inject(lab: RaftFixture, sql: string) {
  return lab.nodes.get(1)!.inject(sql);
}
async function holdWriter(lab: RaftFixture) {
  await inject(lab, "BEGIN IMMEDIATE");
  let held = true;
  return async () => {
    if (held) {
      held = false;
      await inject(lab, "ROLLBACK");
    }
  };
}
async function largeTransaction(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  const seed = await lab.point(
    1,
    (await lab.sql(1, "INSERT INTO jobs VALUES(1,randomblob(200))")).stamp,
  );
  const sql =
    "INSERT INTO jobs(data) VALUES" +
    Array(5).fill("(randomblob(7050000))").join(",");
  const { stamp } = await lab.sql(1, sql);
  const contents = async (id: number, replica = false) =>
    (await lab.sql(id, lengths, replica)).rows;
  const rows = await contents(1);
  assert.equal(rows.length, 6);
  assert(rows.slice(1).every((row) => row[1] === "7050000"));
  await eventually(
    async () => assert.deepEqual(await contents(3, true), rows),
    90_000,
  );
  await lab.kill(1);
  const live = await lab.leader();
  assert.deepEqual(await contents(live), rows);
  const covered = await lab.point(live, stamp);
  assert(seed < stamp && stamp <= covered);
  assert((await lab.sql(live, "INSERT INTO jobs VALUES(100,NULL)")).stamp);
  await lab.start(1);
  await lab.preferred(60);
  const after = await contents(1);
  assert.equal(after.length, 7);
  assert.deepEqual(after.slice(0, 6), rows);
  await lab.flush();
  // A local checkpoint may close this interval after the write. Verify
  // both the timestamp floor and the exact point with the covering revision.
  const points = new Set(markers(lab).map((m) => m.point.micros));
  assert(points.has(seed) && points.has(covered));
  const expected = new Map([
    [seed, rows.slice(0, 1)],
    [covered, rows],
    [stamp, points.has(stamp) ? rows : rows.slice(0, 1)],
  ]);
  for (const [target, state] of expected) {
    await lab.restore(target);
    assert.deepEqual(await contents(lab.copy), state);
    await lab.kill(lab.copy);
  }
  console.log("35.25 MB recovered", { stamp, covered });
  // Reject the final piece after the other eight have reached quorum.
  await inject(
    lab,
    "CREATE TRIGGER reject_final BEFORE INSERT ON log " +
      "WHEN new.name='/sql/shop' AND new.image=0 AND new.part>0 AND new.final=1 " +
      "BEGIN SELECT RAISE(ABORT,'injected final part failure'); END",
  );
  const before = scalar(lab, latestIndex);
  await unknown(lab, sql);
  assert.deepEqual(
    lab.journal(
      "SELECT part,final FROM log WHERE name='/sql/shop' AND image=0 AND i>" +
        before +
        " ORDER BY i",
    ),
    Array.from({ length: 8 }, (_, i) => [i, 0]),
  );
  await inject(lab, "DROP TRIGGER reject_final");
  await lab.kill(1);
  const leader = await lab.leader();
  assert.deepEqual(await contents(leader), after);
  const last = await lab.sql(leader, "INSERT INTO jobs VALUES(200,NULL)");
  await lab.restore(await lab.point(leader, last.stamp));
  const recovered = await contents(leader);
  assert.equal(recovered.length, 8);
  assert.deepEqual(recovered.slice(0, 7), after);
  assert.deepEqual(await contents(lab.copy), recovered);
  await lab.kill(lab.copy);
  await lab.start(1);
  await lab.preferred(60);
  assert.deepEqual(await contents(1), recovered);
}

async function minority(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  await lab.flush();
  await until(async () => (await lab.count(3, true)) === 0);
  const root = join(lab.root, "1/working");
  const logs = Array.from(
    new Bun.Glob("**/main.db-log").scanSync({
      cwd: root,
      dot: true,
      absolute: true,
    }),
    (file) => ({ file, size: statSync(file).size }),
  );
  assert(logs.length);
  // Hold the journal writer until the private MVCC log has advanced.
  const releaseWriter = await holdWriter(lab);
  const old = scalar(lab, latestIndex);
  const outcome = lab.sql(1, "INSERT INTO jobs VALUES(1,'private')").then(
    () => true,
    () => false,
  );
  try {
    await until(
      () =>
        logs.some(
          ({ file, size }) => existsSync(file) && statSync(file).size > size,
        ),
      3,
    );
    await lab.pause(2, 3);
    await releaseWriter();
    await until(() => scalar(lab, latestIndex) > old, 3);
    await lab.kill(1);
  } finally {
    await releaseWriter();
    lab.resume(2, 3);
  }
  assert.equal(await outcome, false);
  const live = await lab.leader();
  assert.equal(await lab.count(live), 0);
  const { stamp } = await lab.sql(
    live,
    "INSERT INTO jobs VALUES(2,'majority')",
  );
  await lab.start(1);
  await lab.preferred();
  assert.deepEqual((await lab.sql(1, ids)).rows, [["2"]]);
  await lab.restore(await lab.point(1, stamp));
  assert.deepEqual((await lab.sql(lab.copy, ids)).rows, [["2"]]);
}

// Hold the primary's journal writer through an election. The private Turso
// result must never escape, even if the primary is still accepting HTTP.
async function stalledJournal(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  assert((await lab.sql(1, "INSERT INTO jobs VALUES(1,NULL)")).stamp);
  await until(async () => (await lab.count(3, true)) === 1);
  const releaseWriter = await holdWriter(lab);
  const pending = Promise.allSettled([
    unknown(lab, "INSERT INTO jobs VALUES(2,NULL)"),
  ]);
  // Always join the request, even if the injected pause is too short.
  try {
    const live = await lab.leader([2, 3], 4);
    assert.deepEqual((await lab.sql(live, ids)).rows, [["1"]]);
    assert((await lab.sql(live, "INSERT INTO jobs VALUES(3,NULL)")).stamp);
    // The old primary still reports its previous term while its writer is
    // blocked. A new request must follow the new term before execution.
    assert((await lab.status(1)).ready);
    const before = (await lab.status(1)).routing!.election_redirects;
    const [result] = await Promise.all([
      lab.sql(1, "INSERT INTO jobs VALUES(4,NULL)"),
      Bun.sleep(100).then(releaseWriter),
    ]);
    assert(result.stamp);
    assert.equal((await lab.status(1)).routing!.election_redirects, before + 1);
  } finally {
    await releaseWriter();
    const [result] = await pending;
    if (result.status === "rejected") throw result.reason;
  }
  await lab.preferred(30);
  assert.deepEqual((await lab.sql(1, ids)).rows, [["1"], ["3"], ["4"]]);
}

async function failedLocalCommit(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  assert((await lab.sql(1, "INSERT INTO jobs VALUES(1,NULL)")).stamp);
  await until(async () => (await lab.count(3, true)) === 1);
  await inject(
    lab,
    "CREATE TABLE test_parent(id INTEGER PRIMARY KEY);" +
      "CREATE TABLE test_child(id INTEGER REFERENCES test_parent(id) DEFERRABLE INITIALLY DEFERRED);" +
      "CREATE TRIGGER reject_commit AFTER INSERT ON log WHEN new.name='/sql/shop' " +
      "BEGIN INSERT INTO test_child VALUES(new.i); END;",
  );
  const before = scalar(lab, latestIndex);
  await unknown(lab, "INSERT INTO jobs VALUES(2,NULL)");
  assert(!(await lab.status(1)).ready);
  assert.equal(scalar(lab, latestIndex), before);
  await inject(lab, "DROP TRIGGER reject_commit");
  await lab.kill(1);
  const live = await lab.leader();
  assert((await lab.sql(live, "INSERT INTO jobs VALUES(3,NULL)")).stamp);
  const { rows } = await lab.sql(live, ids);
  assert(["1,3", "1,2,3"].includes(rows.flat().join(",")));
  await lab.start(1);
  await lab.preferred();
  assert.deepEqual((await lab.sql(1, ids)).rows, rows);
}

async function slowAppend(lab: RaftFixture) {
  await using relay = await relayPeers(lab);
  await lab.boot();
  await lab.sql(1, schema);
  await lab.sql(1, "INSERT INTO jobs VALUES(1,randomblob(16))");
  await until(async () => (await lab.count(3, true)) === 1);
  const { term } = await lab.status(1);
  relay.hold();
  let done = false;
  const pending = lab
    .sql(1, "INSERT INTO jobs VALUES(2,randomblob(5000000))")
    .finally(() => {
      done = true;
    });
  try {
    await until(() => relay.blocked.size === 2, 10);
    await Bun.sleep(2000);
    assert(!done);
    await lab.preferred();
    assert.equal((await lab.status(1)).term, term);
  } finally {
    relay.release();
    assert((await pending).stamp);
  }
  assert.equal((await lab.status(1)).term, term);
  await lab.kill(1);
  const { rows } = await lab.sql(
    await lab.leader(),
    "SELECT length(data) FROM jobs ORDER BY id",
  );
  assert.deepEqual(rows, [["16"], ["5000000"]]);
}

async function quorumRounds(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  await until(async () => (await lab.count(3, true)) === 0);
  const confirmed = new Set<number>();
  async function insert(i: number) {
    const { stamp } = await lab.sql(
      1,
      "INSERT INTO jobs VALUES(" + i + "," + 7 * i + ")",
    );
    assert(stamp);
    confirmed.add(i);
  }
  await Promise.all(Array.from({ length: 32 }, (_, i) => insert(i)));
  const first = Promise.withResolvers<void>();
  const lanes = Array.from({ length: 32 }, async (_, lane) => {
    for (let i = 32 + lane; i < 352; i += 32) {
      if (!lab.nodes.has(1)) break;
      try {
        await insert(i);
        first.resolve();
      } catch (error) {
        // A lost connection while killing the leader is ambiguous.
        if (!lab.nodes.has(1) && !(error instanceof assert.AssertionError))
          return;
        throw error;
      }
    }
  });
  await Promise.race([first.promise, Promise.all(lanes)]);
  await lab.kill(1);
  await Promise.all(lanes);
  const live = await lab.leader();
  async function contents(id: number) {
    const { rows } = await lab.sql(id, "SELECT id,data FROM jobs ORDER BY id");
    for (const [k, v] of rows) assert.equal(Number(v), 7 * Number(k));
    return new Set(rows.map((row) => Number(row[0])));
  }
  const recovered = await contents(live);
  for (const i of confirmed) assert(recovered.has(i));
  for (const key of recovered) assert(key >= 0 && key < 352);
  await lab.sql(live, "INSERT INTO jobs VALUES(500,3500)");
  recovered.add(500);
  await lab.start(1);
  await lab.preferred(40);
  assert.deepEqual(await contents(1), recovered);
  try {
    await lab.pause(2, 3);
    await Promise.all(
      Array.from({ length: 16 }, () =>
        lab.request(
          1,
          pipelinePath,
          pipeline("SELECT count(*) FROM jobs"),
          "POST",
          503,
        ),
      ),
    );
  } finally {
    lab.resume(2, 3);
  }
  await lab.preferred(40);
  assert.deepEqual(await contents(1), recovered);
  console.log("Confirmed writes survived", confirmed.size);
}

async function restart(lab: RaftFixture) {
  for (const i of [2, 3, 1]) await lab.start(i, ["--init-voter"]);
  await lab.preferred();
  await lab.sql(2, schema);
  const kv = "/kv/jobs/first";
  for (let i = 0; i < 145; i++) {
    await lab.sql(2, "INSERT INTO jobs VALUES(" + i + ",randomblob(40))");
    if (i === 12 || i === 72) await lab.request(2, kv, String(i), "PUT", 204);
  }
  await lab.flush(2);
  for (let i = 0; i <= 90; i++) {
    await lab.request(2, kv, String(i), "PUT", 204);
    if ([0, 40, 90].includes(i))
      await lab.request(2, "/cluster/v1/kv/jobs/backup", "");
  }
  assert(scalar(lab, floor) > 100);
  await until(async () => (await lab.count(2, true)) === 145);
  await lab.kill(3);
  for (let i = 145; i < 161; i++)
    await lab.sql(1, "INSERT INTO jobs VALUES(" + i + ",'offline')");
  await lab.kill(2);
  await lab.kill(1);
  await lab.start(3);
  await lab.start(2);
  const live = await lab.leader();
  assert.equal(await lab.count(live), 161);
  assert.equal(await (await lab.request(live, kv)).text(), "90");
  await until(async () => (await lab.count(3, true)) === 161);
  await lab.start(1);
  await lab.preferred();
  assert.equal(await lab.count(1), 161);
  try {
    await lab.pause(1);
    await lab.sql(
      await lab.leader([2, 3]),
      "INSERT INTO jobs VALUES(162,'new leader')",
    );
  } finally {
    lab.resume(1);
  }
  await lab.preferred();
  assert.equal(await lab.count(1), 162);
}

async function compactedPitr(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  await lab.flush();
  const root = archiveRoot(lab),
    loose = join(root, "through"),
    first = join(root, "intervals", key(1));
  const old = join(loose, key(5));
  let saved: Buffer | undefined;
  const stamps: number[] = [];
  for (let i = 1; i <= 132; i++) {
    const size = i === 5 ? 300000 : 32;
    const { stamp } = await lab.sql(
      1,
      "INSERT INTO jobs VALUES(" + i + ",randomblob(" + size + "))",
    );
    await lab.flush();
    stamps[i] = stamp;
    if (i === 10) saved = readFileSync(old);
  }
  await until(
    () => existsSync(first) && !existsSync(join(loose, key(128))),
    30,
  );
  assert(saved && !existsSync(old));
  writeFileSync(old, flipped(saved));
  await lab.kill(1);
  const live = await lab.leader();
  await lab.sql(live, "DELETE FROM jobs");
  await lab.flush(live);
  for (const count of [4, 10, 62, 63, 64, 126, 127, 128, 132]) {
    await lab.restore(stamps[count] + 1);
    assert.equal(await lab.count(lab.copy), count);
    const { rows } = await lab.sql(
      lab.copy,
      "SELECT sum(length(data)) FROM jobs",
    );
    assert.equal(
      Number(rows[0][0]),
      count * 32 + (count >= 5 ? 300000 - 32 : 0),
    );
    await lab.kill(lab.copy);
  }
  const original = readFileSync(first);
  writeFileSync(first, original.subarray(0, -1));
  try {
    await lab.recover(stamps[40], false, /bundle signature/);
  } finally {
    writeFileSync(first, original);
  }
  await lab.restore(stamps[40]);
  assert.equal(await lab.count(lab.copy), 40);
}

async function multipart(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(2, schema);
  await lab.flush(2);
  await outage(lab, async () => {
    for (let i = 0; i < 6; i++)
      await lab.sql(3, "INSERT INTO jobs VALUES(" + i + ",randomblob(100))");
    await until(async () => (await lab.count(2, true)) === 6);
    await Bun.sleep(500);
    await lab.kill(1);
    const leader = await lab.leader();
    assert.equal(await lab.count(leader), 6);
    await lab.sql(leader, "INSERT INTO jobs VALUES(6,randomblob(100))");
  });
  await lab.point(await lab.leader());
  await lab.start(1);
  await lab.preferred();
  for (let i = 7; i <= 10; i++) {
    await lab.sql(1, "INSERT INTO jobs VALUES(" + i + ",randomblob(5000000))");
    await until(async () => (await lab.count(3, true)) === i + 1);
  }
  await until(
    () =>
      scalar(lab, "SELECT max(part) FROM log WHERE image=1 AND final=1") >= 4,
    120,
  );
  const stamp = await lab.point(2);
  await lab.kill(1);
  const live = await lab.leader();
  assert.equal(await lab.count(live), 11);
  await lab.restore(stamp);
  assert.equal(await lab.count(lab.copy), 11);
  assert.deepEqual(
    (await lab.sql(lab.copy, "SELECT sum(length(data)) FROM jobs")).rows,
    [["20000700"]],
  );
  await lab.kill(lab.copy);
  const { stamp: later } = await lab.sql(live, "DELETE FROM jobs WHERE id=10");
  await lab.restore(await lab.point(live, later));
  assert.equal(await lab.count(lab.copy), 10);
  assert(markers(lab).some((m) => m.point.delta));
}

async function coldPrefix(lab: RaftFixture) {
  await lab.boot();
  await lab.sql(1, schema);
  for (let i = 0; i < 4; i++)
    await lab.sql(1, "INSERT INTO jobs VALUES(" + i + ",randomblob(4500000))");
}
async function checkpointChurn(lab: RaftFixture) {
  await coldPrefix(lab);
  await lab.sql(1, "INSERT INTO jobs VALUES(4,randomblob(524288))");
  const first = await lab.point();
  const initial = (await lab.sql(1, lengths)).rows;
  for (let i = 0; i < 34; i++)
    await lab.sql(1, "UPDATE jobs SET data=randomblob(524288) WHERE id=4");
  const expected = (await lab.sql(1, lengths)).rows;
  assert.deepEqual(initial.slice(0, 4), expected.slice(0, 4));
  assert.notDeepEqual(initial[4], expected[4]);
  const [[index, raw]] = lab.journal<[number, Uint8Array]>(
    "SELECT i,meta FROM log WHERE name='/sql/shop' AND final=1 AND image=1 ORDER BY i DESC LIMIT 1",
  );
  const { checkpoint } = JSON.parse(Buffer.from(raw).toString());
  assert(
    checkpoint.parent &&
      checkpoint.changed > 0 &&
      checkpoint.changed < checkpoint.pages / 4,
  );
  const last = await lab.point();
  for (let i = 0; i < 150; i++) {
    await lab.sql(
      1,
      "INSERT INTO jobs VALUES(" + (100 + i) + ",randomblob(8))",
    );
    if (i % 32 === 0) await lab.flush();
  }
  await until(() => scalar(lab, floor) >= index);
  await until(async () => (await lab.count(3, true)) === 155);
  for (const i of lab.ids) await lab.kill(i);
  for (const i of [2, 3]) await lab.start(i);
  const live = await lab.leader();
  assert.equal(await lab.count(live), 155);
  assert.deepEqual((await lab.sql(live, lengths)).rows.slice(0, 5), expected);
  await lab.start(1);
  await lab.preferred(45);
  await lab.sql(1, "DELETE FROM jobs WHERE id>=100");
  assert.deepEqual((await lab.sql(1, lengths)).rows, expected);
  for (const [point, rows] of [
    [first, initial],
    [last, expected],
  ] as const) {
    await lab.restore(point);
    assert.deepEqual((await lab.sql(lab.copy, lengths)).rows, rows);
    await lab.kill(lab.copy);
  }
  console.log("Checkpoint pages", checkpoint.changed, "of", checkpoint.pages);
}
async function incremental(lab: RaftFixture) {
  await coldPrefix(lab);
  const first = await lab.point();
  await lab.sql(1, "INSERT INTO jobs VALUES(4, randomblob(500000))");
  await lab.flush();
  await lab.kill(1);
  await lab.boot();
  for (let i = 0; i < 36; i++)
    await lab.sql(1, "UPDATE jobs SET data=randomblob(500000) WHERE id=4");
  await lab.sql(1, "DELETE FROM jobs WHERE id=4");
  await lab.sql(1, "INSERT INTO jobs VALUES(5,randomblob(64))");
  const last = await lab.point();
  const history = markers(lab);
  const deltas = history.filter((m) => m.point.delta);
  assert(deltas.length >= 3 && deltas.at(-1)!.size < 2_000_000);
  assert(history.every((m) => m.checkpoint === 1));
  const actual = (await lab.sql(1, lengths)).rows;
  assert.equal(actual.length, 5);
  await lab.restore(last);
  assert.deepEqual((await lab.sql(lab.copy, lengths)).rows, actual);
  await lab.kill(lab.copy);
  const root = archiveRoot(lab),
    data = join(root, "data");
  const external = deltas.find(
    (m) => m.point.micros > first && m.size > 262144,
  );
  assert(external);
  const part = join(
    data,
    readdirSync(data).find((n) => n.startsWith(key(external.sequence) + "-"))!,
  );
  const original = readFileSync(part);
  writeFileSync(part, flipped(original, 0));
  try {
    await lab.sql(1, "DELETE FROM jobs WHERE id=5");
    await lab.recover(
      await lab.point(),
      false,
      /signature|authentication|range|mac/i,
    );
    const readers = join(root, "readers");
    if (existsSync(readers))
      assert.equal(
        Array.from(
          new Bun.Glob("**/*").scanSync({
            cwd: readers,
            dot: true,
            onlyFiles: true,
          }),
        ).length,
        0,
      );
    await lab.restore(first);
    assert.equal(await lab.count(lab.copy), 4);
    await lab.kill(lab.copy);
  } finally {
    writeFileSync(part, original);
  }
  await lab.kill(1);
  await lab.boot(retentionFlags);
  const full = () => markers(lab).filter((m) => m.sequence === m.checkpoint);
  await until(() => full().length === 2, 60);
  await lab.sql(1, "INSERT INTO jobs VALUES(6,randomblob(128))");
  const recent = await lab.point();
  await until(
    () => full().length >= 2 && full().some((m) => m.point.micros > recent),
    60,
  );
  await lab.flush();
  await until(() => !existsSync(part), 90);
  await lab.restore(recent);
  assert.equal(await lab.count(lab.copy), 5);
  assert.deepEqual((await lab.sql(lab.copy, "SELECT max(id) FROM jobs")).rows, [
    ["6"],
  ]);
  await lab.recover(first + 1, false, /precedes retained history/);
}

async function rebuild(lab: RaftFixture) {
  await using relay = await relayPeers(lab);
  await lab.boot();
  await lab.request(
    2,
    "/cluster/v1/raft/rebuild/1/" + crypto.randomUUID(),
    "",
    "POST",
    401,
  );
  await lab.sql(1, schema);
  await lab.request(1, "/kv/jobs/work", "running", "PUT", 204);
  for (let i = 0; i < 100; i++) {
    await lab.sql(1, `INSERT INTO jobs VALUES(${i},randomblob(500))`);
    if (i % 32 === 0) await lab.flush();
  }
  await lab.flush();
  assert(scalar(lab, floor) > 0);
  assert(scalar(lab, "SELECT count(*) FROM checkpoint_pages") > 0);
  const expected = (await lab.sql(1, lengths)).rows;
  const old = join(lab.root, "old");
  const disk = join(lab.root, "1");
  await lab.kill(1);
  renameSync(disk, old);
  const live = await lab.leader();
  await lab.sql(live, "INSERT INTO jobs VALUES(101,randomblob(512))");
  expected.push((await lab.sql(live, lengths)).rows.at(-1)!);
  const other = live === 2 ? 3 : 2;
  await lab.kill(other);
  relay.interruptRebuild();
  const pending = lab.start(1);
  await Bun.sleep(1300);
  assert(
    !existsSync(lab.journalPath) && !lab.nodes.has(1),
    "a lone donor cannot authorize replacement",
  );
  await lab.start(other);
  await pending;
  assert(relay.interrupted, "the first donor stream must have been cut");
  await lab.preferred(40);
  assert.deepEqual((await lab.sql(1, lengths)).rows, expected);
  assert.equal(await (await lab.request(1, "/kv/jobs/work")).text(), "running");
  await lab.sql(1, "INSERT INTO jobs VALUES(102,randomblob(1024))");
  const after = (await lab.sql(1, lengths)).rows;
  await lab.restore(await lab.point());
  assert.deepEqual((await lab.sql(lab.copy, lengths)).rows, after);
  await lab.kill(1);
  const current = join(lab.root, "new");
  renameSync(disk, current);
  renameSync(old, disk);
  await assert.rejects(lab.start(1), /identity changed/);
  renameSync(disk, old);
  renameSync(current, disk);
  await lab.start(1);
  await lab.preferred(40);
  assert.deepEqual((await lab.sql(1, lengths)).rows, after);
}

const cases = {
  rebuild,
  minority,
  quorumRounds,
  stalledJournal,
  failedLocalCommit,
  slowAppend,
  checkpointChurn,
  restart,
  compactedPitr,
  multipart,
  largeTransaction,
  incremental,
};
const only = Bun.argv.slice(2);
for (const name of only)
  assert(Object.hasOwn(cases, name), "Unknown fault scenario " + name);
for (const [name, run] of Object.entries(cases)) {
  if (only.length && !only.includes(name)) continue;
  await using lab = await raftFixture(run === incremental ? 1 : 3, {
    executable: [
      stalledJournal,
      minority,
      failedLocalCommit,
      largeTransaction,
    ].includes(run)
      ? resolve("target/release/examples/ha_faults")
      : release,
    large: true,
    noArchive: run === failedLocalCommit || run === stalledJournal,
    guarded: run === rebuild || run === stalledJournal,
  });
  console.log("Running", name);
  await run(lab);
  console.log("Passed", name);
}
