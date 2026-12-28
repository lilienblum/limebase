import { test } from "bun:test";
import { relayPeers } from "../helpers/ha-relay";
import assert from "node:assert/strict";
import { buildTestServer } from "../helpers/fixtures";
import { execute } from "../helpers/cluster-scenarios";
import {
  raftFixture,
  until,
  type RaftFixture,
  pipeline,
  pipelinePath,
} from "../helpers/ha";

buildTestServer();

async function caughtUp(lab: RaftFixture, reader: number, leader = 1) {
  const target = (await lab.status(leader)).committed;
  await until(async () => {
    const s = await lab.status(reader);
    return (
      s.leader === new URL(lab.peers[leader - 1]).href &&
      s.committed >= target &&
      s.replica_lag_entries === 0
    );
  });
  const s = await lab.status(reader);
  assert.equal(s.role, "read-replica");
  assert.equal(s.state, "operating");
  assert.equal(s.address, null);
  assert.equal(s.ready, false);
  assert.equal(s.voter_lag_entries, null);
  assert.equal(s.archive_lag_entries, null);
}

test("one voter serves independent SQL and KV readers without giving them a vote or a backup role", async () => {
  await using lab = await raftFixture(1);
  await lab.boot();
  const ids = [2, 3, 4, 5, 6, 7];
  await Promise.all(ids.map((id) => lab.reader(id, ["--join", lab.peers[0]])));
  await caughtUp(lab, 2);
  await lab.sql(2, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.sql(3, "INSERT INTO jobs VALUES (1)");
  await lab.request(2, "/kv/jobs/item", "hello", "PUT", 204);
  await lab.flush(2);
  await Promise.all(ids.map((id) => caughtUp(lab, id)));
  assert.equal(Object.keys((await lab.status(1)).voter_lag_entries!).length, 1);
  await lab.kill(1);
  await until(async () => (await lab.status(2)).state === "waiting-for-leader");
  for (const id of ids) {
    assert.equal(await lab.count(id, true), 1);
    assert.equal(
      await (await lab.request(id, "/kv/jobs-replica/item")).text(),
      "hello",
    );
  }
  await assert.rejects(lab.sql(3, "DELETE FROM jobs", true));
  await lab.request(2, "/kv/jobs-replica/item", "bad", "PUT", 405);
  await lab.request(3, pipelinePath, pipeline("DELETE FROM jobs"), "POST", 503);
  await lab.kill(3);
  await lab.reader(3, ["--join", lab.peers[0]]);
  assert.equal(await lab.count(3, true), 1);
  await lab.start(1);
  await caughtUp(lab, 3);
  assert.equal(await lab.count(3), 1);
}, 60_000);

test("a reader refresh preserves an open transaction's snapshot", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.sql(1, "INSERT INTO jobs VALUES(1)");
  await lab.reader(2);
  await caughtUp(lab, 2);
  const shop = lab.nodes.get(2)!.origin + "/sql/shop";
  const read = (sql: string, baton?: string) =>
    execute(shop, sql, { read: "replica", baton });
  const begin = await read("BEGIN");
  assert(begin.baton);
  const first = await read("SELECT count(*) FROM jobs", begin.baton);
  assert(first.baton);
  await lab.sql(1, "INSERT INTO jobs VALUES(2)");
  await caughtUp(lab, 2);
  assert.equal(await lab.count(2, true), 2);
  const next = await read("SELECT count(*) FROM jobs", first.baton);
  assert.equal(next.result.rows[0][0].value, "1");
  assert(next.baton);
  await read("ROLLBACK", next.baton);
}, 30_000);

test("a reader discards cached statements when its local view changes", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.sql(1, "INSERT INTO jobs VALUES(1)");
  await lab.reader(2);
  await caughtUp(lab, 2);
  const read = async () => (await lab.sql(2, "SELECT * FROM jobs", true)).rows;
  assert.deepEqual(await read(), [["1"]]);
  await lab.sql(1, "CREATE TABLE other(id INTEGER)", false, "other");
  await caughtUp(lab, 2);
  assert.deepEqual(await read(), [["1"]]);

  await lab.sql(1, "ALTER TABLE jobs ADD COLUMN state TEXT");
  await lab.sql(1, "UPDATE jobs SET state='done'");
  await caughtUp(lab, 2);
  // Requests racing the first refresh must all see the new schema.
  const results = await Promise.all(Array.from({ length: 16 }, read));
  for (const rows of results) assert.deepEqual(rows, [["1", "done"]]);
  await assert.rejects(lab.sql(2, "DELETE FROM jobs", true));
  assert.deepEqual(await read(), [["1", "done"]]);
}, 30_000);

test("replica cursors stream multiple chunks and survive an abandoned request", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.sql(1, "INSERT INTO jobs VALUES(1)");
  await lab.reader(2);
  await caughtUp(lab, 2);
  const cursor = (count: number) =>
    lab.request(2, "/sql/shop-replica/v1/cursor", {
      batch: {
        steps: [
          {
            stmt: {
              sql: `WITH RECURSIVE n(i) AS (SELECT id FROM jobs UNION ALL SELECT i+1 FROM n WHERE i<${count}) SELECT i, zeroblob(1024) FROM n`,
              want_rows: true,
            },
          },
        ],
      },
    });
  const stream = (await cursor(8192)).body!.getReader();
  assert.equal((await stream.read()).done, false);
  await stream.cancel();
  const entries = (await (await cursor(100)).text())
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.equal(entries.filter((entry) => entry.type === "row").length, 100);
  assert.equal(entries.at(-1).type, "step_end");
  assert.equal(await lab.count(2, true), 1);
}, 30_000);

test("a reader behind the trim floor installs a committed snapshot, then resumes following", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await using relay = await relayPeers(lab);
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.reader(2);
  await caughtUp(lab, 2);
  const before = (await lab.status(2)).committed;
  await lab.kill(2);
  for (let i = 0; i < 80; i++)
    await lab.sql(1, "INSERT INTO jobs DEFAULT VALUES");
  assert(lab.journal<[number]>("SELECT floor FROM state")[0][0] > before);
  relay.interruptRebuild();
  await lab.reader(2);
  await until(() => relay.interrupted);
  await caughtUp(lab, 2);
  assert.equal(await lab.count(2, true), 80);
  await lab.sql(2, "INSERT INTO jobs DEFAULT VALUES");
  await caughtUp(lab, 2);
  await lab.kill(1);
  assert.equal(await lab.count(2, true), 81);
}, 60_000);

test("readers follow a new leader but cannot form a quorum with a single remaining voter", async () => {
  await using lab = await raftFixture(3, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.reader(4);
  await lab.reader(5);
  await caughtUp(lab, 4);
  await caughtUp(lab, 5);
  await lab.kill(1);
  const leader = await lab.leader([2, 3]);
  await caughtUp(lab, 4, leader);
  await lab.sql(4, "INSERT INTO jobs DEFAULT VALUES");
  await caughtUp(lab, 5, leader);
  await lab.kill(5 - leader);
  await until(async () => !(await lab.status(leader)).ready);
  await lab.request(4, pipelinePath, pipeline("DELETE FROM jobs"), "POST", 503);
  assert.equal(await lab.count(5, true), 1);
  await lab.start(1);
  await lab.start(5 - leader);
  await lab.preferred();
  await caughtUp(lab, 5);
  assert.equal(await lab.count(5), 1);
}, 90_000);

test("reader credentials and disks are bound to the group and allowed databases", async () => {
  await using lab = await raftFixture(1, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  await lab.reader(2, [], crypto.randomUUID());
  await lab.reader(3, ["--database", "shop"]);
  await lab.reader(4);
  await caughtUp(lab, 4);
  await lab.request(2, pipelinePath, pipeline("SELECT 1"), "POST", 503);
  for (const id of [2, 3]) {
    assert.equal((await lab.status(id)).leader, null);
    assert.equal((await lab.status(id)).committed, 0);
  }
  await lab.kill(2);
  await assert.rejects(lab.reader(2), /identity changed/);
  await lab.kill(1);
  await assert.rejects(
    lab.reader(6, [], undefined, lab.root + "/1"),
    /identity changed/,
  );
}, 40_000);
