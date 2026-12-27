import assert from "node:assert/strict";
import { test } from "bun:test";
import { buildTestServer } from "../helpers/fixtures";
import { raftFixture, until } from "../helpers/ha";

buildTestServer();

test("100 nodes, three voters and 97 unregistered readers, survive leader failure and restart", async () => {
  await using lab = await raftFixture(3, { noArchive: true });
  await lab.boot();
  await lab.sql(1, "CREATE TABLE jobs(id INTEGER PRIMARY KEY)");
  // Force snapshot installation from a trimmed journal. Keep simultaneous
  // process launches bounded even on a small CI host.
  for (let i = 0; i < 72; i++)
    await lab.sql(1, "INSERT INTO jobs DEFAULT VALUES");
  const readers = Array.from({ length: 97 }, (_, i) => i + 4);
  const sync = async (leader: number, count: number) => {
    const target = (await lab.status(leader)).committed;
    assert.equal(
      Object.keys((await lab.status(leader)).voter_lag_entries!).length,
      3,
    );
    await Promise.all(
      readers.map(async (id) => {
        await until(async () => {
          const s = await lab.status(id);
          return (
            s.role === "read-replica" &&
            s.leader === new URL(lab.peers[leader - 1]).href &&
            s.committed >= target &&
            s.replica_lag_entries === 0
          );
        }, 90);
        assert.equal(await lab.count(id, true), count);
      }),
    );
  };
  for (let i = 0; i < readers.length; i += 8) {
    await Promise.all(readers.slice(i, i + 8).map((id) => lab.reader(id)));
  }
  await sync(1, 72);
  await lab.kill(1);
  const leader = await lab.leader([2, 3]);
  await sync(leader, 72);
  await lab.sql(100, "INSERT INTO jobs DEFAULT VALUES");
  await sync(leader, 73);
  await lab.start(1);
  await lab.preferred();
  await sync(1, 73);
}, 300_000);
