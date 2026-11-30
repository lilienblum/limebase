import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { waitForArchive } from "./archive-fixture";
import {
  advertisedPrimary,
  appliedRevision,
  clusterWorkspace,
  execute,
  nodeAddresses,
} from "./cluster-scenarios";
import { buildTestServer, eventually, workspace } from "./fixtures";

buildTestServer();

test("a retained replica recovers after the former primary URL is reused", async () => {
  const [old, replacement, follower] = nodeAddresses(3);
  const room = await clusterWorkspace("primary-reuse");
  const startFollower = () => room.startNode(follower, { writerUrl: old });
  const readiness = async () => (await fetch(follower + "/ready/local")).status;
  const first = await room.startNode(old);
  let replica = await startFollower();
  const seed = await eventually(() =>
    execute(old, "CREATE TABLE orders AS SELECT 42 AS id"),
  );
  await waitForArchive(old, Number(seed.revision));
  await eventually(async () =>
    assert.equal(await appliedRevision(follower), Number(seed.revision)),
  );
  await first.stop("SIGKILL");
  assert.equal(await readiness(), 204);

  // An independent deployment legitimately uses the same keys and prefix at
  // the former address. Its signed archive UUID differs from the retained disk.
  const other = await workspace("independent-primary", room.prefix);
  const unrelated = await other.start(
    ["--data-dir", join(other.root, "bucket"), "--node-url", old],
    { listen: new URL(old).host, replicationToken: "cluster-integration-test" },
  );
  await eventually(() =>
    execute(old, "CREATE TABLE orders AS SELECT 999 AS id"),
  );
  await eventually(async () => assert.equal(await readiness(), 503));
  await assert.rejects(
    execute(follower, "SELECT id FROM orders", { read: "replica" }),
  );
  await assert.rejects(execute(follower, "INSERT INTO orders VALUES (1000)"));
  await replica.stop("SIGKILL");
  replica = await startFollower();
  assert.equal(await readiness(), 503);

  // Recovery publishes a newer selection for the *original* archive. Resume
  // the same replica directory while the unrelated server remains online.
  await room.recover(replacement, room.nodeDir(replacement));
  const writer = await room.startNode(replacement);
  await eventually(() => execute(replacement, "SELECT id FROM orders"));
  await eventually(async () =>
    assert.equal(await advertisedPrimary(follower), replacement),
  );
  const next = await execute(follower, "INSERT INTO orders VALUES (43)");
  await eventually(async () =>
    assert.equal(await appliedRevision(follower), Number(next.revision)),
  );
  await writer.stop("SIGKILL");
  const query = "SELECT id FROM orders ORDER BY id";
  const local = await execute(follower, query, { read: "replica" });
  const row = (value: string) => [{ type: "integer", value }];
  assert.deepEqual(local.result.rows, [row("42"), row("43")]);
  const foreign = await execute(old, query);
  assert.deepEqual(foreign.result.rows, [row("999")]);
  await Promise.all([replica.stop("SIGKILL"), unrelated.stop("SIGKILL")]);
}, 90_000);
