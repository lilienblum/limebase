import assert from "node:assert/strict";
import { join } from "node:path";
import { describe, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import {
  advertisedPrimary,
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  buildTestServer,
  eventually,
  workspace,
} from "../helpers/fixtures";

describe("Primary address reuse", () => {
  buildTestServer();

  test(
    "a retained replica rejects a reused primary URL until explicitly reconfigured",
    () =>
      withArchive(async (env) => {
        const [old, replacement, follower] = nodeAddresses(3, "main");
        const room = await clusterWorkspace("primary-reuse", ["main"], env);
        const startFollower = (writerUrl = old) =>
          room.startNode(follower, { writerUrl });
        const readiness = async () =>
          (await fetch(follower + "/ready/local")).status;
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

        // Match the S3 writer's full signed path on this filesystem archive.
        // Only the archive UUID should differ at the reused address.
        const other = await workspace(
          "independent-primary",
          room.prefix + "/limebase/v1",
        );
        const unrelated = await other.start(
          ["--archive-dir", join(other.root, "bucket")],
          {
            listen: new URL(old).host,
          },
        );
        await eventually(() =>
          execute(old, "CREATE TABLE orders AS SELECT 999 AS id"),
        );
        await eventually(async () => assert.equal(await readiness(), 503));
        await assert.rejects(
          execute(follower, "SELECT id FROM orders", { read: "replica" }),
        );
        await assert.rejects(
          execute(follower, "INSERT INTO orders VALUES (1000)"),
        );
        await replica.stop("SIGKILL");
        replica = await startFollower();
        assert.equal(await readiness(), 503);

        // Recovery restores the original archive without reconfiguring the replica.
        await room.recover(room.nodeDir(replacement));
        const writer = await room.startNode(replacement);
        await eventually(() => execute(replacement, "SELECT id FROM orders"));
        assert.equal(await advertisedPrimary(follower), old);
        await assert.rejects(
          execute(follower, "INSERT INTO orders VALUES (1000)"),
        );
        await replica.stop("SIGKILL");
        replica = await startFollower(replacement);
        await eventually(async () =>
          assert.equal((await fetch(follower + "/ready/primary")).status, 204),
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
      }),
    90_000,
  );
});
