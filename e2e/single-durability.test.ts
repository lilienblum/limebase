import assert from "node:assert/strict";
import { rm } from "node:fs/promises";
import { join } from "node:path";
import { expect, test } from "bun:test";
import {
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "./cluster-scenarios";
import { buildTestServer, eventually, workspace } from "./fixtures";
import { balancedSqlUrl, withQuorumArchive } from "./quorum-fixture";

buildTestServer();

test(
  "one bucket-backed server recovers every acknowledged payment on an empty disk",
  () =>
    withQuorumArchive(async (env, bucket) => {
      const ws = await workspace("single-durability", "payments", env);
      const directory = join(ws.root, "disk");
      const [url] = nodeAddresses(1);
      const start = () =>
        ws.start(
          ["--s3", "--bucket-election", "--cluster-local-dir", directory],
          {
            listen: new URL(url).host,
          },
        );
      const ordered = "SELECT id, cents FROM payments ORDER BY id";
      const ledger = async (replica = false, minimum?: string) =>
        (
          await execute(url, ordered, {
            read: replica ? "replica" : undefined,
            minimum,
          })
        ).result.rows.map((row: { value: string }[]) =>
          row.map((cell) => Number(cell.value)),
        );

      let node = await start();
      await eventually(() => execute(url, "SELECT 1"));
      await execute(
        url,
        "CREATE TABLE payments(id INTEGER PRIMARY KEY, cents INTEGER)",
      );
      const { revision: firstRevision } = await execute(
        url,
        "INSERT INTO payments VALUES (1, 199), (2, -199)",
      );
      assert(firstRevision);
      const firstLedger = [
        [1, 199],
        [2, -199],
      ];
      await eventually(async () => {
        const ready = await fetch(url + "/ready/local");
        assert.equal(ready.status, 204);
        assert.deepEqual(await ledger(true, firstRevision), firstLedger);
      });
      bucket.access.available = false;
      assert.deepEqual(await ledger(true, firstRevision), firstLedger);
      await expect(
        execute(url, "INSERT INTO payments VALUES (9, 999)"),
      ).rejects.toThrow(/HTTP 503/);
      await expect(ledger()).rejects.toThrow(/HTTP 503/);
      assert.deepEqual(await ledger(true, firstRevision), firstLedger);

      await node.stop("SIGKILL");
      node = await start();
      // Reopening a retained cache verifies its deployment before serving it.
      await expect(ledger(true)).rejects.toThrow(/HTTP 503/);
      bucket.access.available = true;
      await eventually(
        async () => assert.deepEqual(await ledger(), firstLedger),
        30_000,
      );
      const { revision: lastRevision } = await execute(
        url,
        "INSERT INTO payments VALUES (3, 250), (4, -250)",
      );
      assert(lastRevision && Number(lastRevision) > Number(firstRevision));
      await node.stop("SIGKILL");
      await rm(directory, { recursive: true });

      bucket.access.available = false;
      node = await start();
      await expect(ledger(true)).rejects.toThrow(/HTTP 503/);
      bucket.access.available = true;
      const expected = [...firstLedger, [3, 250], [4, -250]];
      await eventually(
        async () => assert.deepEqual(await ledger(), expected),
        30_000,
      );
      assert.deepEqual(await ledger(true, lastRevision), expected);
      await node.stop();
    }),
  120_000,
);

test(
  "a single bucket database can grow to a pair while keeping its history and client URL",
  () =>
    withQuorumArchive(async (env) => {
      const ws = await clusterWorkspace("grow-to-pair", [], env);
      const [first, second] = nodeAddresses(2);
      const live = new Set([first]);
      const app = balancedSqlUrl(live);
      // startNode uses this same persistent directory when the original returns.
      const disk = join(ws.nodeDir(first), "replica");
      const original = await ws.start(
        ["--s3", "--bucket-election", "--cluster-local-dir", disk],
        {
          listen: new URL(first).host,
        },
      );
      await eventually(() => execute(app, "SELECT 1"));
      await execute(app, "CREATE TABLE notes(body TEXT)");
      await execute(app, "INSERT INTO notes VALUES ('before expansion')");
      await eventually(() => expectNotes(app, ["before expansion"], true));
      await original.stop();
      const peers = [first, second];
      await Promise.all(peers.map((url) => ws.startNode(url)));
      await waitForMembers(await leaderOf(peers), peers);
      live.add(second);
      for (const url of peers) {
        await expectNotes(url, ["before expansion"]);
        await eventually(() => expectNotes(url, ["before expansion"], true));
      }
      await execute(app, "INSERT INTO notes VALUES ('through the same URL')");
      const expected = ["before expansion", "through the same URL"];
      for (const url of peers) {
        await expectNotes(url, expected);
        await eventually(() => expectNotes(url, expected, true));
      }
    }),
  120_000,
);
