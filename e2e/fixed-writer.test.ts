import assert from "node:assert/strict";
import { rm, stat } from "node:fs/promises";
import { test } from "bun:test";
import { execute } from "./cluster-scenarios";
import { buildTestServer, eventually } from "./fixtures";
import { fixedFixture } from "./fixed-fixture";
import { waitForArchive, withQuorumArchive } from "./quorum-fixture";

buildTestServer();

test(
  "fixed writer keeps local commits during an outage and restores the backed-up prefix after disk loss",
  () =>
    withQuorumArchive(async (env, archive) => {
      const pair = await fixedFixture(env);
      const { writerUrl, replicaUrl } = pair;
      const writerRows = (n: number) =>
        Array.from({ length: n }, (_, i) => [i + 1, 109 * (i + 1)]);
      const ledger = async (url: string, local = false, minimum?: string) => {
        const reply = await execute(
          url,
          "SELECT id,cents FROM ledger ORDER BY id",
          { read: local ? "replica" : undefined, minimum },
        );
        return reply.result.rows.map((row: { value: string }[]) =>
          row.map((v) => Number(v.value)),
        );
      };
      const write = async (id: number, url = writerUrl) => {
        const reply = await execute(
          url,
          `INSERT INTO ledger VALUES (${id},${109 * id})`,
        );
        assert.equal(reply.result.affected_row_count, 1);
        assert(reply.revision);
        return reply.revision;
      };
      const standalone = await pair.startStandalone();
      await eventually(() => execute(standalone.url, "SELECT 1"));
      await execute(
        standalone.url,
        "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER NOT NULL)",
      );
      await standalone.stop("SIGKILL");
      let writer = await pair.startWriter();
      let replica = await pair.startReplica();
      await eventually(() => execute(replicaUrl, "SELECT 1"));
      const anchor = await write(1, replicaUrl);
      await waitForArchive(writerUrl, Number(anchor));
      await eventually(async () =>
        assert.deepEqual(await ledger(replicaUrl, true, anchor), writerRows(1)),
      );
      await assert.rejects(
        execute(replicaUrl, "INSERT INTO ledger VALUES (-1,0)", {
          read: "replica",
        }),
        /readonly|read.only|read replica/i,
      );

      archive.access.available = false;
      const replicated = await write(2);
      await eventually(async () => {
        const status = await pair.backupStatus();
        assert.equal(status.archived_revision, Number(anchor));
        assert((status.oldest_unarchived_observed_ms ?? 0) > 0);
        assert.deepEqual(
          await ledger(replicaUrl, true, replicated),
          writerRows(2),
        );
      });

      // A live read replica cannot assume write authority when the writer disappears.
      await writer.stop("SIGKILL");
      for (const delay of [0, 7000]) {
        await Bun.sleep(delay);
        await assert.rejects(
          execute(replicaUrl, "INSERT INTO ledger VALUES (-2,0)", {
            timeoutMs: 5000,
          }),
          /HTTP 50[234]/,
        );
        assert.deepEqual(
          await ledger(replicaUrl, true, replicated),
          writerRows(2),
        );
      }
      await replica.stop("SIGKILL");
      writer = await pair.startWriter();
      await eventually(async () =>
        assert.deepEqual(await ledger(writerUrl), writerRows(2)),
      );
      let last = replicated;
      for (let id = 3; id <= 33; id++) last = await write(id);
      await writer.stop("SIGKILL");
      writer = await pair.startWriter();
      await eventually(async () =>
        assert.deepEqual(await ledger(writerUrl), writerRows(33)),
      );
      assert(Number(await write(34)) > Number(last));

      // Catch up both off-machine copies and verify what a reader can see.
      archive.access.available = true;
      replica = await pair.startReplica();
      const checkpoint = await write(35);
      await waitForArchive(writerUrl, Number(checkpoint));
      await eventually(
        async () =>
          assert.deepEqual(
            await ledger(replicaUrl, true, checkpoint),
            writerRows(35),
          ),
        60_000,
      );

      // The backup stops at 35. The replica has one additional commit,
      // and only the writer has the final acknowledged transaction.
      archive.access.available = false;
      const replicaTail = await write(36);
      await eventually(async () =>
        assert.deepEqual(
          await ledger(replicaUrl, true, replicaTail),
          writerRows(36),
        ),
      );
      await replica.stop("SIGKILL");
      const lost = await write(37);
      await writer.stop("SIGKILL");
      await rm(pair.writerDisk, { recursive: true });
      writer = await pair.startWriter();
      await assert.rejects(
        execute(writerUrl, "INSERT INTO ledger VALUES (-3,0)", {
          timeoutMs: 5000,
        }),
        /HTTP 50[234]/,
      );
      archive.access.available = true;
      await eventually(
        async () => assert.deepEqual(await ledger(writerUrl), writerRows(35)),
        60_000,
      );
      assert.deepEqual(
        (await execute(writerUrl, "PRAGMA integrity_check")).result.rows,
        [[{ type: "text", value: "ok" }]],
      );
      await waitForArchive(writerUrl, Number(checkpoint));
      assert(Number(lost) > Number(replicaTail));
      await write(38);
      const newTail = await write(39);
      await waitForArchive(writerUrl, Number(newTail));
      const replacementRows = [
        ...writerRows(35),
        [38, 38 * 109],
        [39, 39 * 109],
      ];

      // A follower with a different commit at the same revision must never
      // attach the new writer's suffix to its old history.
      replica = await pair.startReplica();
      const deadline = performance.now() + 7000;
      while (performance.now() < deadline) {
        const seen = await ledger(replicaUrl, true, newTail).catch(
          (error: Error) => {
            assert.match(error.message, /HTTP 503/);
            return undefined;
          },
        );
        if (seen) assert.deepEqual(seen, replacementRows);
        await Bun.sleep(250);
      }
      await replica.stop("SIGKILL");
      await writer.stop("SIGKILL");
      const rejectedDestination = pair.writerDisk + "-rejected";
      const rejected = await pair.recover(rejectedDestination).nothrow();
      assert.notEqual(rejected.exitCode, 0);
      assert.match(rejected.stderr.toString(), /known conflicting history/);
      await assert.rejects(stat(rejectedDestination), { code: "ENOENT" });
      writer = await pair.startWriter();
      await rm(pair.replicaDisk, { recursive: true });
      replica = await pair.startReplica();
      await eventually(
        async () =>
          assert.deepEqual(
            await ledger(replicaUrl, true, newTail),
            replacementRows,
          ),
        60_000,
      );
      await replica.stop("SIGKILL");
      await writer.stop("SIGKILL");
    }),
  180_000,
);

test(
  "a fenced replacement can recover a stopped replica ahead of the archive",
  () =>
    withQuorumArchive(async (env, archive) => {
      const pair = await fixedFixture(env);
      const writer = await pair.startWriter();
      const replica = await pair.startReplica();
      await eventually(() => execute(writer.url, "SELECT 1"));
      const table = await execute(
        writer.url,
        "CREATE TABLE payments(id INTEGER PRIMARY KEY, cents INTEGER)",
      );
      await waitForArchive(writer.url, Number(table.revision));
      await eventually(() =>
        execute(replica.url, "SELECT id FROM payments", {
          read: "replica",
          minimum: table.revision!,
        }),
      );
      archive.access.available = false;
      const receipt = await execute(
        writer.url,
        "INSERT INTO payments VALUES(1,75),(2,-75)",
      );
      assert(receipt.revision);
      const expected = [
        [
          { type: "integer", value: "1" },
          { type: "integer", value: "75" },
        ],
        [
          { type: "integer", value: "2" },
          { type: "integer", value: "-75" },
        ],
      ];
      const rows = "SELECT id,cents FROM payments ORDER BY id";
      await eventually(async () =>
        assert.deepEqual(
          (
            await execute(replica.url, rows, {
              read: "replica",
              minimum: receipt.revision!,
            })
          ).result.rows,
          expected,
        ),
      );
      await writer.stop("SIGKILL");
      await replica.stop("SIGKILL");
      await rm(pair.writerDisk, { recursive: true });
      archive.access.available = true;
      // Independent deployments can share both the database key and the same
      // logical prefix. Only this replica's original archive is a valid source.
      await withQuorumArchive(async (otherEnv) => {
        const other = await fixedFixture(otherEnv);
        const otherWriter = await other.startWriter();
        await eventually(() => execute(otherWriter.url, "SELECT 1"));
        const otherTable = await execute(
          otherWriter.url,
          "CREATE TABLE payments(id INTEGER PRIMARY KEY, cents INTEGER)",
        );
        await waitForArchive(otherWriter.url, Number(otherTable.revision));
        await otherWriter.stop("SIGKILL");
        const mismatched = await pair
          .recover(pair.writerDisk, otherEnv)
          .nothrow();
        assert.notEqual(mismatched.exitCode, 0);
        assert.match(mismatched.stderr.toString(), /same deployment/);
        await assert.rejects(stat(pair.writerDisk), { code: "ENOENT" });
      });
      await pair.recover();
      assert.notEqual(
        (await pair.recover().nothrow()).exitCode,
        0,
        "recover must refuse an occupied destination",
      );
      const replacement = await pair.startWriter();
      await eventually(async () =>
        assert.deepEqual(
          (await execute(replacement.url, rows)).result.rows,
          expected,
        ),
      );
      await waitForArchive(replacement.url, Number(receipt.revision));
      await execute(
        replacement.url,
        "INSERT INTO payments VALUES(3,10),(4,-10)",
      );
      await replacement.stop("SIGKILL");
    }),
  120_000,
);
