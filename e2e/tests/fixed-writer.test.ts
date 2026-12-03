import assert from "node:assert/strict";
import { rm, stat } from "node:fs/promises";
import { describe, onTestFinished, test } from "bun:test";
import {
  appliedRevision,
  execute,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  binary,
  encryptionKey,
  clusterWorkspace,
  fixedFixture,
  buildTestServer,
  eventually,
  workspace,
} from "../helpers/fixtures";

import { waitForArchive, withArchive } from "../helpers/archive-fixture";

describe("Writer recovery", () => {
  buildTestServer();
  const databasePath = "/shop/.limebase-databases/main";

  test(
    "a replica finishes a slow archive read and follows a returning writer during a stalled read",
    () =>
      withArchive(async (env) => {
        const room = await clusterWorkspace("slow-archive", ["main"], env);
        const [writerUrl, replicaUrl] = nodeAddresses(2, "main");
        let writer = await room.startNode(writerUrl);
        const first = await eventually(() =>
          execute(writerUrl, "CREATE TABLE ledger(id INTEGER PRIMARY KEY)"),
        );
        await waitForArchive(writerUrl, Number(first.revision));
        await writer.stop("SIGKILL");

        let slow = 0;
        let stalled = false;
        const started = Promise.withResolvers<void>();
        const release = Promise.withResolvers<void>();
        const gateway = Bun.serve({
          hostname: "127.0.0.1",
          port: 0,
          idleTimeout: 0,
          async fetch(req) {
            const url = new URL(req.url);
            if (
              req.method === "GET" &&
              url.pathname.endsWith("/storage-owner")
            ) {
              if (stalled) {
                started.resolve();
                await release.promise;
              } else {
                slow++;
                await Bun.sleep(6500);
              }
            }
            return fetch(
              env.LIMEBASE_STORAGE_ENDPOINT + url.pathname + url.search,
              {
                method: req.method,
                headers: req.headers,
                body: req.body && (await req.arrayBuffer()),
              },
            );
          },
        });
        onTestFinished(() => {
          release.resolve();
          gateway.stop(true);
        });
        const reader = await room.startNode(replicaUrl, {
          writerUrl,
          env: { ...env, LIMEBASE_STORAGE_ENDPOINT: gateway.url.origin },
        });
        await eventually(
          async () =>
            assert.equal(
              await appliedRevision(replicaUrl),
              Number(first.revision),
            ),
          24_000,
        );
        assert(slow > 0);
        stalled = true;
        await started.promise;
        writer = await room.startNode(writerUrl);
        const next = await eventually(() =>
          execute(writerUrl, "INSERT INTO ledger VALUES(2)"),
        );
        await eventually(
          async () =>
            assert.equal(
              await appliedRevision(replicaUrl),
              Number(next.revision),
            ),
          15_000,
        );
        release.resolve();
        await reader.stop("SIGKILL");
        await writer.stop("SIGKILL");
      }),
    75_000,
  );

  test("a retained replica refuses main SQL when its writer URL is reused for another database", async () => {
    const { root, start } = await workspace("reused-writer", "shop");
    const [writer, replica] = nodeAddresses(2, "main");
    const launch = (
      url: string,
      disk: string,
      archive: string,
      follows?: string,
    ) =>
      start(
        [
          "--archive-dir",
          root + "/" + archive,
          "--dir",
          root + "/" + disk,
          ...(follows ? ["--primary-url", new URL(follows).origin] : []),
        ],
        { listen: new URL(url).host },
      );
    const startReplica = () => launch(replica, "reader", "archive-a", writer);
    const schema = "CREATE TABLE payments(id INTEGER PRIMARY KEY)";
    const first = await launch(writer, "writer-a", "archive-a");
    let reader = await startReplica();
    await eventually(() => execute(writer, schema));
    await eventually(() => execute(replica, "INSERT INTO payments VALUES(1)"));
    await eventually(async () =>
      assert.deepEqual(
        (await execute(replica, "SELECT id FROM payments", { read: "replica" }))
          .result.rows,
        [[{ type: "integer", value: "1" }]],
      ),
    );
    await first.stop("SIGKILL");
    // The new deployment shares the URL, keys, credentials, SQL schema and prefix.
    const other = await launch(writer, "writer-b", "archive-b");
    await eventually(() => execute(writer, schema));
    const check = async () => {
      assert.equal((await fetch(replica + "/ready/primary")).status, 503);
      await assert.rejects(
        execute(replica, "INSERT INTO payments VALUES(2)"),
        /HTTP 503/,
      );
      await assert.rejects(
        execute(replica, "SELECT * FROM payments"),
        /HTTP 503/,
      );
      assert.deepEqual(
        (await execute(writer, "SELECT * FROM payments")).result.rows,
        [],
      );
    };
    await check();
    await reader.stop("SIGKILL");
    reader = await startReplica();
    await check();
    await other.stop("SIGKILL");
    const direct = await start(["--dir", root + "/direct"], {
      listen: new URL(writer).host,
    });
    await execute(writer, schema);
    await check();
    await direct.stop("SIGKILL");
    const original = await launch(writer, "writer-a", "archive-a");
    await eventually(() => execute(replica, "INSERT INTO payments VALUES(3)"));
    assert.deepEqual(
      (await execute(writer, "SELECT id FROM payments ORDER BY id")).result
        .rows,
      [[{ type: "integer", value: "1" }], [{ type: "integer", value: "3" }]],
    );
    await original.stop("SIGKILL");
    await reader.stop("SIGKILL");
  }, 60_000);

  test(
    "fixed writer keeps local commits during an outage and restores the backed-up prefix after disk loss",
    () =>
      withArchive(async (env, archive) => {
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
          assert.deepEqual(
            await ledger(replicaUrl, true, anchor),
            writerRows(1),
          ),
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
          assert.equal(await appliedRevision(replicaUrl), Number(replicated));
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
        await eventually(async () => {
          // A minimum-revision query can proxy to the primary. Its success
          // alone does not establish which receipt will survive on this disk.
          assert.equal(await appliedRevision(replicaUrl), Number(replicaTail));
          assert.deepEqual(
            await ledger(replicaUrl, true, replicaTail),
            writerRows(36),
          );
        });
        await replica.stop("SIGKILL");
        const lost = await write(37);
        await writer.stop("SIGKILL");
        await rm(pair.writerDisk, { recursive: true });
        assert.notEqual((await pair.recoverArchive().nothrow()).exitCode, 0);
        await assert.rejects(stat(pair.writerDisk + databasePath), {
          code: "ENOENT",
        });
        archive.access.available = true;
        await pair.recoverArchive();
        writer = await pair.startWriter();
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

        // Neither server is running. The replica has never seen the replacement,
        // so recovery must compare the two histories itself.
        await writer.stop("SIGKILL");
        const rejectedDestination = pair.writerDisk + "-rejected";
        const conflictMarker =
          pair.replicaDisk + databasePath + "/native-conflict";
        await assert.rejects(stat(conflictMarker), { code: "ENOENT" });
        const unmarked = await pair.recover(rejectedDestination).nothrow();
        assert.notEqual(unmarked.exitCode, 0);
        assert.match(
          unmarked.stderr.toString(),
          new RegExp(
            `conflicting commit histories at revision ${replicaTail}\\b`,
          ),
        );
        await assert.rejects(stat(rejectedDestination + databasePath), {
          code: "ENOENT",
        });

        // A follower with a different commit at the same revision must never
        // attach the new writer's suffix to its old history.
        writer = await pair.startWriter();
        replica = await pair.startReplica();
        const deadline = performance.now() + 60_000;
        for (;;) {
          const seen = await ledger(replicaUrl, true, newTail).catch(
            (error: Error) => {
              assert.match(error.message, /HTTP 503/);
              return undefined;
            },
          );
          if (seen) assert.deepEqual(seen, replacementRows);
          if (await Bun.file(conflictMarker).exists()) break;
          assert(
            performance.now() < deadline,
            "replica did not record the history conflict",
          );
          await Bun.sleep(250);
        }
        await replica.stop("SIGKILL");
        await writer.stop("SIGKILL");
        const rejected = await pair.recover(rejectedDestination).nothrow();
        assert.notEqual(rejected.exitCode, 0);
        assert.match(rejected.stderr.toString(), /quarantined/);
        await assert.rejects(stat(rejectedDestination + databasePath), {
          code: "ENOENT",
        });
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
      withArchive(async (env, archive) => {
        const pair = await fixedFixture(env);
        const writer = await pair.startWriter();
        const replica = await pair.startReplica();
        await eventually(() => execute(writer.url, "SELECT 1"));
        const table = await execute(
          writer.url,
          "CREATE TABLE payments(id INTEGER PRIMARY KEY, cents INTEGER)",
        );
        await waitForArchive(writer.url, Number(table.revision));
        await eventually(async () =>
          assert.equal(
            await appliedRevision(replica.url),
            Number(table.revision),
          ),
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
        // A minimum-revision read can be forwarded while this disk is catching up.
        // Exercise recovery from a revision reported as applied by this replica.
        await eventually(async () =>
          assert.equal(
            await appliedRevision(replica.url),
            Number(receipt.revision),
          ),
        );
        await writer.stop("SIGKILL");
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
        await replica.stop("SIGKILL");
        await rm(pair.writerDisk, { recursive: true });
        archive.access.available = true;
        // Independent deployments can share both the database key and the same
        // logical prefix. Only this replica's original archive is a valid source.
        await withArchive(async (otherEnv) => {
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
          assert.match(
            mismatched.stderr.toString(),
            /replica and archive belong to different sources/,
          );
          await assert.rejects(stat(pair.writerDisk + databasePath), {
            code: "ENOENT",
          });
        });
        // A completed restore can immediately serve its verified replica suffix on
        // a standalone writer, even if the archive is lost before its first boot.
        const standaloneDisk = pair.writerDisk + "-standalone";
        archive.access.available = false;
        // A permission failure cannot hide a newer archive tip. Choosing only
        // the authenticated local position is an explicit disaster recovery.
        assert.notEqual(
          (await pair.recover(standaloneDisk).nothrow()).exitCode,
          0,
        );
        await Bun.$`${binary} recover --offline --database main --storage-prefix shop --from-replica-dir ${pair.replicaDisk} --dir ${standaloneDisk}`
          .env({ LIMEBASE_ENCRYPTION_KEY: encryptionKey })
          .quiet();
        const standalone = await pair.startStandalone(standaloneDisk);
        await eventually(async () =>
          assert.deepEqual(
            (await execute(standalone.url, rows)).result.rows,
            expected,
          ),
        );
        await standalone.stop("SIGKILL");
        archive.access.available = true;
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
});
