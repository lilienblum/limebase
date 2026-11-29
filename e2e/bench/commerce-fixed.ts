// cargo build -p limebase-server --release && bun test ./e2e/bench/commerce-fixed.ts
import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { appliedRevision, execute } from "../cluster-scenarios";
import { authToken, eventually, workspace } from "../fixtures";
import { fixedFixture } from "../fixed-fixture";
import { waitForArchive, withQuorumArchive } from "../quorum-fixture";
import { runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";

const load = {
  rounds: 3 as const,
  checkoutWriters: [16],
  ordersPerWriterRound: 4096,
};

function report(mode: string, result: Awaited<ReturnType<typeof runCommerce>>) {
  const [m] = result.measurements;
  assert.equal(result.verification.passed, true);
  assert.equal(m.rejectedBusy, 0);
  assert.equal(m.samples, load.rounds * load.ordersPerWriterRound);
  console.log(
    JSON.stringify({
      mode,
      writers: m.concurrency,
      orders: m.samples,
      busyRetries: m.busyRetries,
      ordersPerSecond: m.opsPerSecond,
      p95Ms: m.p95Ms,
      elapsedSeconds: m.elapsedSeconds,
      roundOpsPerSecond: m.roundOpsPerSecond,
    }),
  );
}

test(
  "shopping on local disk",
  async () => {
    const ws = await workspace("fixed-local-control", "shop", Bun.env, binary);
    const node = await ws.start(["--data-dir", join(ws.root, "data")]);
    try {
      report(
        "local-disk",
        await runCommerce({
          url: node.url,
          token: authToken,
          ...load,
        }),
      );
    } finally {
      await node.stop("SIGKILL");
    }
  },
  timeout,
);

for (const disconnected of [false, true]) {
  const mode = disconnected ? "fixed-disconnected" : "fixed-connected";
  test(
    "shopping on " + mode,
    () =>
      withQuorumArchive(async (env, archive) => {
        const pair = await fixedFixture(env, binary);
        const writer = await pair.startWriter();
        let replica = await pair.startReplica();
        try {
          await eventually(() => execute(writer.url, "SELECT 1"));
          const marker = await execute(
            writer.url,
            "CREATE TABLE control(id INTEGER PRIMARY KEY)",
          );
          assert(marker.revision);
          await waitForArchive(writer.url, Number(marker.revision));
          await eventually(() =>
            execute(replica.url, "SELECT id FROM control", {
              read: "replica",
              minimum: marker.revision!,
            }),
          );
          if (disconnected) {
            await replica.stop("SIGKILL");
            archive.access.available = false;
          }
          let archiveAtLastAck: number | null = null;
          let replicaAtLastAck: number | null = null;
          const result = await runCommerce({
            url: writer.url,
            token: authToken,
            ...load,
            async onPhase({ state, round }) {
              if (state !== "end" || round !== load.rounds) return;
              [archiveAtLastAck, replicaAtLastAck] = await Promise.all([
                pair.backupStatus().then((status) => status.archived_revision),
                disconnected
                  ? Number(marker.revision)
                  : appliedRevision(replica.url),
              ]);
            },
            async afterVerification(lastCommit, _browseSql, tables) {
              const start = performance.now();
              if (disconnected) {
                assert.equal(
                  (await pair.backupStatus()).archived_revision,
                  Number(marker.revision),
                );
                archive.access.available = true;
                replica = await pair.startReplica();
              }
              const [archiveMs, replicaMs] = await Promise.all([
                eventually(
                  async () => {
                    const status = await pair.backupStatus();
                    assert((status.archived_revision ?? 0) >= lastCommit);
                  },
                  300_000,
                  250,
                ).then(() => Math.round(performance.now() - start)),
                eventually(
                  () =>
                    execute(replica.url, "SELECT id FROM control", {
                      read: "replica",
                      minimum: String(lastCommit),
                    }),
                  300_000,
                  100,
                ).then(() => Math.round(performance.now() - start)),
              ]);
              console.log(
                JSON.stringify({
                  mode,
                  lastCommit,
                  archivedRevisionAfterTiming: archiveAtLastAck,
                  replicaRevisionAfterTiming: replicaAtLastAck,
                  catchUpAfterLedgerCheckMs: {
                    archive: archiveMs,
                    replica: replicaMs,
                  },
                }),
              );
              for (const [table, ordering] of [
                [tables.customers, "id"],
                [tables.products, "id"],
                [tables.orders, "id"],
                [tables.lines, "order_id,product_id"],
              ]) {
                // Compare every cell in a deterministic order before cleanup drops the fixture.
                for (let offset = 0; ; offset += 512) {
                  const sql = `SELECT * FROM ${table} ORDER BY ${ordering} LIMIT 512 OFFSET ${offset}`;
                  const [source, copy] = await Promise.all([
                    execute(writer.url, sql),
                    execute(replica.url, sql, {
                      read: "replica",
                      minimum: String(lastCommit),
                    }),
                  ]);
                  assert.deepEqual(copy.result.rows, source.result.rows);
                  if (source.result.rows.length < 512) break;
                }
              }
            },
          });
          report(mode, result);
        } finally {
          await Promise.all([writer.stop("SIGKILL"), replica.stop("SIGKILL")]);
        }
      }),
    timeout,
  );
}
