import { test } from "bun:test";
import assert from "node:assert/strict";
import { join } from "node:path";
import { waitForArchive } from "../archive-fixture";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import {
  appliedRevision,
  clusterWorkspace,
  primaryOf,
  nodeAddresses,
} from "../cluster-scenarios";
import { eventually, repo } from "../fixtures";
import { storageConnection } from "../storage";
import { withRustFS } from "./rustfs";
import { scenario, setup } from "./scenario";
import { query, summarize, underLoad } from "./workload";

const writers = 8;
const readers = 2;
const seconds = Number(Bun.env.LIMEBASE_BENCH_SECONDS ?? "60");
assert(
  Number.isInteger(seconds) &&
    seconds >= 10 &&
    seconds <= 600 &&
    seconds % 10 === 0,
  "LIMEBASE_BENCH_SECONDS must be a multiple of 10 from 10 through 600",
);
const durationMs = seconds * 1000;
// Keep the receipt uniqueness check and exact latency samples bounded on long runs.
const maxTransactions = 1_000_000;
const batchSize = Bun.env.LIMEBASE_BENCH_ORDERS_PER_TRANSACTION ?? "1";
assert(
  batchSize === "1" || batchSize === "8",
  "LIMEBASE_BENCH_ORDERS_PER_TRANSACTION must be 1 or 8",
);
const ordersPerTransaction = Number(batchSize);
const insertOrders =
  "INSERT INTO orders(id, user_id, total_cents, status) VALUES " +
  Array(ordersPerTransaction).fill("(?, ?, ?, 'pending')").join(", ");
const seedOrders = scenario.userCount * scenario.ordersPerUser;
const latestOrder =
  "SELECT id FROM orders WHERE user_id = ? ORDER BY id DESC LIMIT 1";

// Each writer places orders for a different user. The deterministic primary key
// lets the replacement verify every acknowledged order and its original inputs.
function orderId(worker: number, sequence: number) {
  return seedOrders + 1 + worker + (sequence - 1) * writers;
}

async function verifyOrders(cold: string, acknowledged: number[]) {
  let verified = 0;
  let last = seedOrders;
  for (;;) {
    const { rows } = await query(
      cold,
      "SELECT id, user_id, total_cents, status FROM orders WHERE id > ? ORDER BY id LIMIT 256",
      { args: [last] },
    );
    for (const [id, userId, cents, status] of rows) {
      assert(typeof id === "number" && id > last);
      const worker = (id - seedOrders - 1) % writers;
      const sequence = Math.floor((id - seedOrders - 1) / writers) + 1;
      assert(sequence <= acknowledged[worker]);
      assert.deepEqual(
        [userId, cents, status],
        [worker + 1, 1000 + sequence, "pending"],
      );
      verified++;
      last = id;
    }
    if (rows.length < 256) break;
  }
  assert.equal(
    verified,
    acknowledged.reduce((total, n) => total + n, 0),
  );
  return verified;
}

test(
  "sustained order writes with concurrent replica reads and empty-disk recovery",
  () =>
    withRustFS(async (settings) => {
      const { client, env } = storageConnection(settings);
      try {
        await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
      } finally {
        client.destroy();
      }
      const binary =
        Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
      const { startNode, recover, nodeDir } = await clusterWorkspace(
        "sustained",
        [],
        env,
        "",
        binary,
      );
      const [primary, replica] = nodeAddresses(2);
      const nodes = [
        await startNode(primary),
        await startNode(replica, { writerUrl: primary }),
      ];
      await primaryOf([primary]);
      for (const sql of setup) await query(primary, sql);
      await eventually(async () => {
        const read = await query(replica, latestOrder, {
          local: true,
          args: [1],
        });
        assert.deepEqual(read.rows, [[scenario.ordersPerUser]]);
      });

      const acknowledgedOrders = Array<number>(writers).fill(0);
      const writeStart = Array<number | undefined>(writers);
      const readSequence = Array<number>(readers).fill(0);
      const receipts = new Set<string>();
      let tip = 0n;
      const writesPer10s = Array<number>(durationMs / 10_000).fill(0);
      const samples = {
        writeWithRetries: [] as number[],
        replicaRead: [] as number[],
      };
      let busyRetries = 0;
      let errors = 0;
      const start = performance.now();
      let lastAck = start;
      let elapsedSeconds: number;
      try {
        elapsedSeconds = await underLoad(
          async (worker) => {
            const now = performance.now();
            if (worker >= writers) {
              const reader = worker - writers;
              const userId =
                1 + ((readSequence[reader]++ * readers + reader) % writers);
              const { rows } = await query(replica, latestOrder, {
                local: true,
                args: [userId],
              });
              const id = rows[0]?.[0];
              assert(typeof id === "number");
              const sequence = (id - orderId(userId - 1, 1)) / writers + 1;
              assert(
                id === userId * scenario.ordersPerUser ||
                  (sequence > 0 && sequence % ordersPerTransaction === 0),
              );
              samples.replicaRead.push(performance.now() - now);
              // Limit reader arrivals so the workload remains write-heavy.
              await Bun.sleep(100);
              return;
            }

            const started = (writeStart[worker] ??= now);
            const args: number[] = [];
            for (let i = 1; i <= ordersPerTransaction; i++) {
              const sequence = acknowledgedOrders[worker] + i;
              args.push(orderId(worker, sequence), worker + 1, 1000 + sequence);
            }
            try {
              const result = await query(replica, insertOrders, { args });
              assert.equal(result.changed, ordersPerTransaction);
              assert(result.revision && !receipts.has(result.revision));
              assert(
                receipts.size < maxTransactions,
                "transaction sample limit reached",
              );
              receipts.add(result.revision);
              const revision = BigInt(result.revision);
              if (revision > tip) tip = revision;
            } catch (error) {
              if (
                !(error instanceof Error) ||
                !error.message.startsWith("SQLITE_BUSY:")
              )
                throw error;
              busyRetries++;
              return;
            }
            const end = performance.now();
            lastAck = end;
            const window = Math.floor((end - start) / 10_000);
            if (window < writesPer10s.length) writesPer10s[window]++;
            samples.writeWithRetries.push(end - started);
            writeStart[worker] = undefined;
            acknowledgedOrders[worker] += ordersPerTransaction;
          },
          writers + readers,
          durationMs,
        );
      } catch (error) {
        errors++;
        console.error("Load failed", {
          acknowledgedOrders,
          busyRetries,
          errors,
          writesPer10s,
        });
        throw error;
      }
      assert(acknowledgedOrders.every((n) => n > 0));
      assert(samples.replicaRead.length > 0);
      await eventually(
        async () => {
          assert(BigInt((await appliedRevision(replica)) ?? 0) >= tip);
        },
        120_000,
        10,
      );
      const latest = await query(replica, latestOrder, {
        local: true,
        minimum: String(tip),
        args: [1],
      });
      assert.deepEqual(latest.rows, [[orderId(0, acknowledgedOrders[0])]]);
      const replicaCatchUpMs = performance.now() - lastAck;
      await waitForArchive(primary, Number(tip));
      await Promise.all(nodes.map((node) => node.stop("SIGKILL")));
      const boot = performance.now();
      const cwd = nodeDir(primary) + "-replacement";
      await recover(primary, cwd);
      const replacement = await startNode(primary, { cwd });
      try {
        await primaryOf([primary]);
        const recoveredOrders = await verifyOrders(primary, acknowledgedOrders);
        assert.equal(recoveredOrders, receipts.size * ordersPerTransaction);
        const startupToVerifiedOrdersMs = performance.now() - boot;
        const integrity = await query(primary, "PRAGMA integrity_check");
        assert.deepEqual(integrity.rows, [["ok"]]);
        console.log(
          JSON.stringify(
            {
              backend: settings.backend,
              writers,
              readers,
              ordersPerTransaction,
              durationMs,
              elapsedSeconds,
              acknowledgedTransactions: receipts.size,
              recoveredOrders,
              busyRetries,
              errors,
              writesPer10s,
              commitsPerSecond: receipts.size / elapsedSeconds,
              verifiedOrdersPerSecond: recoveredOrders / elapsedSeconds,
              milliseconds: summarize(samples),
              replicaCatchUpMs,
              startupToVerifiedOrdersMs,
            },
            null,
            2,
          ),
        );
      } finally {
        await replacement.stop("SIGKILL");
      }
    }),
  durationMs + 300_000,
);
