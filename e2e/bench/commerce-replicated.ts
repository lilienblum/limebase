import assert from "node:assert/strict";
import { test } from "bun:test";
import { waitForArchive, withArchive } from "../archive-fixture";
import { appliedRevision } from "../cluster-scenarios";
import { eventually } from "../fixtures";
import { fixedFixture } from "../fixed-fixture";
import { runReplicatedShopping } from "./replicated-load";
import { readColdOrder } from "./shopping-cold";
import { binary, timeout } from "./commerce-node";
import { withLibsqlReplica } from "./libsql-replica";

const sqld = Bun.env.LIBSQL_BENCH_BINARY;
const measureDisk = Bun.env.LIMEBASE_BENCH_DISK_GROWTH === "1";
const fixedClients = Bun.env.LIMEBASE_BENCH_SHOPPERS
  ? Number(Bun.env.LIMEBASE_BENCH_SHOPPERS)
  : undefined;

async function allocatedKiB(directory: string) {
  const output = await Bun.$`du -sk ${directory}`.quiet().text();
  const size = Number(output.trim().split(/\s+/)[0]);
  assert(Number.isSafeInteger(size) && size > 0);
  return size;
}

test.skipIf(!sqld)(
  "mixed shopping with a native libSQL writer and replica",
  async () => {
    await withLibsqlReplica(sqld!, async (pair) => {
      await runReplicatedShopping(
        "libSQL",
        pair.writerUrl,
        pair.replicaUrl,
        pair.waitApplied,
      );
    });
  },
  timeout,
);

test(
  "mixed shopping with a Limebase writer and replica",
  () =>
    withArchive(async (env, archive) => {
      const pair = await fixedFixture(env, binary);
      const writer = await pair.startWriter();
      const replica = await pair.startReplica();
      let archiveAtSeed = { ...archive.totals };
      const waitApplied = (revision: number) =>
        eventually(
          async () =>
            assert(((await appliedRevision(replica.url)) ?? 0) >= revision),
          120_000,
        );
      async function sampleDisk(stage: string, revision: number) {
        const [primaryKiB, replicaKiB] = await Promise.all(
          [pair.writerDisk, pair.replicaDisk].map(allocatedKiB),
        );
        console.log(
          JSON.stringify({ stage, revision, primaryKiB, replicaKiB }),
        );
      }
      try {
        await eventually(async () =>
          assert((await fetch(writer.url + "/ready/primary")).ok),
        );
        const cleanupRevision = await runReplicatedShopping(
          "Limebase",
          writer.url,
          replica.url,
          waitApplied,
          {
            async afterSeed(seed) {
              await waitForArchive(writer.url, seed);
              if (measureDisk) {
                archiveAtSeed = { ...archive.totals };
                await sampleDisk("seeded", seed);
              } else archive.access.available = false;
            },
            async afterOrders(revision, lastAckMs) {
              if (!measureDisk) return;
              await waitForArchive(writer.url, revision);
              const lastAckToObservedArchiveMs = performance.now() - lastAckMs;
              await sampleDisk("live-ledger", revision);
              await Bun.sleep(12_000);
              await sampleDisk("live-ledger-after-12s", revision);
              console.log(
                JSON.stringify({
                  stage: "shopping-archive",
                  revision,
                  lastAckToObservedArchiveMs,
                  requests: archive.totals.requests - archiveAtSeed.requests,
                  sentBytes: archive.totals.sent - archiveAtSeed.sent,
                  receivedBytes:
                    archive.totals.received - archiveAtSeed.received,
                  commitPuts:
                    archive.totals.commitPuts - archiveAtSeed.commitPuts,
                  confirmationPuts:
                    archive.totals.confirmationPuts -
                    archiveAtSeed.confirmationPuts,
                  seedReadSnapshotPuts: archiveAtSeed.readSnapshotPuts,
                  seedReadSnapshotPutBytes: archiveAtSeed.readSnapshotPutBytes,
                  readSnapshotPuts:
                    archive.totals.readSnapshotPuts -
                    archiveAtSeed.readSnapshotPuts,
                  readSnapshotPutBytes:
                    archive.totals.readSnapshotPutBytes -
                    archiveAtSeed.readSnapshotPutBytes,
                }),
              );
              if (Bun.env.LIMEBASE_BENCH_SHOPPING_COLD === "1") {
                await readColdOrder(env, archive, writer, binary, revision);
              }
            },
          },
          fixedClients,
        );
        if (measureDisk) {
          assert(
            cleanupRevision,
            "missing receipt for shopping table teardown",
          );
          await waitApplied(cleanupRevision);
          await waitForArchive(writer.url, cleanupRevision);
          await Bun.sleep(12_000);
          await sampleDisk("after-teardown-12s", cleanupRevision);
        }
      } finally {
        archive.access.available = true;
        await Promise.all([replica.stop("SIGKILL"), writer.stop("SIGKILL")]);
      }
    }),
  timeout,
);
