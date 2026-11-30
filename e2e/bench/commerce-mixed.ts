import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { withArchive } from "../archive-fixture";
import { appliedRevision } from "../cluster-scenarios";
import { authToken, eventually, workspace } from "../fixtures";
import { fixedFixture } from "../fixed-fixture";
import { runCommerce } from "./commerce";
import { withLibsqlWriter } from "./libsql-replica";
import { binary, timeout } from "./commerce-node";

const pipeline = (origin: string) => origin + "/v2/pipeline";
const sqld = Bun.env.LIBSQL_BENCH_BINARY;

test.skipIf(!sqld)(
  "mixed shopping on local libSQL",
  () =>
    withLibsqlWriter(sqld!, async ({ writerUrl, settings }) => {
      const result = await runCommerce({
        url: pipeline(writerUrl),
        mixedLocal: { requireWriteReceipts: false },
      });
      console.log(
        JSON.stringify({ backend: "libSQL", ...settings, ...result }),
      );
    }),
  timeout,
);

test(
  "mixed shopping on standalone Limebase",
  async () => {
    const ws = await workspace("mixed-commerce", "shop", Bun.env, binary);
    const node = await ws.start(["--data-dir", join(ws.root, "local")]);
    const result = await runCommerce({
      url: pipeline(node.url),
      token: authToken,
      mixedLocal: { requireWriteReceipts: true },
    });
    console.log(JSON.stringify({ backend: "Limebase standalone", ...result }));
  },
  timeout,
);

test(
  "mixed shopping with replication and backup",
  () =>
    withArchive(async (env) => {
      const pair = await fixedFixture(env, binary);
      const writer = await pair.startWriter();
      const replica = await pair.startReplica();
      try {
        await eventually(
          async () => assert((await fetch(writer.url + "/ready/primary")).ok),
          60_000,
        );
        const archiveRevision = async () =>
          (await pair.backupStatus()).archived_revision;
        const replicaRevision = () => appliedRevision(replica.url);
        const waitFor = async (
          readRevision: () => Promise<number | null>,
          target: number,
          start: number,
        ) => {
          await eventually(
            async () => assert(((await readRevision()) ?? -1) >= target),
            300_000,
            100,
          );
          return performance.now() - start;
        };
        const lag: {
          round: number;
          concurrency: number;
          lastCommit: number;
          backupBehind: number;
          replicaBehind: number;
          backupMs: number;
          replicaMs: number;
        }[] = [];
        const result = await runCommerce({
          url: pipeline(writer.url),
          token: authToken,
          mixedLocal: {
            requireWriteReceipts: true,
            replicaUrl: pipeline(replica.url + "/replica"),
          },
          async onPhase({ state, round, concurrency, lastCommit }) {
            const start = performance.now();
            if (state === "start") {
              await Promise.all([
                waitFor(archiveRevision, lastCommit, start),
                waitFor(replicaRevision, lastCommit, start),
              ]);
              return;
            }
            const [archived, applied] = await Promise.all([
              archiveRevision(),
              replicaRevision(),
            ]);
            assert(archived !== null && applied !== null);
            const [backupMs, replicaMs] = await Promise.all([
              waitFor(archiveRevision, lastCommit, start),
              waitFor(replicaRevision, lastCommit, start),
            ]);
            lag.push({
              round,
              concurrency,
              lastCommit,
              backupBehind: lastCommit - archived,
              replicaBehind: lastCommit - applied,
              backupMs,
              replicaMs,
            });
          },
        });
        console.log(
          JSON.stringify({
            backend: "Limebase with replica and RustFS",
            lag,
            ...result,
          }),
        );
      } finally {
        await Promise.all([writer.stop("SIGKILL"), replica.stop("SIGKILL")]);
      }
    }),
  timeout,
);
