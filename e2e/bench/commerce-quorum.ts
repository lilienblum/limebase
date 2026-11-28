import assert from "node:assert/strict";
import { test } from "bun:test";
import { execute } from "../cluster-scenarios";
import { authToken, eventually } from "../fixtures";
import {
  balancedSqlUrl,
  quorumFixture,
  withQuorumArchive,
} from "../quorum-fixture";
import { query } from "./workload";
import { isLoopback, runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";

test(
  "shopping through a quorum with the archive unavailable",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env, binary);
      const initialLeader = await cluster.readyLeader();
      const live = new Set(cluster.voters);
      const app = balancedSqlUrl(live);
      const url = app + "/v1/pipeline";
      archive.access.available = false;
      await eventually(async () => {
        for (let n = 0; n < live.size; n++) await execute(app, "SELECT 1");
      }, 60_000);
      await execute(app, "CREATE TABLE failover_probe(id INTEGER PRIMARY KEY)");
      for (const voters of [3, 2]) {
        let interruptionMs: number | undefined;
        const results = await runCommerce({
          url,
          token: authToken,
          readyReplica: async (catalogQuery) => {
            const replica = app + "/replica";
            await eventually(async () => {
              for (let n = 0; n < live.size; n++) {
                const result = await query(replica, catalogQuery, {
                  args: [0, 1000],
                });
                assert.equal(result.rows.length, 5);
              }
            }, 60_000);
            return replica + "/v1/pipeline";
          },
          afterVerification: async () => {
            if (voters === 2) return;
            const since = performance.now();
            await cluster.kill(initialLeader);
            live.delete(initialLeader);
            await eventually(
              () =>
                execute(app, "INSERT OR IGNORE INTO failover_probe VALUES (1)"),
              60_000,
            );
            interruptionMs = performance.now() - since;
            return url;
          },
        });
        assert(results.verification.passed);
        console.log(
          JSON.stringify({
            backend: "three-node Limebase on loopback",
            ingress: "one application URL, round robin across live nodes",
            liveVoters: voters,
            archive: "blocked",
            interruptionMs,
            ...results,
          }),
        );
      }
    }),
  timeout,
);

const libsql = Bun.env.COMMERCE_LIBSQL_URL;
test.skipIf(!libsql)(
  "native libSQL through the same shopping proxy",
  async () => {
    const target = new URL(libsql!);
    assert(
      isLoopback(target),
      "the native libSQL control must run on loopback",
    );
    const app = balancedSqlUrl(new Set([target.origin]));
    const results = await runCommerce({ url: app + "/v2/pipeline" });
    assert(results.verification.passed);
    console.log(
      JSON.stringify({ backend: "native libSQL on loopback", ...results }),
    );
  },
  timeout,
);
