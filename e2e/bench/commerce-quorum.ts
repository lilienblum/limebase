import assert from "node:assert/strict";
import { test } from "bun:test";
import { execute } from "../cluster-scenarios";
import { authToken, eventually } from "../fixtures";
import { quorumFixture, withQuorumArchive } from "../quorum-fixture";
import { query } from "./workload";
import { runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";

test(
  "shopping through a quorum with the archive unavailable",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env, binary);
      let leader = await cluster.readyLeader();
      const live = new Set(cluster.voters);
      archive.access.available = false;
      await execute(
        leader,
        "CREATE TABLE failover_probe(id INTEGER PRIMARY KEY)",
      );
      for (const voters of [3, 2]) {
        const url = leader + "/v1/pipeline";
        let interruptionMs: number | undefined;
        const results = await runCommerce({
          url,
          token: authToken,
          readyReplica: async (catalogQuery) => {
            const node = [...live].find((voter) => voter !== leader)!;
            const follower = node + "/replica";
            await eventually(async () => {
              const ready = await fetch(node + "/ready/local", {
                signal: AbortSignal.timeout(2000),
              });
              assert.equal(
                ready.status,
                204,
                "waiting for the follower's local snapshot",
              );
              const result = await query(follower, catalogQuery, {
                args: [0, 1000],
              });
              assert.equal(result.rows.length, 5);
            }, 60_000);
            return follower + "/v1/pipeline";
          },
          afterVerification: async () => {
            if (voters === 2) return;
            const since = performance.now();
            await cluster.kill(leader);
            live.delete(leader);
            leader = await cluster.readyLeader();
            await execute(leader, "INSERT INTO failover_probe VALUES (1)");
            interruptionMs = performance.now() - since;
            return leader + "/v1/pipeline";
          },
        });
        assert(results.verification.passed);
        console.log(
          JSON.stringify({
            backend: "three-node Limebase on loopback",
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
