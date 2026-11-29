// LIMEBASE_DOCKER_BINARY=/absolute/path/to/linux/limebase bun test ./e2e/bench/commerce-docker.ts
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "bun:test";
import { execute } from "../cluster-scenarios";
import { withDockerQuorum } from "../docker-quorum";
import { authToken, eventually } from "../fixtures";
import {
  balancedSqlUrl,
  quorumStatus,
  waitForArchive,
} from "../quorum-fixture";
import { runCommerce } from "./commerce";

test(
  "three Docker voters recover the entire shopping ledger on an empty replacement while the archive is offline",
  async () => {
    const binary = Bun.env.LIMEBASE_DOCKER_BINARY;
    assert(binary, "set LIMEBASE_DOCKER_BINARY to a Linux release executable");
    await withDockerQuorum(binary, async (cluster) => {
      const live = new Set(cluster.nodes.map((n) => n.url));
      const app = balancedSqlUrl(live);
      const writer = await cluster.writer();
      await eventually(async () => {
        for (const n of cluster.nodes) await execute(n.url, "SELECT 1");
      }, 60_000);
      const initial = await execute(
        writer.url,
        "CREATE TABLE failover_probe(id INTEGER PRIMARY KEY)",
      );
      assert(initial.revision);
      await waitForArchive(writer.url, Number(initial.revision));
      await cluster.blockArchive();

      const record = (id: number) =>
        eventually(
          async () => {
            // A lost reply may have committed this ID. Each retry is idempotent.
            const write = await execute(
              app,
              `INSERT INTO failover_probe VALUES (${id}) ON CONFLICT DO NOTHING`,
              { timeoutMs: 2000 },
            );
            if (write.result.affected_row_count === 1) {
              assert.match(write.revision ?? "", /^\d+$/);
            } else {
              const confirmed = await execute(
                app,
                `SELECT id FROM failover_probe WHERE id=${id}`,
                { timeoutMs: 2000 },
              );
              assert.deepEqual(confirmed.result.rows, [
                [{ type: "integer", value: String(id) }],
              ]);
            }
          },
          60_000,
          25,
        );
      const ms = (start: number) => +(performance.now() - start).toFixed(1);
      const timings: Record<string, number> = {};
      let ledger: { table: string; rows: number; sha256: string }[] = [];
      const results = await runCommerce({
        url: app + "/v1/pipeline",
        token: authToken,
        afterVerification: async (_revision, _query, tables) => {
          async function snapshot(url: string, replica = false) {
            const contents = [];
            for (const [table, name] of Object.entries(tables)) {
              const order = table === "lines" ? "order_id, product_id" : "id";
              const { result } = await execute(
                url,
                `SELECT * FROM ${name} ORDER BY ${order}`,
                { read: replica ? "replica" : undefined },
              );
              assert(result.rows.length > 0);
              contents.push({
                table,
                rows: result.rows.length,
                sha256: createHash("sha256")
                  .update(JSON.stringify(result.rows))
                  .digest("hex"),
              });
            }
            return contents;
          }
          ledger = await snapshot(app);
          await record(1);
          const failed = await cluster.writer();
          const retired = (await quorumStatus(failed.url)).node_id;
          const lostAt = performance.now();
          await cluster.kill(failed);
          live.delete(failed.url);
          await record(2);
          timings.firstWriteAfterWriterKillMs = ms(lostAt);
          assert.deepEqual(await snapshot(app), ledger);

          await cluster.destroyDisk(failed);
          const launch = performance.now();
          await cluster.start(failed, retired);
          // Require final three-way membership, a fresh voter identity and the
          // complete local replica before adding the replacement back to ingress.
          await eventually(async () => {
            const states = await Promise.all(
              cluster.nodes.map((n) => quorumStatus(n.url)),
            );
            const ids = states.map((s) => s.node_id).sort((a, b) => a - b);
            assert.equal(new Set(ids).size, 3);
            assert(!ids.includes(retired));
            for (const state of states) assert.deepEqual(state.voters, [ids]);
          }, 180_000);
          timings.emptyLaunchToThreeVotersMs = ms(launch);
          await eventually(async () => {
            const probe = await execute(
              failed.url,
              "SELECT id FROM failover_probe ORDER BY id",
              { read: "replica" },
            );
            assert.deepEqual(
              probe.result.rows.map((r: [{ value: string }]) => r[0].value),
              ["1", "2"],
            );
            assert.deepEqual(await snapshot(failed.url, true), ledger);
          }, 180_000);
          timings.emptyLaunchToRedundancyAndVerifiedReplicaMs = ms(launch);
          live.add(failed.url);
          await record(3);
          const elected = await cluster.writer();
          const second =
            elected === failed
              ? cluster.nodes.find((n) => n !== failed)!
              : elected;
          const secondLoss = performance.now();
          await cluster.kill(second);
          live.delete(second.url);
          await record(4);
          timings.firstWriteAfterSecondKillMs = ms(secondLoss);
          assert.deepEqual(await snapshot(app), ledger);
          const probe = await execute(
            app,
            "SELECT id FROM failover_probe ORDER BY id",
          );
          assert.deepEqual(
            probe.result.rows.map((r: [{ value: string }]) => r[0].value),
            ["1", "2", "3", "4"],
          );
          return app + "/v1/pipeline";
        },
      });
      assert(results.verification.recoveredStateVerified);
      console.log(
        JSON.stringify({
          backend: "three Linux containers on one Docker host",
          configuredVoters: 3,
          liveVotersDuringShopping: 3,
          archive: "RustFS stopped",
          timings,
          ledger,
          ...results,
        }),
      );
      const degraded = await runCommerce({
        url: app + "/v1/pipeline",
        token: authToken,
      });
      assert(degraded.verification.passed);
      console.log(
        JSON.stringify({
          backend: "three Linux containers on one Docker host",
          configuredVoters: 3,
          liveVotersDuringShopping: 2,
          archive: "RustFS stopped",
          ...degraded,
        }),
      );
    });
  },
  20 * 60_000,
);
