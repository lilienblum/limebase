import assert from "node:assert/strict";
import { execute } from "../cluster-scenarios";
import { authToken, eventually } from "../fixtures";
import { balancedSqlUrl } from "../quorum-fixture";
import { query } from "./workload";
import { runCommerce } from "./commerce";

export async function measureFailover(
  backend: string,
  authority: "quorum" | "R2",
  members: string[],
  findWriter: () => Promise<string>,
  kill: (writer: string) => Promise<void>,
) {
  const live = new Set(members);
  const app = balancedSqlUrl(live);
  const url = app + "/v1/pipeline";
  await eventually(async () => {
    for (let n = 0; n < live.size; n++) await execute(app, "SELECT 1");
  }, 60_000);
  await execute(app, "CREATE TABLE failover_probe(id INTEGER PRIMARY KEY)");
  for (const servers of [members.length, members.length - 1]) {
    let interruptionMs: number | undefined;
    const results = await runCommerce({
      url,
      token: authToken,
      onPhase:
        Bun.env.LIMEBASE_TEST_LOGS === "1"
          ? ({ state, phase, concurrency, round }) =>
              console.error(
                "shopping",
                servers,
                state,
                phase,
                concurrency,
                round,
              )
          : undefined,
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
        if (servers < members.length) return;
        const writer = await findWriter();
        const since = performance.now();
        await kill(writer);
        live.delete(writer);
        await eventually(
          () => execute(app, "INSERT OR IGNORE INTO failover_probe VALUES (1)"),
          60_000,
        );
        interruptionMs = performance.now() - since;
        const probe = await execute(app, "SELECT id FROM failover_probe");
        assert.deepEqual(probe.result.rows, [
          [{ type: "integer", value: "1" }],
        ]);
        return url;
      },
    });
    assert(results.verification.passed);
    console.log(
      JSON.stringify({
        backend,
        ingress: "one application URL, round robin across live nodes",
        configuredServers: members.length,
        liveServers: servers,
        authority,
        ...(authority === "quorum" && {
          liveVoters: servers,
          archive: "blocked",
        }),
        interruptionMs,
        ...results,
      }),
    );
  }
}
