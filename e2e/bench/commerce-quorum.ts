import assert from "node:assert/strict";
import { test } from "bun:test";
import {
  balancedSqlUrl,
  quorumFixture,
  withQuorumArchive,
} from "../quorum-fixture";
import { measureFailover } from "./commerce-failover";
import { isLoopback, runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";

test(
  "shopping through a quorum with the archive unavailable",
  () =>
    withQuorumArchive(async (env, archive) => {
      const cluster = await quorumFixture(env, binary);
      await cluster.readyLeader();
      archive.access.available = false;
      await measureFailover(
        "three-node Limebase on loopback",
        "quorum",
        cluster.voters,
        () => cluster.readyLeader(),
        cluster.kill,
      );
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
