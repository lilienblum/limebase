// bun e2e/bench/statement-cache.ts target/release/limebase [other-binary ...]
import assert from "node:assert/strict";
import { resolve } from "node:path";
import { createClient } from "@libsql/client";
import { authToken, workspace } from "../helpers/workspace";
import {
  customerOrdersSql,
  load,
  readCustomer,
  rowsPerRequest,
  seed,
  verifyCustomerOrders,
} from "./shopping";

const binaries = Bun.argv.slice(2);
assert(binaries.length, "pass at least one server binary");
console.log("binary,workload,requests_per_sec,p95_ms,misses,evictions");
for (const binary of binaries) {
  await using room = await workspace("cache", null, Bun.env, resolve(binary));
  const { origin } = await room.start([]);
  const stats = async () => {
    const r = await fetch(origin + "/v1/statement-cache", {
      headers: { authorization: `Bearer ${authToken}` },
    });
    if (r.status === 404) return null; // Baselines without cache counters.
    assert.equal(r.status, 200);
    return r.json();
  };

  // Use one reader so that each distinct projection returns to the same cache.
  for (const workload of [1, 16, 17, 32, 80, "mixed"] as const) {
    const db = createClient({
      url: `${origin}/sql/orders${workload}/`,
      authToken,
      concurrency: 1,
    });
    try {
      await seed(db);
      const read = async (i: number) => {
        // The mixed workload sends 80% hot reads and 20% one-off projections.
        const shape =
          workload === "mixed" ? (i % 5 === 0 ? i + 1 : 0) : i % workload;
        const name = `order_${shape}`;
        const sql = customerOrdersSql.replace(
          "SELECT id",
          `SELECT id AS ${name}`,
        );
        const buyer = readCustomer(i);
        const result = await db.execute({ sql, args: [buyer, rowsPerRequest] });
        verifyCustomerOrders(result.rows, buyer);
        assert.equal(result.columns[0], name);
      };
      const warmup = await load(320, 1, read);
      assert.equal(warmup.rejected.length, 0);
      const before = await stats();
      const timed = await load(2048, 1, (i) => read(i + 320));
      const after = await stats();
      assert.equal(timed.rejected.length, 0);
      console.log(
        [
          binary,
          workload,
          timed.requests_per_sec.toFixed(1),
          timed.p95_ms.toFixed(3),
          after && before ? after.misses - before.misses : "",
          after && before ? after.evictions - before.evictions : "",
        ].join(","),
      );
    } finally {
      db.close();
    }
  }
}
