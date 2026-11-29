import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { execute, nodeAddresses } from "./cluster-scenarios";
import {
  buildTestServer,
  eventually,
  recoverWriter,
  workspace,
} from "./fixtures";
import { waitForArchive } from "./archive-fixture";
import { withR2FaultGateway } from "./r2-fault-gateway";

buildTestServer();

test(
  "a named fixed writer acknowledges offline and restores its archived ledger from R2",
  () =>
    withR2FaultGateway("fixed", 180, async (env, bucket, prefix) => {
      const ws = await workspace("fixed-r2", prefix, env);
      const [url] = nodeAddresses(1);
      const base = url + "/databases/payments";
      const start = (disk: string) =>
        ws.start(
          [
            "--database",
            "payments",
            "--s3",
            "--node-url",
            url,
            "--cluster-local-dir",
            join(ws.root, disk),
          ],
          {
            listen: new URL(url).host,
            replicationToken: "cluster-integration-test",
          },
        );
      const writer = await start("original");
      try {
        await eventually(() => execute(base, "SELECT 1"));
        const schema = await execute(
          base,
          "CREATE TABLE ledger(id INTEGER PRIMARY KEY, cents INTEGER)",
        );
        await waitForArchive(base, Number(schema.revision));
        bucket.access.available = false;
        const payment = await execute(
          base,
          "INSERT INTO ledger VALUES (1,375),(2,-375)",
        );
        await eventually(() => assert(bucket.totals.denied > 0));
        bucket.access.available = true;
        await waitForArchive(base, Number(payment.revision));
      } finally {
        await writer.stop("SIGKILL");
      }
      await recoverWriter(
        url,
        join(ws.root, "empty"),
        ["--s3", "--database", "payments", "--storage-prefix", prefix],
        env,
      );
      const replacement = await start("empty");
      try {
        await eventually(async () => {
          const { result } = await execute(
            base,
            "SELECT cents FROM ledger ORDER BY id",
          );
          assert.deepEqual(
            result.rows.map(([cell]: [{ value: string }]) =>
              Number(cell.value),
            ),
            [375, -375],
          );
        }, 90_000);
      } finally {
        await replacement.stop("SIGKILL");
      }
    }),
  180_000,
);
