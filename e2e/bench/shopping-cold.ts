import assert from "node:assert/strict";
import { join } from "node:path";
import { Field, Type } from "protobufjs";
import { appliedRevision, execute, nodeAddresses } from "../cluster-scenarios";
import { eventually, workspace } from "../fixtures";
import type { meteredBucket } from "../storage-gateway";

// Read the current object directly once, outside the cold SQL timing, so a
// correct result from a stale root followed by canonical replay is observable.
async function rootTip(env: NodeJS.ProcessEnv) {
  const s3 = new Bun.S3Client({
    bucket: env.LIMEBASE_STORAGE_BUCKET,
    region: env.LIMEBASE_STORAGE_REGION,
    endpoint: env.LIMEBASE_STORAGE_ENDPOINT,
    accessKeyId: env.LIMEBASE_STORAGE_ACCESS_KEY_ID,
    secretAccessKey: env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY,
  });
  const file = s3.file("shop/archive/read-snapshot");
  if (!(await file.exists())) return null;
  const signed = new Uint8Array(await file.arrayBuffer());
  const meta = new Type("ReadSnapshot")
    .add(new Field("checkpoint", 3, "uint64"))
    .add(new Field("tip", 5, "uint64"));
  const decoded = meta.toObject(meta.decode(signed.subarray(32)), {
    longs: Number,
  });
  assert(Number.isSafeInteger(decoded.tip));
  return {
    tip: Number(decoded.tip),
    checkpoint: Number(decoded.checkpoint),
    bytes: signed.length,
  };
}

export async function readColdOrder(
  env: NodeJS.ProcessEnv,
  archive: ReturnType<typeof meteredBucket>,
  primary: { url: string; signal: (signal: NodeJS.Signals) => void },
  binary: string,
  revision: number,
) {
  const orders = await execute(
    primary.url,
    "SELECT name FROM sqlite_schema WHERE type='table' AND name GLOB 'shop_*_orders'",
  );
  assert.equal(orders.result.rows.length, 1);
  const table = orders.result.rows[0][0].value;
  assert(/^shop_[0-9a-f]{32}_orders$/.test(table));
  const sql = `SELECT id,customer_id,total FROM ${table} ORDER BY id DESC LIMIT 1`;
  const expected = (await execute(primary.url, sql)).result.rows;
  assert.equal(expected.length, 1);
  const root = await rootTip(env);
  const [replica] = nodeAddresses(1);
  const room = await workspace("shopping-cold", "shop", env, binary);
  primary.signal("SIGSTOP");
  try {
    const before = { ...archive.totals };
    const start = performance.now();
    const node = await room.start(
      [
        "--s3",
        "--node-url",
        replica,
        "--cluster-local-dir",
        join(room.root, "cold"),
        "--writer-url",
        primary.url,
      ],
      {
        listen: new URL(replica).host,
        replicationToken: "cluster-integration-test",
      },
    );
    try {
      const listening = performance.now();
      const response = await eventually(
        () =>
          execute(replica, sql, {
            read: "replica",
            minimum: String(revision),
          }),
        50_000,
        50,
      );
      assert.deepEqual(response.result.rows, expected);
      const end = performance.now();
      const after = { ...archive.totals };
      const applied = await appliedRevision(replica);
      console.log(
        JSON.stringify({
          stage: "shopping-fresh-disk",
          revision,
          root,
          applied,
          launchToRowMs: end - start,
          listenToRowMs: end - listening,
          requests: after.requests - before.requests,
          receivedBytes: after.received - before.received,
          commitGets: after.commitGets - before.commitGets,
          readSnapshotGets: after.readSnapshotGets - before.readSnapshotGets,
        }),
      );
    } finally {
      await node.stop("SIGKILL");
    }
  } finally {
    primary.signal("SIGCONT");
  }
}
