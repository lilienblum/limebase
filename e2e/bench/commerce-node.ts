import assert from "node:assert/strict";
import { join } from "node:path";
import {
  clusterWorkspace,
  nodeAddresses,
  waitForBucketSync,
} from "../cluster-scenarios";
import { authToken, eventually, repo } from "../fixtures";
import { runCommerce } from "./commerce";
import { query } from "./workload";

export const binary =
  Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
export const timeout =
  (Bun.env.COMMERCE_RETAINED_RESTARTS === "1" ? 60 : 20) * 60_000;

type Node = { url: string; stop: (signal: NodeJS.Signals) => Promise<void> };

export async function measure(
  backend: string,
  start: (emptyDisk?: boolean) => Promise<Node>,
  addedStorageRttMs = 0,
  waitForBackup = false,
) {
  const addedRttMs = Number(Bun.env.LIMEBASE_BENCH_HTTP_DELAY_MS ?? 0);
  assert(Number.isFinite(addedRttMs) && addedRttMs >= 0, "invalid HTTP delay");
  const ack = Bun.env.LIMEBASE_BENCH_COMMIT_DURABILITY ?? "local";
  assert(
    ack === "local" || (ack === "bucket" && waitForBackup),
    "invalid commit durability for this backend",
  );
  let node = await start();
  let pipeline = node.url + "/v1/pipeline";
  const bucketAck = ack === "bucket";
  const proxy =
    addedRttMs || bucketAck
      ? Bun.serve({
          hostname: "127.0.0.1",
          port: 0,
          async fetch(request) {
            const headers = new Headers(request.headers);
            if (bucketAck) headers.set("x-limebase-durability", "bucket");
            const response = await fetch(pipeline, {
              method: "POST",
              headers,
              body: await request.arrayBuffer(),
            });
            if (addedRttMs) await Bun.sleep(addedRttMs);
            return response;
          },
        })
      : undefined;
  try {
    let drainMs = 0;
    let emptyDiskBrowse:
      { launchToResponseMs: number; firstRequestMs: number } | undefined;
    const result = await runCommerce({
      url: proxy ? new URL("/v1/pipeline", proxy.url).href : pipeline,
      token: authToken,
      freshConnections: Bun.env.COMMERCE_FRESH_CONNECTIONS === "1",
      restartBeforeRequest:
        Bun.env.COMMERCE_RETAINED_RESTARTS === "1"
          ? async (revision) => {
              if (waitForBackup) await waitForBucketSync(node.url, revision);
              await node.stop("SIGKILL");
              const launch = performance.now();
              node = await start();
              pipeline = node.url + "/v1/pipeline";
              return {
                url: proxy ? new URL("/v1/pipeline", proxy.url).href : pipeline,
                readyMs: performance.now() - launch,
              };
            }
          : undefined,
      afterVerification: async (revision, browseSql) => {
        if (waitForBackup) {
          const since = performance.now();
          await waitForBucketSync(node.url, revision);
          drainMs = Math.round(performance.now() - since);
        }
        await node.stop("SIGKILL");
        const launch = performance.now();
        node = await start(true);
        pipeline = node.url + "/v1/pipeline";
        if (waitForBackup) {
          const since = performance.now();
          const result = await query(
            proxy ? proxy.url.origin : node.url,
            browseSql,
            {
              args: [0, 1000],
            },
          );
          const done = performance.now();
          assert.equal(result.rows.length, 5);
          emptyDiskBrowse = {
            launchToResponseMs: done - launch,
            firstRequestMs: done - since,
          };
        }
        assert.deepEqual(
          (await query(node.url, "PRAGMA integrity_check")).rows,
          [["ok"]],
        );
        return proxy ? new URL("/v1/pipeline", proxy.url).href : pipeline;
      },
    });
    console.log(
      JSON.stringify({
        backend,
        addedRttMs,
        ...(bucketAck && { commitDurability: "bucket" }),
        addedStorageRttMs,
        drainMs,
        emptyDiskBrowse,
        ...result,
      }),
    );
  } finally {
    await proxy?.stop(true);
    await node.stop("SIGKILL");
  }
}

export async function measureBucket(
  backend: string,
  env: NodeJS.ProcessEnv,
  prefix: string,
  storageDelay = 0,
) {
  const cluster = await clusterWorkspace("commerce", [], env, prefix, binary);
  const [original, replacement] = nodeAddresses(2);
  await measure(
    backend,
    async (emptyDisk = false) => {
      const node = await cluster.startNode(emptyDisk ? replacement : original);
      await eventually(async () => {
        assert.equal((await fetch(node.url + "/ready/leader")).status, 204);
      }, 120_000);
      return node;
    },
    storageDelay,
    true,
  );
}
