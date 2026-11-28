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
export const timeout = 20 * 60_000;

type Node = { url: string; stop: (signal: NodeJS.Signals) => Promise<void> };

export async function measure(
  backend: string,
  start: () => Promise<Node>,
  addedStorageRttMs = 0,
  waitForBackup = false,
) {
  const addedRttMs = Number(Bun.env.LIMEBASE_BENCH_HTTP_DELAY_MS ?? 0);
  assert(Number.isFinite(addedRttMs) && addedRttMs >= 0, "invalid HTTP delay");
  let node = await start();
  let pipeline = node.url + "/v1/pipeline";
  const proxy = addedRttMs
    ? Bun.serve({
        hostname: "127.0.0.1",
        port: 0,
        async fetch(request) {
          const response = await fetch(pipeline, {
            method: "POST",
            headers: request.headers,
            body: await request.arrayBuffer(),
          });
          await Bun.sleep(addedRttMs);
          return response;
        },
      })
    : undefined;
  try {
    let drainMs = 0;
    const result = await runCommerce({
      url: proxy ? new URL("/v1/pipeline", proxy.url).href : pipeline,
      token: authToken,
      afterVerification: async (revision) => {
        if (waitForBackup) {
          const since = performance.now();
          await waitForBucketSync(node.url, revision);
          drainMs = Math.round(performance.now() - since);
        }
        await node.stop("SIGKILL");
        node = await start();
        pipeline = node.url + "/v1/pipeline";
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
        addedStorageRttMs,
        drainMs,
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
  const addresses = nodeAddresses(2);
  await measure(
    backend,
    async () => {
      // A new address selects an empty local replica directory for recovery.
      const node = await cluster.startNode(addresses.shift()!);
      await eventually(async () => {
        assert.equal((await fetch(node.url + "/ready/leader")).status, 204);
      }, 120_000);
      return node;
    },
    storageDelay,
    true,
  );
}
