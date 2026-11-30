import assert from "node:assert/strict";
import { join } from "node:path";
import { waitForArchive } from "../archive-fixture";
import { clusterWorkspace, nodeAddresses } from "../cluster-scenarios";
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
  verifyEmptyDiskBrowse = false,
) {
  const addedRttMs = Number(Bun.env.LIMEBASE_BENCH_HTTP_DELAY_MS ?? 0);
  assert(Number.isFinite(addedRttMs) && addedRttMs >= 0, "invalid HTTP delay");
  let node = await start();
  const pipelineUrl = () => node.url + "/v1/pipeline";
  const proxy = addedRttMs
    ? Bun.serve({
        hostname: "127.0.0.1",
        port: 0,
        async fetch(request) {
          const response = await fetch(pipelineUrl(), {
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
    let emptyDiskBrowse:
      { launchToResponseMs: number; firstRequestMs: number } | undefined;
    const result = await runCommerce({
      url: proxy ? new URL("/v1/pipeline", proxy.url).href : pipelineUrl(),
      token: authToken,
      freshConnections: Bun.env.COMMERCE_FRESH_CONNECTIONS === "1",
      restartBeforeRequest:
        Bun.env.COMMERCE_RETAINED_RESTARTS === "1"
          ? async () => {
              await node.stop("SIGKILL");
              const launch = performance.now();
              node = await start();
              return {
                url: proxy
                  ? new URL("/v1/pipeline", proxy.url).href
                  : pipelineUrl(),
                readyMs: performance.now() - launch,
              };
            }
          : undefined,
      afterVerification: async (revision, browseSql) => {
        if (verifyEmptyDiskBrowse) await waitForArchive(node.url, revision);
        await node.stop("SIGKILL");
        const launch = performance.now();
        node = await start(true);
        if (verifyEmptyDiskBrowse) {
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
        return proxy ? new URL("/v1/pipeline", proxy.url).href : pipelineUrl();
      },
    });
    console.log(
      JSON.stringify({
        backend,
        addedRttMs,
        addedStorageRttMs,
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
  const [writer] = nodeAddresses(1);
  await measure(
    backend,
    async (emptyDisk = false) => {
      const cwd = emptyDisk
        ? cluster.nodeDir(writer) + "-replacement"
        : cluster.nodeDir(writer);
      if (emptyDisk) await cluster.recover(writer, cwd);
      const node = await cluster.startNode(writer, { cwd });
      await eventually(async () => {
        assert.equal((await fetch(node.url + "/ready/primary")).status, 204);
      }, 120_000);
      return node;
    },
    storageDelay,
    true,
  );
}
