import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { clusterWorkspace, nodeAddresses } from "../cluster-scenarios";
import { meteredBucket } from "../cold-recovery";
import { authToken, eventually, repo, workspace } from "../fixtures";
import { storageConnection } from "../storage";
import { runCommerce } from "./commerce";
import { withRustFS } from "./rustfs";
import { query } from "./workload";

const binary =
  Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
const timeout = 20 * 60_000;

type Node = { url: string; stop: (signal: NodeJS.Signals) => Promise<void> };

async function measure(
  backend: string,
  start: () => Promise<Node>,
  addedStorageRttMs = 0,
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
    const result = await runCommerce({
      url: proxy ? new URL("/v1/pipeline", proxy.url).href : pipeline,
      token: authToken,
      afterVerification: async () => {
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
      JSON.stringify({ backend, addedRttMs, addedStorageRttMs, ...result }),
    );
  } finally {
    await proxy?.stop(true);
    await node.stop("SIGKILL");
  }
}

test(
  "commerce on standalone local disk",
  async () => {
    const local = await workspace("commerce", "app", Bun.env, binary);
    await measure("Standalone local disk", () =>
      local.start(["--data-dir", join(local.root, "store")]),
    );
  },
  timeout,
);

test(
  "commerce on an elected RustFS leader",
  () =>
    withRustFS(async (settings) => {
      const { client, env } = storageConnection(settings);
      try {
        await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
        const addedStorageRttMs = Number(
          Bun.env.LIMEBASE_TEST_BUCKET_DELAY_MS ?? 0,
        );
        if (addedStorageRttMs !== 0) {
          env.LIMEBASE_STORAGE_ENDPOINT = meteredBucket(
            settings.endpoint,
          ).endpoint;
        }
        const cluster = await clusterWorkspace("commerce", [], env, "", binary);
        const addresses = nodeAddresses(2);
        await measure(
          settings.backend + " leader",
          async () => {
            // A new node address also selects an empty local replica directory.
            const node = await cluster.startNode(addresses.shift()!);
            await eventually(async () => {
              assert.equal(
                (await fetch(node.url + "/ready/leader")).status,
                204,
              );
            }, 60_000);
            return node;
          },
          addedStorageRttMs,
        );
      } finally {
        client.destroy();
      }
    }),
  timeout,
);
