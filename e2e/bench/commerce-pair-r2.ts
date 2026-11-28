import assert from "node:assert/strict";
import { test } from "bun:test";
import {
  clusterWorkspace,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "../cluster-scenarios";
import { cloudSettings, storageConnection, storageScope } from "../storage";
import { binary } from "./commerce-node";
import { measureFailover } from "./commerce-failover";

test(
  "two servers and the surviving writer on real R2",
  async () => {
    const settings = cloudSettings("Cloudflare R2");
    const { client, env } = storageConnection(settings);
    const scope = storageScope(client, settings.bucket, "bench");
    const cluster = await clusterWorkspace(
      "pair",
      [],
      env,
      scope.prefix,
      binary,
    );
    const urls = nodeAddresses(2);
    const nodes = new Map<
      string,
      Awaited<ReturnType<typeof cluster.startNode>>
    >();
    try {
      for (const url of urls) nodes.set(url, await cluster.startNode(url));
      await waitForMembers(await leaderOf(urls), urls);
      await measureFailover(
        "two servers with synchronous R2",
        "R2",
        urls,
        () => leaderOf(urls),
        async (url) => {
          const node = nodes.get(url);
          assert(node);
          await node.stop("SIGKILL");
          nodes.delete(url);
        },
      );
    } finally {
      try {
        await Promise.all(
          Array.from(nodes.values(), (node) => node.stop("SIGKILL")),
        );
        await scope.clean();
        console.log("Verified empty R2 benchmark prefix", scope.prefix);
      } finally {
        client.destroy();
      }
    }
  },
  45 * 60_000,
);
