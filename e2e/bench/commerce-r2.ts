import { onTestFinished, test } from "bun:test";
import { cloudSettings, storageConnection, storageScope } from "../storage";
import { measureBucket, timeout } from "./commerce-node";

test(
  "commerce on an R2 leader with a local journal",
  async () => {
    const settings = cloudSettings("Cloudflare R2");
    const { client, env } = storageConnection(settings);
    const scope = storageScope(client, settings.bucket, "bench");
    onTestFinished(async () => {
      try {
        await scope.clean();
      } finally {
        client.destroy();
      }
    }, 120_000);
    await measureBucket(settings.backend, env, scope.prefix);
  },
  timeout,
);
