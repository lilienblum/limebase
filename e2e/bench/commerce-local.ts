import { join } from "node:path";
import { test } from "bun:test";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { meteredBucket } from "../storage-gateway";
import { workspace } from "../fixtures";
import { storageConnection } from "../storage";
import { binary, measure, measureBucket, timeout } from "./commerce-node";
import { withRustFS } from "./rustfs";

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
  "commerce on a fixed writer backed up to RustFS",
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
        await measureBucket(
          settings.backend + " primary",
          env,
          "",
          addedStorageRttMs,
        );
      } finally {
        client.destroy();
      }
    }),
  timeout,
);
