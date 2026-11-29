import assert from "node:assert/strict";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { withRustFS } from "./bench/rustfs";
import { meteredBucket } from "./storage-gateway";
import { eventually } from "./fixtures";
import { storageConnection } from "./storage";

const token = "cluster-integration-test";

export async function waitForArchive(leader: string, revision: number) {
  assert(Number.isSafeInteger(revision) && revision > 0);
  await eventually(async () => {
    const reply = await fetch(leader + "/cluster/v1/status?brief=true", {
      headers: { authorization: "Bearer " + token },
      signal: AbortSignal.timeout(2000),
    });
    assert.equal(reply.status, 200);
    assert((await reply.json()).archived_revision >= revision);
  }, 120_000);
}

export function withArchive(
  run: (
    env: NodeJS.ProcessEnv,
    archive: ReturnType<typeof meteredBucket>,
  ) => Promise<void>,
) {
  return withRustFS(async (settings) => {
    const { env, client } = storageConnection(settings);
    try {
      await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
      const archive = meteredBucket(settings.endpoint);
      env.LIMEBASE_STORAGE_ENDPOINT = archive.endpoint;
      await run(env, archive);
    } finally {
      client.destroy();
    }
  });
}
