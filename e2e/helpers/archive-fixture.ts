import assert from "node:assert/strict";
import { withRustFS } from "./rustfs-container";
import { meteredBucket } from "./storage-gateway";
import { authToken, eventually } from "./workspace";

export async function waitForArchive(primary: string, revision: number) {
  assert(Number.isSafeInteger(revision) && revision > 0);
  await eventually(async () => {
    const reply = await fetch(primary + "/cluster/v1/status", {
      headers: { authorization: "Bearer " + authToken },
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
  return withRustFS(async (env, endpoint) => {
    await using archive = meteredBucket(endpoint);
    env.LIMEBASE_STORAGE_ENDPOINT = archive.endpoint;
    await run(env, archive);
  });
}
