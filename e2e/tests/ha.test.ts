import { test } from "bun:test";
import { binary, buildTestServer, repo } from "../helpers/fixtures";
import { withRustFS } from "../helpers/rustfs-container";

buildTestServer();

test("Raft failover, concurrent SQL recovery and idle retention", async () => {
  await Bun.$`python3 scripts/test-ha.py`
    .env({ ...Bun.env, LIMEBASE_BIN: binary })
    .cwd(repo);
}, 240_000);

test("Raft SQL recovery and full-only KV backups on RustFS", async () => {
  await withRustFS(async (env) => {
    await Bun.$`python3 scripts/test-ha.py --rustfs`
      .env({ ...env, LIMEBASE_BIN: binary })
      .cwd(repo);
  });
}, 240_000);
