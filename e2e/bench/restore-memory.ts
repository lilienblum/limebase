import assert from "node:assert/strict";
import { test } from "bun:test";
import { join } from "node:path";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { waitForArchive } from "../archive-fixture";
import { withRustFS } from "./rustfs";
import { storageConnection } from "../storage";
import { execute } from "../cluster-scenarios";
import { fixedFixture } from "../fixed-fixture";
import { encryptionKey, eventually, repo } from "../fixtures";

// Only measure the separate production restore process. The storage fixture and
// subsequent SQL verification run outside its RSS measurement.
const measure = `import json,resource,subprocess,sys,time
t=time.monotonic()
subprocess.run(sys.argv[1:],check=True,stdout=sys.stderr)
rss=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(json.dumps(dict(elapsedMs=round((time.monotonic()-t)*1000),
    peakRssBytes=rss*(1 if sys.platform=="darwin" else 1024))))`;

for (const rows of [256, 1024]) {
  test(
    `empty-disk restore of ${rows / 8} MiB catalog`,
    () =>
      withRustFS(async (settings) => {
        const { env, client } = storageConnection(settings);
        try {
          await client.send(
            new CreateBucketCommand({ Bucket: settings.bucket }),
          );
        } finally {
          client.destroy();
        }
        const candidate =
          Bun.env.LIMEBASE_BENCH_BINARY ??
          join(repo, "target/release/limebase");
        const pair = await fixedFixture(env, candidate);
        const writer = await pair.startWriter();
        const select =
          "SELECT count(*),sum(length(body)),hex(substr(body,-32)) FROM catalog WHERE id=(SELECT max(id) FROM catalog)";
        const totals = "SELECT count(*),sum(length(body)) FROM catalog";
        const expected = await (async () => {
          try {
            await eventually(() => execute(writer.url, "SELECT 1"));
            const receipt = await execute(
              writer.url,
              `CREATE TABLE catalog AS WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<${rows}) SELECT i AS id, randomblob(131072) AS body FROM n`,
              { timeoutMs: 120_000 },
            );
            await waitForArchive(writer.url, Number(receipt.revision));
            return [
              (await execute(writer.url, select)).result.rows,
              (await execute(writer.url, totals)).result.rows,
            ];
          } finally {
            await writer.stop("SIGKILL");
          }
        })();
        for (const [label, binary] of [
          ["before", Bun.env.LIMEBASE_BENCH_BASELINE],
          ["after", candidate],
        ]) {
          if (!binary) continue;
          const directory = pair.writerDisk + "-" + label;
          const output =
            await Bun.$`python3 -c ${measure} ${binary} recover --s3 --storage-prefix shop --node-url ${pair.writerUrl} --cluster-local-dir ${directory}`
              .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
              .quiet()
              .text();
          const stats = JSON.parse(output.trim());
          const verified = await pair.startWriter(directory);
          try {
            await eventually(async () =>
              assert.deepEqual(
                (await execute(verified.url, select)).result.rows,
                expected[0],
              ),
            );
            assert.deepEqual(
              (await execute(verified.url, totals)).result.rows,
              expected[1],
            );
          } finally {
            await verified.stop("SIGKILL");
          }
          console.log(
            "RESTORE_MEMORY",
            JSON.stringify({ catalogMiB: rows / 8, build: label, ...stats }),
          );
        }
      }),
    300_000,
  );
}
