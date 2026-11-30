import { expect, test } from "bun:test";
import {
  CreateBucketCommand,
  GetObjectCommand,
  HeadObjectCommand,
} from "@aws-sdk/client-s3";
import { mkdtemp } from "node:fs/promises";
import { arch, platform, release } from "node:os";
import { join } from "node:path";
import { decodeCommit, httpReceipt, repo, workspace } from "../fixtures";
import { execute, primaryOf, nodeAddresses } from "../cluster-scenarios";
import { storageConnection, storageScope } from "../storage";
import { waitForArchive } from "../archive-fixture";
import { withRustFS } from "./rustfs";
import { traceStorage } from "./cold-trace";

const runs = 30;
const lookup =
  "SELECT id, hex(substr(body, 8192, 1)) FROM catalog WHERE id=4096";

function summarize(values: number[]) {
  const sorted = values.toSorted((a, b) => a - b);
  const percentile = (p: number) =>
    +sorted[Math.ceil(sorted.length * p) - 1].toFixed(2);
  return {
    p50: percentile(0.5),
    p95: percentile(0.95),
    min: sorted[0],
    max: sorted.at(-1),
  };
}

test(
  "release cold-node indexed reads on local RustFS",
  () =>
    withRustFS(async (settings) => {
      const { client, env } = storageConnection(settings);
      const scope = storageScope(client, settings.bucket, "bench");
      const prefix = scope.prefix + "catalog";
      const { root, start } = await workspace(
        "cold-index",
        prefix,
        env,
        Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase"),
      );
      const [writer, ...addresses] = nodeAddresses(runs + 1);
      const clusterToken = "cluster-integration-test";
      const createNode = (url: string, cwd: string, childEnv = env) =>
        start(
          [
            "--s3",
            "--node-url",
            url,
            ...(url === writer ? [] : ["--writer-url", writer]),
          ],
          {
            listen: new URL(url).host,
            cwd,
            env: childEnv,
            replicationToken: clusterToken,
          },
        );
      const seeds: Awaited<ReturnType<typeof createNode>>[] = [];
      try {
        await client.send(new CreateBucketCommand({ Bucket: settings.bucket }));
        seeds.push(
          await createNode(writer, await mkdtemp(join(root, "writer-"))),
        );
        await primaryOf([writer]);
        const schema = await execute(
          writer,
          "CREATE TABLE catalog(id INTEGER PRIMARY KEY,body BLOB)",
        );
        // The next commit will start its own physical archive group.
        await waitForArchive(writer, Number(schema.revision));
        const { revision } = await execute(
          writer,
          "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096) " +
            "INSERT INTO catalog SELECT i,zeroblob(8192) FROM n",
        );
        if (revision === null)
          throw new Error("missing catalog commit revision");
        expect(
          JSON.stringify(
            (await execute(writer, "EXPLAIN QUERY PLAN " + lookup)).result.rows,
          ),
        ).toMatch(/SEARCH.*(PRIMARY KEY|rowid)/i);
        const expected = (await execute(writer, lookup)).result.rows;
        expect(expected).toEqual([
          [
            { type: "integer", value: "4096" },
            { type: "text", value: "00" },
          ],
        ]);
        await waitForArchive(writer, Number(revision));
        const object = await client.send(
          new GetObjectCommand({
            Bucket: settings.bucket,
            Key: prefix + "/commits/" + String(revision).padStart(20, "0"),
          }),
        );
        const record = decodeCommit(await object.Body!.transformToByteArray());
        const index = record.checkpoint?.index;
        if (!index?.block_hashes)
          throw new Error(
            "benchmark fixture requires a block-indexed checkpoint",
          );
        const totalBlocks = index.block_hashes.length / 32;
        expect(totalBlocks).toBeGreaterThan(2);
        const packKey = "index-blocks/" + httpReceipt(record.receipt).id;
        const pack = await client.send(
          new HeadObjectCommand({
            Bucket: settings.bucket,
            Key: prefix + "/" + packKey,
          }),
        );
        const packBytes = pack.ContentLength!;
        expect(Math.ceil(packBytes / 4099)).toBe(totalBlocks);
        await Promise.all(seeds.map((node) => node.stop("SIGKILL")));

        const samples: (ReturnType<
          Awaited<ReturnType<typeof traceStorage>>["snapshot"]
        > & {
          launchToRowMs: number;
          requestToRowMs: number;
          attempts: number;
        })[] = [];
        for (const url of addresses) {
          const cwd = await mkdtemp(join(root, "cold-"));
          const trace = await traceStorage(
            settings.endpoint,
            "/" + settings.bucket + "/" + prefix + "/",
            { key: packKey, size: packBytes },
          );
          const childEnv = {
            ...env,
            LIMEBASE_STORAGE_ENDPOINT: trace.endpoint,
          };
          let node: Awaited<ReturnType<typeof createNode>> | undefined;
          try {
            const launched = performance.now();
            node = await createNode(url, cwd, childEnv);
            let attempts = 0;
            const deadline = performance.now() + 20_000;
            for (;;) {
              attempts++;
              try {
                const requested = performance.now();
                const reply = await execute(url, lookup, {
                  read: "replica",
                  minimum: revision,
                });
                const received = performance.now();
                const traffic = trace.snapshot();
                expect(reply.result.rows).toEqual(expected);
                // The replica is also replaying archived commits on its disk.
                // Assert that the SQL path reads only the relevant ranges and
                // report all concurrent background I/O separately.
                expect(traffic.queryIndexBlocksRead).toBeGreaterThan(0);
                expect(traffic.queryIndexBlocksRead).toBeLessThan(totalBlocks);
                expect(traffic.queryBytes).toBeLessThan(index.len / 4);
                expect(traffic.queryRounds).toBeGreaterThan(0);
                expect(traffic.queryIndexGets).toBeGreaterThan(0);
                expect(traffic.queryImageGets).toBeGreaterThan(0);
                expect(traffic.queryBulkBytes).toBe(0);
                samples.push({
                  launchToRowMs: +(received - launched).toFixed(3),
                  requestToRowMs: +(received - requested).toFixed(3),
                  attempts,
                  ...traffic,
                });
                break;
              } catch (error) {
                if (
                  !(error instanceof Error) ||
                  !error.message.startsWith("HTTP 503:") ||
                  performance.now() >= deadline
                )
                  throw error;
                await Bun.sleep(3);
              }
            }
          } finally {
            try {
              await node?.stop("SIGKILL");
            } finally {
              await trace.stop();
            }
          }
        }
        const keys = Object.keys(
          samples[0],
        ) as (keyof (typeof samples)[number])[];
        const summary = Object.fromEntries(
          keys.map((k) => [k, summarize(samples.map((sample) => sample[k]))]),
        );
        console.log(
          JSON.stringify(
            {
              backend: settings.backend,
              protocol: "HTTP",
              runs,
              platform: platform(),
              architecture: arch(),
              osRelease: release(),
              sslCertFile: Boolean(env.SSL_CERT_FILE),
              checkpointBytes: index.len,
              totalIndexBlocks: totalBlocks,
              indexPackBytes: packBytes,
              summary,
              samples,
            },
            null,
            2,
          ),
        );
      } finally {
        try {
          await Promise.all(seeds.map((node) => node.stop("SIGKILL")));
          await scope.clean();
        } finally {
          client.destroy();
        }
      }
    }),
  600_000,
);
