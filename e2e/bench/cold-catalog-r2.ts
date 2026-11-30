import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { Reader } from "protobufjs";
import { waitForArchive } from "../archive-fixture";
import { appliedRevision, execute, nodeAddresses } from "../cluster-scenarios";
import { eventually, repo, workspace } from "../fixtures";
import { withR2FaultGateway } from "../r2-fault-gateway";
import type { StorageSettings } from "../storage";
import { withRustFS } from "./rustfs";

const trials = 6;

function checkedSnapshot(packed: Uint8Array, revision: number) {
  const r = Reader.create(packed.subarray(32));
  let checkpoint = 0,
    tip = 0;
  while (r.pos < r.len) {
    const tag = r.uint32();
    if (tag === 3 << 3) checkpoint = Number(r.uint64());
    else if (tag === 5 << 3) tip = Number(r.uint64());
    else r.skipType(tag & 7);
  }
  assert.equal(tip, revision);
  assert.equal(
    checkpoint,
    revision,
    "fixture requires a full checkpoint at its tip",
  );
  return packed;
}

async function measureColdCatalog(settings?: StorageSettings) {
  const layout = Bun.env.LIMEBASE_BENCH_COLD_LAYOUT ?? "catalog";
  assert(
    ["catalog", "empty-first", "core-first", "external-index"].includes(layout),
  );
  assert(
    layout === "catalog" || settings,
    "layout experiments require local RustFS",
  );
  const external = layout === "external-index";
  const posts = external ? 12288 : 6144;
  const authors = external ? 32768 : 1024;
  const emptyTables = Array.from(
    { length: 8 },
    (_, i) => `CREATE TABLE irrelevant_${i}(id INTEGER PRIMARY KEY)`,
  );
  const binary =
    Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
  let latestSnapshot: Uint8Array | undefined;
  await withR2FaultGateway(
    "cold-catalog",
    700,
    async (env, r2, prefix) => {
      const [primary, replica] = nodeAddresses(2);
      const current = await workspace("cold-catalog", prefix, env, binary);
      const baseline = Bun.env.LIMEBASE_BENCH_BASELINE
        ? await workspace(
            "cold-catalog-baseline",
            prefix,
            env,
            Bun.env.LIMEBASE_BENCH_BASELINE,
          )
        : undefined;
      const startWriter = (build: typeof current) =>
        build.start(
          [
            "--s3",
            "--node-url",
            primary!,
            "--cluster-local-dir",
            join(current.root, "primary"),
          ],
          {
            listen: new URL(primary!).host,
            replicationToken: "cluster-integration-test",
          },
        );
      let writer = await startWriter(baseline ?? current);
      try {
        await eventually(() => execute(primary!, "SELECT 1"), 60_000);
        let { baton } = await execute(primary!, "BEGIN IMMEDIATE");
        for (const sql of [
          ...(layout === "empty-first" ? emptyTables : []),
          "CREATE TABLE authors(id INTEGER PRIMARY KEY,name TEXT NOT NULL)",
          "CREATE TABLE posts(id INTEGER PRIMARY KEY,author_id INTEGER NOT NULL,title TEXT NOT NULL,body BLOB NOT NULL)",
          "CREATE INDEX posts_by_author ON posts(author_id,id DESC)",
          ...(layout === "core-first" ? emptyTables : []),
          `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<${authors}) INSERT INTO authors SELECT i,printf('author-%d',i) FROM n`,
          `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<${posts}) INSERT INTO posts SELECT i,1+(i*37)%${authors},printf('post-%d',i),CAST(printf('%0896x',i) AS BLOB) FROM n`,
        ])
          ({ baton } = await execute(primary!, sql, { baton }));
        const { revision: tip } = await execute(primary!, "COMMIT", { baton });
        assert(tip);
        await waitForArchive(primary!, Number(tip));
        const snapshot = () =>
          eventually(async () => {
            assert(latestSnapshot);
            return checkedSnapshot(latestSnapshot, Number(tip));
          }, 30_000);
        const first = await snapshot();
        let candidate = first;
        if (baseline) {
          // Use each writer's real envelope for the same immutable checkpoint.
          await writer.stop();
          latestSnapshot = undefined;
          writer = await startWriter(current);
          candidate = await snapshot();
        }
        const formats = { baseline: first, current: candidate };
        const imageBytes = Math.max(
          ...r2.calls
            .filter(
              (c) =>
                c.status === 200 &&
                c.method === "PUT" &&
                c.key.startsWith("images/"),
            )
            .map((c) => c.sentBytes),
        );
        assert(
          imageBytes > posts * 896,
          "fixture payload must be in the checkpoint",
        );
        writer.signal("SIGSTOP");
        const all: { kind: string; build: string; ranges: number }[] = [];
        const snapshotUrl = new URL(
          `/${env.LIMEBASE_STORAGE_BUCKET}/${prefix}/archive/read-snapshot`,
          r2.endpoint,
        );
        let published = "current";
        for (let round = 0; round < trials; round++) {
          for (const joinAuthor of round % 2 ? [true, false] : [false, true]) {
            const id =
              1 +
              Math.round(
                ((posts - 1) * (((round * 5 + 3) % trials) + 1)) / (trials + 1),
              );
            const query = joinAuthor
              ? `SELECT p.id,p.title,a.name FROM posts p JOIN authors a ON a.id=p.author_id WHERE p.id=${id}`
              : `SELECT id,title,hex(substr(body,-8)) FROM posts WHERE id=${id}`;
            const expected = joinAuthor
              ? [
                  String(id),
                  "post-" + id,
                  "author-" + (1 + ((id * 37) % authors)),
                ]
              : [
                  String(id),
                  "post-" + id,
                  Buffer.from(id.toString(16).padStart(8, "0"))
                    .toString("hex")
                    .toUpperCase(),
                ];
            const arms = baseline ? [baseline, current] : [current];
            if ((round + Number(joinAuthor)) % 2) arms.reverse();
            for (const setup of arms) {
              const build = setup === current ? "current" : "baseline";
              const envelope = formats[build];
              if (published !== build) {
                const reply = await fetch(snapshotUrl, {
                  method: "PUT",
                  body: Buffer.from(envelope),
                });
                assert.equal(
                  reply.status,
                  200,
                  "could not publish benchmark arm's signed envelope",
                );
                await reply.arrayBuffer();
                published = build;
              }
              const startAt = r2.calls.length;
              const t = performance.now();
              const dir = join(setup.root, `empty-${round}-${joinAuthor}`);
              const node = await setup.start(
                [
                  "--s3",
                  "--node-url",
                  replica!,
                  "--writer-url",
                  primary!,
                  "--cluster-local-dir",
                  dir,
                ],
                {
                  listen: new URL(replica!).host,
                  replicationToken: "cluster-integration-test",
                },
              );
              try {
                const ready = performance.now();
                let attempts = 0,
                  requestStart = ready;
                const response: Awaited<ReturnType<typeof execute>> =
                  await eventually(
                    async () => {
                      attempts++;
                      requestStart = performance.now();
                      return execute(node.url, query, {
                        read: "replica",
                        minimum: tip,
                        timeoutMs: 60_000,
                      });
                    },
                    75_000,
                    25,
                  );
                const end = performance.now();
                assert.deepEqual(
                  response.result.rows.map((r: { value: string }[]) =>
                    r.map((c) => c.value),
                  ),
                  [expected],
                );
                assert.equal(
                  (await appliedRevision(node.url)) ?? 0,
                  0,
                  "query ran after replay",
                );
                const calls = r2.calls
                  .slice(startAt)
                  .filter((c) => c.start < end);
                assert(
                  calls.some(
                    (c) =>
                      c.key === "archive/read-snapshot" &&
                      c.status === 200 &&
                      c.bytes === envelope.length,
                  ),
                  "reader must download its build's signed envelope",
                );
                assert(
                  !calls.some((c) => c.key.startsWith("commits/")),
                  "cold read fell back to canonical history discovery",
                );
                const data = calls.filter((c) => c.key.startsWith("images/"));
                assert(data.every((c) => c.sql && c.status === 206 && c.range));
                if (build === "current") {
                  if (external) {
                    const proof = calls.find((c) =>
                      c.key.startsWith("index-blocks/"),
                    );
                    const image = data[0];
                    assert(proof?.end && image?.end);
                    assert(
                      Math.max(proof.start, image.start) <
                        Math.min(proof.end, image.end),
                      "first index and image requests must overlap",
                    );
                  } else assert(data.length <= 1, "extra image round trip");
                }
                assert(data.reduce((sum, c) => sum + c.bytes, 0) < imageBytes);
                const repeatAt = r2.calls.length;
                const repeatStart = performance.now();
                const repeat = await execute(node.url, query, {
                  read: "replica",
                  minimum: tip,
                });
                const repeatMs = performance.now() - repeatStart;
                assert.deepEqual(repeat.result.rows, response.result.rows);
                const row = {
                  build,
                  snapshotBytes: envelope.length,
                  kind: joinAuthor ? "post+author" : "post",
                  id,
                  round,
                  attempts,
                  launchToRowMs: Math.round(end - t),
                  listenToRowMs: Math.round(end - ready),
                  successfulRequestMs: Math.round(end - requestStart),
                  calls: calls.length,
                  bytes: calls.reduce((sum, c) => sum + c.bytes, 0),
                  ranges: data.length,
                  repeatMs: Number(repeatMs.toFixed(2)),
                  repeatBucketCalls: r2.calls.length - repeatAt,
                  trace: calls.map((c) => ({
                    key: c.key.replace(
                      /[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}/g,
                      "<id>",
                    ),
                    range: c.range,
                    method: c.method,
                    query: c.sql,
                    status: c.status,
                    bytes: c.bytes,
                    startMs: Math.round(c.start - t),
                    endMs: c.end === undefined ? null : Math.round(c.end - t),
                  })),
                };
                all.push(row);
                console.log("COLD_CATALOG_ROW", JSON.stringify(row));
              } finally {
                await node.stop("SIGKILL");
              }
            }
          }
        }
        if (baseline) {
          for (const kind of ["post", "post+author"]) {
            const stats = (arm: string) =>
              all
                .filter((r) => r.kind === kind && r.build === arm)
                .reduce((n, r) => n + r.ranges, 0);
            assert(
              kind === "post" || external
                ? stats("current") <= stats("baseline")
                : stats("current") < stats("baseline"),
              `${kind} image GET regression`,
            );
          }
        }
        assert.equal(r2.totals.denied, 0);
        console.log(
          "COLD_CATALOG_FIXTURE",
          JSON.stringify({
            layout,
            posts,
            authors,
            tip,
            imageBytes,
            rowsChecked: all.length,
            requests: r2.totals.remote,
            uploadedBytes: r2.calls.reduce((n, c) => n + c.sentBytes, 0),
            snapshotBytes: {
              current: formats.current.length,
              baseline: formats.baseline.length,
            },
          }),
        );
      } finally {
        await writer.stop("SIGKILL");
      }
    },
    (key, bytes) => {
      if (key === "archive/read-snapshot") latestSnapshot = bytes;
    },
    settings,
    external ? 80 : 0,
  );
}

test(
  "first indexed post and joined author on an empty replica",
  () =>
    Bun.env.LIMEBASE_BENCH_LOCAL_CATALOG === "1"
      ? withRustFS(measureColdCatalog)
      : measureColdCatalog(),
  600_000,
);

test.skipIf(Bun.env.LIMEBASE_BENCH_LOCAL_CATALOG !== "1")(
  "concurrent uploads cannot exceed the cold catalog budget",
  () =>
    withRustFS((settings) =>
      withR2FaultGateway(
        "cold-catalog",
        50,
        async (_, gateway, prefix) => {
          const body = new Uint8Array(8 * 1024 * 1024 + 1);
          const statuses = await Promise.all(
            ["first", "second"].map(async (key) => {
              const res = await fetch(
                new URL(
                  `/${settings.bucket}/${prefix}/${key}`,
                  gateway.endpoint,
                ),
                { method: "PUT", body },
              );
              await res.arrayBuffer();
              return res.status;
            }),
          );
          assert.deepEqual(statuses.sort(), [200, 413]);
          assert.equal(gateway.totals.remote, 1);
          assert.equal(gateway.totals.denied, 1);
        },
        undefined,
        settings,
      ),
    ),
  60_000,
);
