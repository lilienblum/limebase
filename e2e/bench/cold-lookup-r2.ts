import assert from "node:assert/strict";
import { join } from "node:path";
import { test } from "bun:test";
import { Reader } from "protobufjs";
import { waitForArchive } from "../archive-fixture";
import { appliedRevision, execute, nodeAddresses } from "../cluster-scenarios";
import { eventually, repo, workspace } from "../fixtures";
import { withR2FaultGateway } from "../r2-fault-gateway";

// Use a trace-enabled release build. Suspending the primary keeps a fresh
// replica waiting on its peer stream while the independent archive read runs.
test("one indexed SQL read from R2 with disk replay paused", async () => {
  const binary =
    Bun.env.LIMEBASE_BENCH_BINARY ?? join(repo, "target/release/limebase");
  const published = new Map<string, { revision: number; at: number }>();
  await withR2FaultGateway(
    "recovery",
    900,
    async (env, r2, prefix) => {
      for (const rows of [128, 1536]) {
        const db = "catalog-" + rows;
        const room = await workspace(
          "r2-point",
          prefix + "/" + db,
          env,
          binary,
        );
        const previous = Bun.env.LIMEBASE_BENCH_BASELINE;
        const baseline = previous
          ? await workspace("r2-point-before", prefix + "/" + db, env, previous)
          : undefined;
        const [primary, replica] = nodeAddresses(2);
        const start = (url: string, disk: string, setup = room) =>
          setup.start(
            [
              "--s3",
              "--node-url",
              url,
              "--cluster-local-dir",
              join(setup.root, disk),
              ...(url === primary ? [] : ["--writer-url", primary]),
            ],
            {
              listen: new URL(url).host,
              replicationToken: "cluster-integration-test",
            },
          );
        const writer = await start(primary, "writer");
        try {
          await eventually(() => execute(primary, "SELECT 1"), 60_000);
          const schema = await execute(
            primary,
            "CREATE TABLE catalog(id INTEGER PRIMARY KEY, marker INTEGER, body BLOB)",
          );
          await waitForArchive(primary, Number(schema.revision));
          const seed = await execute(
            primary,
            `WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<${rows}) INSERT INTO catalog SELECT i,0,zeroblob(8192) FROM n`,
          );
          let tip = Number(seed.revision);
          await waitForArchive(primary, tip);
          const imageBytes = Math.max(
            ...r2.calls
              .filter(
                (c) =>
                  c.method === "PUT" &&
                  c.key.startsWith(db + "/images/") &&
                  c.status === 200,
              )
              .map((c) => c.sentBytes),
          );
          assert(imageBytes > rows * 8192);
          const lookup = `SELECT id,marker,hex(substr(body,8192,1)) FROM catalog WHERE id=${rows}`;
          for (const tail of [0, 8]) {
            for (let update = 1; update <= tail; update++) {
              // The final edit changes the requested row. A stale checkpoint fails.
              const id = update === tail ? rows : update;
              const receipt = await execute(
                primary,
                `UPDATE catalog SET marker=${update} WHERE id=${id}`,
              );
              tip = Number(receipt.revision);
              if (update % 4 === 0) await waitForArchive(primary, tip);
            }
            const confirmed = r2.calls.findLast(
              (c) =>
                c.method === "PUT" &&
                c.status === 200 &&
                c.key.startsWith(db + "/archive/through/") &&
                Number(c.key.split("/").at(-1)) === tip,
            );
            assert(confirmed?.end);
            const hint = await eventually(
              async () => {
                const current = published.get(db + "/archive/read-snapshot");
                assert.equal(current?.revision, tip);
                return current!;
              },
              30_000,
              50,
            );
            console.log(
              "R2_HINT",
              JSON.stringify({
                rows,
                tail,
                tip,
                delayMs: Math.round(hint.at - confirmed.end),
              }),
            );

            const peerLaunch = performance.now();
            const warmPeer = await start(replica, `peer-${tail}`);
            try {
              const listen = performance.now();
              const result = await eventually(
                () =>
                  execute(replica, lookup, {
                    read: "replica",
                    minimum: String(tip),
                  }),
                50_000,
                50,
              );
              const end = performance.now();
              assert.deepEqual(
                result.result.rows[0].map((c: { value: string }) => c.value),
                [String(rows), String(tail), "00"],
              );
              console.log(
                "R2_WARM_PEER",
                JSON.stringify({
                  rows,
                  tail,
                  tip,
                  launchToRowMs: Math.round(end - peerLaunch),
                  listenToRowMs: Math.round(end - listen),
                  applied: (await appliedRevision(replica)) ?? 0,
                }),
              );
            } finally {
              await warmPeer.stop("SIGKILL");
            }
            writer.signal("SIGSTOP");
            try {
              const order = baseline
                ? [baseline, room, room, baseline]
                : [room, room];
              for (const [run, setup] of order.entries()) {
                const trial = run + 1;
                const launched = performance.now();
                const firstCall = r2.calls.length;
                const node = await start(
                  replica,
                  `cold-${tail}-${trial}`,
                  setup,
                );
                try {
                  const ready = performance.now();
                  let attempts = 0;
                  const result = await eventually(
                    async () => {
                      attempts++;
                      return execute(replica, lookup, {
                        read: "replica",
                        minimum: String(tip),
                      });
                    },
                    50_000,
                    50,
                  );
                  const end = performance.now();
                  assert.deepEqual(
                    result.result.rows[0].map(
                      (c: { value: string }) => c.value,
                    ),
                    [String(rows), String(tail), "00"],
                  );
                  assert.equal((await appliedRevision(replica)) ?? 0, 0);
                  const calls = r2.calls
                    .slice(firstCall)
                    .filter((c) => c.start < end);
                  const payload = calls.filter(
                    (c) =>
                      c.method === "GET" && /\/(images|patches)\//.test(c.key),
                  );
                  assert(
                    payload.some((c) => c.sql && c.range),
                    "trace-enabled binary required",
                  );
                  assert(
                    payload.every((c) => c.range && c.status === 206),
                    "replay fetched a full payload",
                  );
                  const payloadBytes = payload.reduce((n, c) => n + c.bytes, 0);
                  assert(
                    payloadBytes < imageBytes,
                    "lookup read the whole checkpoint",
                  );
                  const trace = calls.map((c) => ({
                    key: c.key
                      .slice(db.length + 1)
                      .replace(
                        /[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}/g,
                        "<id>",
                      ),
                    method: c.method,
                    query: c.sql,
                    range: c.range,
                    status: c.status,
                    bytes: c.bytes,
                    startMs: Math.round(c.start - launched),
                    endMs:
                      c.end === undefined ? null : Math.round(c.end - launched),
                  }));
                  console.log(
                    "R2_POINT",
                    JSON.stringify({
                      rows,
                      imageBytes,
                      tail,
                      tip,
                      build: setup === room ? "current" : "baseline",
                      trial,
                      attempts,
                      launchToRowMs: Math.round(end - launched),
                      listenToRowMs: Math.round(end - ready),
                      calls: calls.length,
                      bytes: calls.reduce((n, c) => n + c.bytes, 0),
                      payloadGets: payload.length,
                      payloadBytes,
                      appliedRevision: 0,
                      trace,
                    }),
                  );
                } finally {
                  await node.stop("SIGKILL");
                }
              }
            } finally {
              writer.signal("SIGCONT");
            }
          }
        } finally {
          await writer.stop("SIGKILL");
        }
      }
    },
    (key, bytes) => {
      if (!key.endsWith("/archive/read-snapshot")) return;
      const reader = Reader.create(bytes.subarray(32));
      while (reader.pos < reader.len) {
        const tag = reader.uint32();
        if (tag === 5 << 3) {
          published.set(key, {
            revision: Number(reader.uint64()),
            at: performance.now(),
          });
          return;
        }
        reader.skipType(tag & 7);
      }
    },
  );
}, 700_000);
