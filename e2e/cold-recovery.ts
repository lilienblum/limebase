import { expect, onTestFinished, test } from "bun:test";
import {
  HeadObjectCommand,
  ListObjectsV2Command,
  type S3Client,
} from "@aws-sdk/client-s3";
import { readdir } from "node:fs/promises";
import {
  appliedRevision,
  clusterWorkspace,
  execute,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "./cluster-scenarios";
import { binary, encryptionKey, eventually } from "./fixtures";

// Count request and response bodies, including errors, lease traffic and
// background work. A HEAD response's Content-Length is the entire object size,
// which is not transferred. Count actual bodies on this bounded fixture.
export function meteredBucket(
  endpoint: string,
  imageBytes = Infinity,
  allowBulk?: (path: string, start: number, end: number) => Promise<boolean>,
) {
  const delayMs = Number(Bun.env.LIMEBASE_TEST_BUCKET_DELAY_MS ?? 0);
  if (!Number.isInteger(delayMs) || delayMs < 0 || delayMs > 1000)
    throw Error(
      "LIMEBASE_TEST_BUCKET_DELAY_MS must be an integer from 0 to 1000",
    );
  const totals = { received: 0, sent: 0, requests: 0 };
  const checkpoint = { ranges: 0, fullTransfers: 0, bulkBytes: 0, bulkGets: 0 };
  const lease: { observed?: number; acquired?: number } = {};
  const access = {
    available: true,
    allowPayloadGets: true,
    deniedRanges: 0,
    deniedPayloadGets: 0,
  };
  const proxy = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    async fetch(request) {
      totals.requests++;
      if (delayMs) await Bun.sleep(delayMs);
      const url = new URL(request.url);
      const payload =
        request.method === "GET" && /\/(images|patches)\//.test(url.pathname);
      const range = request.headers.get("range")?.match(/^bytes=(\d+)-(\d+)$/);
      // SQL faults one 64 KiB range at a time. The background download groups
      // contiguous ranges into larger requests on this indexed workload.
      const bulk =
        payload && range && Number(range[2]) - Number(range[1]) + 1 > 65536;
      if (payload && !access.allowPayloadGets) {
        access.deniedPayloadGets++;
        return new Response(null, { status: 403 });
      }
      if (!access.available) {
        if (request.headers.has("range")) access.deniedRanges++;
        // Deny only this test process's bucket access. A non-retryable S3
        // response lets the test observe a cache miss without SDK backoff.
        return new Response(null, { status: 403 });
      }
      const body = request.body && (await request.arrayBuffer());
      totals.sent += body?.byteLength ?? 0;
      const upstream = await fetch(endpoint + url.pathname + url.search, {
        method: request.method,
        headers: request.headers,
        body,
        redirect: "manual",
        decompress: false,
      });
      if (upstream.ok && url.pathname.endsWith("/cluster/v1/lease")) {
        if (request.method === "GET") lease.observed ??= performance.now();
        if (request.method === "PUT") lease.acquired ??= performance.now();
      }
      if (request.method === "GET" && url.pathname.includes("/images/")) {
        if (upstream.status === 206) checkpoint.ranges++;
        if (Number(upstream.headers.get("content-length")) >= imageBytes) {
          checkpoint.fullTransfers++;
        }
      }
      if (!upstream.body || request.method === "HEAD") return upstream;
      const received = await upstream.arrayBuffer();
      if (bulk && upstream.ok) {
        if (
          allowBulk &&
          !(await allowBulk(url.pathname, Number(range[1]), Number(range[2])))
        ) {
          return new Response(null, { status: 403 });
        }
        checkpoint.bulkBytes += received.byteLength;
        checkpoint.bulkGets++;
      }
      totals.received += received.byteLength;
      return new Response(received, {
        status: upstream.status,
        headers: upstream.headers,
      });
    },
  });
  onTestFinished(() => proxy.stop(true));
  return { endpoint: proxy.url.origin, totals, checkpoint, lease, access };
}

async function downloadComplete(node: string): Promise<boolean> {
  const response = await fetch(node + "/cluster/v1/status", {
    headers: { authorization: "Bearer cluster-integration-test" },
  });
  expect(response.ok).toBe(true);
  return (await response.json()).seed_download_complete;
}

const waitForDownload = (node: string) =>
  eventually(
    async () => expect(await downloadComplete(node)).toBe(true),
    60_000,
  );

export function testColdRecovery(
  fixture: () => {
    s3: S3Client;
    bucket: string;
    env: NodeJS.ProcessEnv;
    parentPrefix: string;
  },
) {
  test("a cold follower applies live commits while its overlapping checkpoint range is in flight", async () => {
    const { s3, bucket, env, parentPrefix } = fixture();
    const { startNode, prefix } = await clusterWorkspace(
      "live-seed",
      [],
      env,
      parentPrefix,
    );
    const [writer, follower] = nodeAddresses(2);
    await startNode(writer);
    await leaderOf([writer]);
    // Put the single-row table inside a bulk range of one checkpoint, away
    // from the header pages already cached when the follower verifies its seed.
    let { baton } = await execute(writer, "BEGIN IMMEDIATE");
    for (const sql of [
      "CREATE TABLE padding AS SELECT zeroblob(262144) AS body",
      "CREATE TABLE counter AS SELECT 0 AS n",
      "INSERT INTO padding VALUES (zeroblob(2097152))",
    ]) {
      ({ baton } = await execute(writer, sql, { baton }));
    }
    const seed = await execute(writer, "COMMIT", { baton });
    // The cold follower must seed from this checkpoint even with async upload.
    await eventually(() =>
      s3.send(
        new HeadObjectCommand({
          Bucket: bucket,
          Key: prefix + "/commits/" + seed.revision!.padStart(20, "0"),
        }),
      ),
    );
    const root = await execute(
      writer,
      "SELECT rootpage FROM sqlite_schema WHERE name='counter'",
    );
    const offset = (Number(root.result.rows[0][0].value) - 1) * 4096;
    const release = Promise.withResolvers<void>();
    let parked = false;
    const disk = meteredBucket(
      env.LIMEBASE_STORAGE_ENDPOINT!,
      Infinity,
      async (path, start, end) => {
        if (path.includes("/images/") && start <= offset && offset <= end) {
          parked = true;
          await release.promise;
        }
        return true;
      },
    );
    const options = {
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: disk.endpoint },
    };
    try {
      const node = await startNode(follower, options);
      expect(await leaderOf([writer, follower])).toBe(writer);
      await eventually(() => expect(parked).toBe(true));
      expect(await appliedRevision(follower)).toBe(Number(seed.revision));
      expect(await downloadComplete(follower)).toBe(false);
      const finishedGets = disk.checkpoint.bulkGets;

      // Only the peer stream can deliver commits made after this cutoff.
      disk.access.available = false;
      const readCounter = async (minimum: string) =>
        (
          await execute(follower, "SELECT n FROM counter", {
            read: "replica",
            minimum,
          })
        ).result.rows[0][0].value;
      let latest = seed.revision!;
      for (const n of [1, 2]) {
        const { revision } = await execute(writer, "UPDATE counter SET n=n+1");
        expect(Number(revision)).toBe(Number(latest) + 1);
        latest = revision!;
        await eventually(async () => {
          expect(await appliedRevision(follower)).toBe(Number(latest));
          expect(await readCounter(latest)).toBe(String(n));
        });
        expect(await downloadComplete(follower)).toBe(false);
      }

      disk.access.available = true;
      release.resolve();
      await waitForDownload(follower);
      expect(disk.checkpoint.bulkGets).toBeGreaterThan(finishedGets);
      // Reopen the same disk with a fresh SQL page cache after the old bytes
      // have arrived. Metadata is available for restart, payloads are local.
      await node.stop("SIGKILL");
      disk.access.allowPayloadGets = false;
      await startNode(follower, options);
      await eventually(async () =>
        expect(await appliedRevision(follower)).toBe(Number(latest)),
      );
      disk.access.available = false;
      expect(await readCounter(latest)).toBe("2");
      expect(disk.access.deniedPayloadGets).toBe(0);
    } finally {
      release.resolve();
    }
  }, 90_000);

  test("empty-disk takeover reads and writes an indexed row on demand and survives a second crash", async () => {
    const { s3, bucket, env, parentPrefix } = fixture();
    const { startNode, nodeDir, prefix } = await clusterWorkspace(
      "on-demand",
      [],
      env,
      parentPrefix,
    );
    const [a, b, c, d, e] = nodeAddresses(5);
    const original = await Promise.all([startNode(a), startNode(b)]);
    const writer = await leaderOf([a, b]);
    const follower = writer === a ? b : a;
    await waitForMembers(writer, [a, b], true);
    await execute(
      writer,
      "CREATE TABLE catalog (id INTEGER PRIMARY KEY, label TEXT NOT NULL, payload BLOB NOT NULL)",
    );
    await execute(
      writer,
      "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<2048) " +
        "INSERT INTO catalog SELECT i, 'original', randomblob(8192) FROM n",
    );
    const point = (id: number) =>
      "SELECT label, hex(substr(payload, 1, 16)) FROM catalog WHERE id=" + id;
    const lookup = point(1731);
    // Keep an acknowledged change after the large base checkpoint so recovery
    // must account for the entire committed snapshot, including its small tail.
    await execute(
      writer,
      "UPDATE catalog SET label='before crash' WHERE id=1731",
    );
    const rows = (await execute(writer, lookup)).result.rows;
    const cold = point(37);
    const coldRows = (await execute(writer, cold)).result.rows;
    // Reading the contents of every overflow page rules out a metadata-only count.
    const scan =
      "SELECT sum(length(hex(payload))), sum(instr('0123456789ABCDEF', substr(hex(payload), -1))) FROM catalog";
    const scanRows = (await execute(writer, scan)).result.rows;
    expect(rows).toHaveLength(1);
    expect(rows[0][0].value).toBe("before crash");
    expect(rows[0][1].value).toMatch(/^[0-9A-F]{32}$/);
    const plan = (await execute(writer, "EXPLAIN QUERY PLAN " + lookup)).result
      .rows;
    expect(JSON.stringify(plan)).toMatch(/SEARCH.*(PRIMARY KEY|rowid)/i);
    await eventually(async () =>
      expect(
        (await execute(follower, lookup, { read: "replica" })).result.rows,
      ).toEqual(rows),
    );
    const images = await s3.send(
      new ListObjectsV2Command({
        Bucket: bucket,
        Prefix: prefix + "/images/",
      }),
    );
    expect(images.IsTruncated).toBe(false);
    const imageBytes = Math.max(
      ...(images.Contents ?? []).map((o) => o.Size ?? 0),
    );
    expect(imageBytes).toBeGreaterThanOrEqual(16 * 1024 * 1024);
    await Promise.all(original.map((node) => node.stop("SIGKILL")));

    for (const url of [c, d]) {
      await expect(readdir(nodeDir(url))).rejects.toMatchObject({
        code: "ENOENT",
      });
    }
    const meter = meteredBucket(env.LIMEBASE_STORAGE_ENDPOINT!, imageBytes);
    const options = {
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: meter.endpoint },
    };
    const started = performance.now();
    const replacement = await startNode(c, options);
    const listeningMs = performance.now() - started;
    // A 100 ms retry interval would hide a sub-100 ms cold read.
    const queryStarted = await eventually(
      async () => {
        const attempt = performance.now();
        expect(
          (await execute(c, lookup, { read: "replica" })).result.rows,
        ).toEqual(rows);
        return attempt;
      },
      60_000,
      3,
    );
    const receivedRow = performance.now();
    const firstRead = {
      elapsedMs: receivedRow - started,
      listeningMs,
      successfulRequestMs: receivedRow - queryStarted,
      bulkBytes: meter.checkpoint.bulkBytes,
      ...meter.totals,
    };

    // A lost response is retryable because the update assigns a fixed value.
    const written = await eventually(
      () =>
        execute(
          c,
          "UPDATE catalog SET label='acknowledged on C' WHERE id=1731",
          { durability: "bucket" },
        ),
      60_000,
    );
    const firstWrite = {
      elapsedMs: performance.now() - started,
      bulkBytes: meter.checkpoint.bulkBytes,
      ...meter.totals,
    };
    await replacement.stop("SIGKILL");
    const writeAfterRead = {
      elapsedMs: firstWrite.elapsedMs - firstRead.elapsedMs,
      received: firstWrite.received - firstRead.received,
      sent: firstWrite.sent - firstRead.sent,
      requests: firstWrite.requests - firstRead.requests,
      bulkBytes: firstWrite.bulkBytes - firstRead.bulkBytes,
    };
    expect(written.result.affected_row_count).toBe(1);
    expect(written.revision).toMatch(/^[1-9][0-9]*$/);
    const { observed, acquired } = meter.lease;
    if (observed === undefined || acquired === undefined || acquired < observed)
      throw Error("missing ordered lease GET and takeover PUT");
    console.log(
      "Cold recovery from process start (elapsed ms and S3 body bytes)",
      {
        imageBytes,
        firstRead,
        firstWrite,
        writeAfterRead,
        startupToLeaseReadMs: observed - started,
        leaseReadToTakeoverMs: acquired - observed,
        takeoverToWriteAckMs: started + firstWrite.elapsedMs - acquired,
      },
    );
    expect(firstRead.received).toBeGreaterThan(0);
    expect(meter.checkpoint.ranges).toBeGreaterThan(0);
    expect(meter.checkpoint.fullTransfers).toBe(0);
    expect(writeAfterRead.sent).toBeGreaterThan(0);
    expect(firstRead.received + firstRead.sent).toBeLessThan(imageBytes / 4);
    expect(
      writeAfterRead.received - writeAfterRead.bulkBytes + writeAfterRead.sent,
    ).toBeLessThan(imageBytes / 4);

    const releaseDownload = Promise.withResolvers<void>();
    onTestFinished(() => releaseDownload.resolve());
    const disk = meteredBucket(
      env.LIMEBASE_STORAGE_ENDPOINT!,
      imageBytes,
      async () => {
        await releaseDownload.promise;
        return true;
      },
    );
    await startNode(d, {
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: disk.endpoint },
    });
    const recovered = async () => {
      const { result } = await execute(d, lookup, {
        read: "replica",
        minimum: written.revision!,
      });
      expect(result.rows).toEqual([
        [{ type: "text", value: "acknowledged on C" }, rows[0][1]],
      ]);
    };
    await eventually(recovered, 60_000);
    // The same sparse snapshot contains a cached indexed row and a different
    // leaf that D has never fetched. A miss must preserve the cached row.
    disk.access.available = false;
    try {
      await recovered();
      await expect(execute(d, cold, { read: "replica" })).rejects.toThrow();
      expect(disk.access.deniedRanges).toBeGreaterThan(0);
      await recovered();
    } finally {
      disk.access.available = true;
    }
    await eventually(async () =>
      expect((await execute(d, cold, { read: "replica" })).result.rows).toEqual(
        coldRows,
      ),
    );

    releaseDownload.resolve();
    await waitForDownload(d);
    expect(await leaderOf([d])).toBe(d);
    await eventually(() => execute(d, "SELECT 1"));
    expect(disk.checkpoint.bulkGets).toBeGreaterThan(0);
    // E joins a live writer, so it must warm its own disk as a follower.
    const followerDisk = meteredBucket(
      env.LIMEBASE_STORAGE_ENDPOINT!,
      imageBytes,
    );
    await startNode(e, {
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: followerDisk.endpoint },
    });
    await waitForDownload(e);
    expect(await leaderOf([d, e])).toBe(d);
    expect(followerDisk.checkpoint.bulkGets).toBeGreaterThan(0);

    // The writer still needs its lease. Its payloads and the follower's entire
    // bucket connection can go offline before their first full SQL scan.
    disk.access.allowPayloadGets = followerDisk.access.allowPayloadGets = false;
    followerDisk.access.available = false;
    expect((await execute(d, scan)).result.rows).toEqual(scanRows);
    expect((await execute(e, scan, { read: "replica" })).result.rows).toEqual(
      scanRows,
    );
    expect(disk.access.deniedPayloadGets).toBe(0);
    expect(followerDisk.access.deniedPayloadGets).toBe(0);
    console.log("Background seed range GETs", {
      leader: disk.checkpoint.bulkGets,
      follower: followerDisk.checkpoint.bulkGets,
      leaderBytes: disk.checkpoint.bulkBytes,
      followerBytes: followerDisk.checkpoint.bulkBytes,
    });
  }, 180_000);

  test("a failed seed download releases the node's download slot to a healthy database", async () => {
    const { env, parentPrefix } = fixture();
    const names = ["accounts", "reports"];
    const { startNode, prefix } = await clusterWorkspace(
      "warm-many",
      names,
      env,
      parentPrefix,
    );
    const [node] = nodeAddresses(1);
    for (const name of names) {
      const sql = "CREATE TABLE items AS SELECT randomblob(3145728) AS content";
      await Bun.$`${binary} query --s3 --prefix ${prefix} --database ${name} ${sql}`
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
    }
    const release = Promise.withResolvers<void>();
    let stalled: string | undefined;
    let deny = true;
    const seen = new Set<string>();
    const meter = meteredBucket(
      env.LIMEBASE_STORAGE_ENDPOINT!,
      3 * 1024 * 1024,
      async (path) => {
        const name = names.find((name) => path.includes("/" + name + "/"));
        if (!name) throw Error("unexpected database in bulk request: " + path);
        seen.add(name);
        stalled ??= name;
        if (name !== stalled) return true;
        await release.promise;
        return !deny;
      },
    );
    try {
      await startNode(node, {
        env: { ...env, LIMEBASE_STORAGE_ENDPOINT: meter.endpoint },
      });
      const slow = await eventually(async () => {
        if (!stalled) throw Error("waiting for the first bulk request");
        return stalled;
      }, 20_000);
      const mount = (name: string) => node + "/databases/" + name;
      const sibling = names.find((name) => name !== slow)!;
      for (const name of names) {
        const result = await execute(
          mount(name),
          "SELECT name FROM sqlite_schema WHERE name='items'",
          { read: "replica" },
        );
        expect(result.result.rows[0][0].value).toBe("items");
        expect(await downloadComplete(mount(name))).toBe(false);
      }
      expect([...seen]).toEqual([slow]);
      release.resolve();
      await waitForDownload(mount(sibling));
      expect(await downloadComplete(mount(slow))).toBe(false);
      deny = false;
      await waitForDownload(mount(slow));
    } finally {
      release.resolve();
    }
  }, 90_000);
}
