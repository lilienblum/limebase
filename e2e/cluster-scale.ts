import { afterAll, beforeAll, expect, onTestFinished, test } from "bun:test";
import { CreateBucketCommand, GetObjectCommand } from "@aws-sdk/client-s3";
import { Wait, type StartedTestContainer } from "testcontainers";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  appliedRevision,
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  waitForMembers,
} from "./cluster-scenarios";
import {
  authToken,
  binary,
  buildTestServer,
  decodeCommit,
  eventually,
  httpReceipt,
} from "./fixtures";
import { RustFSContainer } from "./rustfs-container";
import { storageConnection } from "./storage";
import { streamRelay } from "./stream-relay";

const memberCount = 100;
const blobBytes = 1024 * 1024;
const bucket = "limebase-stream-scale";
let rustfs: StartedTestContainer | undefined;
let storage: ReturnType<typeof storageConnection>;
let binaryDir: string | undefined;

buildTestServer();
beforeAll(async () => {
  // Cargo can replace its debug binary while the cluster is running. Start
  // replacement members with precisely the same build as the original 100.
  binaryDir = await mkdtemp(join(tmpdir(), "limebase-scale-bin-"));
  await copyFile(binary, join(binaryDir, "limebase"));
  const credentials = {
    accessKeyId: crypto.randomUUID().replaceAll("-", "").slice(0, 20),
    secretAccessKey: crypto.randomUUID().replaceAll("-", ""),
  };
  rustfs = await new RustFSContainer()
    .withEnvironment({
      RUSTFS_ACCESS_KEY: credentials.accessKeyId,
      RUSTFS_SECRET_KEY: credentials.secretAccessKey,
      RUSTFS_CONSOLE_ENABLE: "false",
    })
    .withWaitStrategy(Wait.forHttp("/health/ready", 9000))
    .start();
  storage = storageConnection({
    bucket,
    credentials,
    backend: "RustFS",
    allowHttp: true,
    region: "us-east-1",
    endpoint: `http://127.0.0.1:${rustfs.getMappedPort(9000)}`,
  });
  await storage.client.send(new CreateBucketCommand({ Bucket: bucket }));
}, 180_000);
afterAll(async () => {
  storage?.client.destroy();
  try {
    await rustfs?.stop({ remove: true, removeVolumes: true });
  } finally {
    if (binaryDir) await rm(binaryDir, { recursive: true, force: true });
  }
}, 180_000);

// Bound client bursts, including startup and verification, independently of
// the 99 production replication streams that stay connected during the test.
async function inBatches<T>(
  urls: string[],
  operation: (url: string) => Promise<T>,
) {
  const results: T[] = [];
  for (let i = 0; i < urls.length; i += 12) {
    results.push(...(await Promise.all(urls.slice(i, i + 12).map(operation))));
  }
  return results;
}

test("100 members stream live SQL commits, resume and elect a surviving writer", async () => {
  const started = performance.now();
  const elapsed = () => ((performance.now() - started) / 1000).toFixed(1) + "s";
  const { startNode, prefix } = await clusterWorkspace(
    "stream-scale",
    [],
    { ...storage.env, TOKIO_WORKER_THREADS: "2" },
    "",
    join(binaryDir!, "limebase"),
  );
  const [backend, ...origins] = nodeAddresses(memberCount + 1);
  const urls = origins.map((origin, i) => origin + "/members/" + i);
  const [writer, ...followers] = urls;
  const relay = await streamRelay(backend, Number(new URL(writer).port));
  onTestFinished(() => relay.close());
  const startWriter = () =>
    startNode(writer, { listen: new URL(backend).host });
  const incumbent = await startWriter();
  expect(await leaderOf([writer])).toBe(writer);
  const unauthorized = await fetch(writer + "/cluster/v1/stream", {
    method: "POST",
    headers: {
      authorization: "Bearer " + authToken,
      "content-type": "application/json",
    },
    body: "null",
  });
  expect(unauthorized.status).toBe(401);
  await unauthorized.arrayBuffer();
  await execute(
    writer,
    "CREATE TABLE notes (body TEXT PRIMARY KEY, payload BLOB)",
  );
  const expected: string[] = [];
  const insert = async (url: string, body: string, payload = false) => {
    const { revision } = await execute(
      url,
      `INSERT INTO notes VALUES ('${body}', ${payload ? `randomblob(${blobBytes})` : "NULL"})`,
    );
    expect(revision).toMatch(/^[1-9][0-9]*$/);
    expected.push(body);
    return Number(revision);
  };
  const checkLocal = (url: string) =>
    eventually(() => expectNotes(url, expected, true), 90_000);
  const blobHashes = async (url: string, local = false) => {
    const { result } = await execute(
      url,
      "SELECT payload FROM notes WHERE payload IS NOT NULL ORDER BY rowid",
      { read: local ? "replica" : undefined },
    );
    return result.rows.map(([blob]: [{ type: string; base64: string }]) => {
      expect(blob.type).toBe("blob");
      const bytes = Buffer.from(blob.base64, "base64");
      expect(bytes.length).toBe(blobBytes);
      return new Bun.CryptoHasher("sha256").update(bytes).digest("hex");
    });
  };

  await inBatches(followers, (url) => startNode(url));
  await inBatches(urls, (url) => waitForMembers(url, urls, true));
  expect(await leaderOf(urls)).toBe(writer);
  await eventually(
    () => expect(relay.streams.size).toBe(memberCount - 1),
    90_000,
  );
  const baseline = await insert(followers[0], "before slow readers");
  await inBatches(urls, checkLocal);
  console.log(
    `${elapsed()} 100 local SQL copies ready, 99 open stream responses`,
  );
  const live = Array.from(relay.streams);
  expect(live).toHaveLength(memberCount - 1);
  const subscriptions = relay.cursors.length;
  const [[slowBody, slowPeer], [brokenBody, brokenPeer]] = live;
  slowBody.unpipe(slowPeer);
  brokenBody.unpipe(brokenPeer);
  slowBody.pause();
  brokenBody.pause();
  let latest = baseline;
  for (let i = 1; i <= 3; i++) {
    latest = await insert(followers[i], "live write " + i, true);
  }
  const lagging = await eventually(async () => {
    const revisions = await inBatches(urls, appliedRevision);
    expect(revisions.filter((revision) => revision === latest)).toHaveLength(
      memberCount - 2,
    );
    const behind = urls.filter((_, i) => revisions[i] === baseline);
    expect(behind).toHaveLength(2);
    return behind;
  }, 90_000);
  // A ready but lagging node serves its own copy unless the client asks for
  // a newer revision. Its stream remains paused throughout both reads.
  const count = "SELECT count(*) FROM notes";
  const local = await execute(lagging[0], count, { read: "replica" });
  const fromBucket = await execute(lagging[0], count, {
    read: "replica",
    minimum: String(latest),
  });
  expect(Number(local.result.rows[0][0].value)).toBe(expected.length - 3);
  expect(Number(fromBucket.result.rows[0][0].value)).toBe(expected.length);
  expect(await appliedRevision(lagging[0])).toBe(baseline);
  // The other 97 followers received three separate writes on their original
  // HTTP responses. A per-commit polling implementation fails this check.
  expect(relay.cursors.length).toBe(subscriptions);
  expect(live.every(([body]) => relay.streams.has(body))).toBe(true);
  // The paused relay readers fill their user-space receive buffers while
  // independent followers continue consuming the multi-megabyte workload.
  const buffered = [slowBody, brokenBody].map((body) => body.readableLength);
  for (const [i, body] of [slowBody, brokenBody].entries()) {
    expect(buffered[i]).toBeGreaterThanOrEqual(body.readableHighWaterMark);
    expect(buffered[i]).toBeLessThan(3 * blobBytes);
  }
  console.log(
    `${elapsed()} 98 local copies at revision ${latest} after three 1 MiB blob writes, two held at ${baseline} with ${buffered.join("/")} bytes buffered`,
  );
  slowBody.pipe(slowPeer);
  await eventually(async () => {
    const revisions = await Promise.all(lagging.map(appliedRevision));
    expect(revisions.sort()).toEqual([baseline, latest].sort());
  });

  const record = await storage.client.send(
    new GetObjectCommand({
      Bucket: bucket,
      Key: `${prefix}/commits/${String(latest).padStart(20, "0")}`,
    }),
  );
  const receipt = httpReceipt(
    decodeCommit(await record.Body!.transformToByteArray()).receipt,
  );
  expect(receipt.revision).toBe(latest);

  // Send a single byte of a frame header before dropping the second stream.
  // Its next subscription must present the full last applied receipt from S3.
  const byte = await eventually(() => {
    const part = brokenBody.read(1);
    expect(part).toHaveLength(1);
    return part as Buffer;
  });
  await new Promise<void>((resolve, reject) =>
    brokenPeer.write(byte, (error) => (error ? reject(error) : resolve())),
  );
  const beforeBreak = relay.cursors.length;
  brokenPeer.destroy();
  brokenBody.destroy();
  await eventually(() =>
    expect(relay.cursors.slice(beforeBreak)).toContainEqual(receipt),
  );
  await inBatches(urls, checkLocal);
  console.log(
    `${elapsed()} truncated stream resumed from durable receipt ${receipt.revision}/${receipt.id}, all 100 copies agree`,
  );

  const hashes = await blobHashes(writer);
  expect(new Set(hashes).size).toBe(3);
  await insert(writer, "acknowledged before crash");
  const crash = performance.now();
  await incumbent.stop("SIGKILL");
  // Pin the SQL client to the same survivor throughout the election. A
  // response can be lost after the commit, so retries use the same row key.
  const recovered = await eventually(
    () =>
      execute(
        followers[0],
        "INSERT INTO notes(body) VALUES ('acknowledged after election') " +
          "ON CONFLICT(body) DO UPDATE SET body=excluded.body",
      ),
    90_000,
  );
  const failoverSeconds = ((performance.now() - crash) / 1000).toFixed(2);
  expect(recovered.revision).toMatch(/^[1-9][0-9]*$/);
  expected.push("acknowledged after election");
  const successor = await leaderOf(followers);
  expect(successor).not.toBe(writer);
  await expectNotes(successor, expected);
  await inBatches(followers, checkLocal);
  await startWriter();
  expect(await leaderOf(urls)).toBe(successor);
  await checkLocal(writer);
  await inBatches(urls, async (url) => {
    expect(await blobHashes(url, true)).toEqual(hashes);
  });
  console.log(
    `${elapsed()} first acknowledged client write ${failoverSeconds}s after killing the leader, ${expected.length} rows through revision ${recovered.revision} and three pre-crash SHA-256 blob digests verified on all 100 members including the rejoined writer`,
  );
}, 600_000);
