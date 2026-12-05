import {
  describe,
  afterAll,
  beforeAll,
  expect,
  onTestFinished,
  test,
} from "bun:test";
import { CreateBucketCommand } from "@aws-sdk/client-s3";
import { Wait, type StartedTestContainer } from "testcontainers";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  advertisedPrimary,
  appliedRevision,
  execute,
  expectNotes,
  nodeAddresses,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  binary,
  buildTestServer,
  eventually,
} from "../helpers/fixtures";
import { RustFSContainer } from "../helpers/rustfs-container";
import { storageConnection } from "../helpers/storage";
import { waitForArchive } from "../helpers/archive-fixture";
import { meteredBucket } from "../helpers/storage-gateway";
import { streamRelay, type Receipt } from "../helpers/stream-relay";

const memberCount = 100;
const blobBytes = 1024 * 1024;
const bucket = "limebase-stream-scale";
let rustfs: StartedTestContainer | undefined;
let storage: ReturnType<typeof storageConnection>;
let binaryDir: string | undefined;

describe("100-node replication", () => {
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
      results.push(
        ...(await Promise.all(
          urls.slice(i, i + 12).map((url) => operation(url)),
        )),
      );
    }
    return results;
  }

  test("100 members stream live SQL commits, resume after stream interruption and writer restart", async () => {
    const started = performance.now();
    const elapsed = () =>
      ((performance.now() - started) / 1000).toFixed(1) + "s";
    await using archive = meteredBucket(storage.env.LIMEBASE_STORAGE_ENDPOINT!);
    const env = {
      ...storage.env,
      LIMEBASE_STORAGE_ENDPOINT: archive.endpoint,
      TOKIO_WORKER_THREADS: "2",
    };
    const { startNode } = await clusterWorkspace(
      "stream-scale",
      ["main"],
      env,
      "",
      join(binaryDir!, "limebase"),
    );
    const urls = nodeAddresses(memberCount, "main");
    const [writer, ...followers] = urls;
    let holdSlow = false;
    let holdBroken = false;
    const slow = await streamRelay(writer, {
      holdStream: () => holdSlow,
      storageEndpoint: archive.endpoint,
    });
    const broken = await streamRelay(writer, {
      holdStream: () => holdBroken,
      storageEndpoint: archive.endpoint,
    });
    const healthy = await streamRelay(writer, {
      storageEndpoint: archive.endpoint,
    });
    const relays = [slow, broken, healthy];
    onTestFinished(async () => {
      await Promise.all(relays.map((relay) => relay.close()));
    });
    const startWriter = () => startNode(writer);
    const waitForWriter = () =>
      eventually(async () =>
        expect((await fetch(writer + "/ready/primary")).status).toBe(204),
      );
    const incumbent = await startWriter();
    await waitForWriter();
    const unauthorized = await fetch(writer + "/cluster/v1/stream", {
      method: "POST",
      headers: {
        authorization: "Bearer wrong-token",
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
    let committed: Receipt;
    const insert = async (url: string, body: string, payload = false) => {
      const { revision, id } = await execute(
        url,
        `INSERT INTO notes VALUES ('${body}', ${payload ? `randomblob(${blobBytes})` : "NULL"})`,
      );
      expect(revision).toMatch(/^[1-9][0-9]*$/);
      expect(id).toMatch(/^[0-9a-f-]{36}$/);
      committed = { revision: Number(revision), id: id! };
      expected.push(body);
      return committed;
    };
    const checkLocal = (url: string) =>
      eventually(async () => {
        expect(await appliedRevision(url)).toBe(committed.revision);
        await expectNotes(url, expected, true);
      }, 90_000);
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

    await inBatches(followers, (url) => {
      const relay =
        url === followers[0] ? slow : url === followers[1] ? broken : healthy;
      return startNode(url, {
        writerUrl: writer,
        env: { ...env, ...relay.env },
      });
    });
    expect(await advertisedPrimary(followers[0])).toBe(writer);
    const baselineReceipt = await insert(followers[0], "before slow readers");
    const baseline = baselineReceipt.revision;
    await inBatches(urls, checkLocal);
    console.log(`${elapsed()} all 100 SQL copies at revision ${baseline}`);
    // Hold the next native transfer response for two specific followers.
    // Caught-up followers long-poll for their next suffix.
    holdSlow = true;
    holdBroken = true;
    archive.access.available = false;
    let latest = baseline;
    for (let i = 1; i <= 3; i++) {
      latest = (await insert(followers[i], "live write " + i, true)).revision;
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
    // Even after backup catches up, a paused replica can only serve its installed revision.
    const count = "SELECT count(*) FROM notes";
    const local = await execute(lagging[0], count, { read: "replica" });
    archive.access.available = true;
    await waitForArchive(writer, latest);
    expect(Number(local.result.rows[0][0].value)).toBe(expected.length - 3);
    await expect(
      execute(lagging[0], count, { read: "replica", minimum: String(latest) }),
    ).rejects.toThrow(/HTTP 503/);
    expect(await appliedRevision(lagging[0])).toBe(baseline);
    expect(lagging).toEqual(followers.slice(0, 2));
    const [[slowBody, slowPeer]] = Array.from(slow.streams);
    const [[brokenBody, brokenPeer]] = Array.from(broken.streams);
    archive.access.available = false;
    // A paused relay may receive only the first TCP chunk. Its buffer stays
    // bounded while independent followers consume the multi-megabyte workload.
    const buffered = [slowBody, brokenBody].map((body) => body.readableLength);
    for (const bytes of buffered) {
      expect(bytes).toBeGreaterThan(0);
      expect(bytes).toBeLessThan(3 * blobBytes);
    }
    console.log(
      `${elapsed()} 98 local copies at revision ${latest} after three 1 MiB blob writes, two held at ${baseline} with ${buffered.join("/")} bytes buffered`,
    );
    holdSlow = false;
    slowBody.pipe(slowPeer);
    await eventually(async () => {
      const revisions = await Promise.all(
        lagging.map((url) => appliedRevision(url)),
      );
      expect(revisions.sort()).toEqual([baseline, latest].sort());
    });

    // The reconnected stream must resume from the replica's last complete frame.
    const byte = await eventually(() => {
      const part = brokenBody.read(1);
      expect(part).toHaveLength(1);
      return part as Buffer;
    });
    await new Promise<void>((resolve, reject) =>
      brokenPeer.write(byte, (error) => (error ? reject(error) : resolve())),
    );
    const beforeBreak = broken.cursors.length;
    holdBroken = false;
    brokenPeer.destroy();
    brokenBody.destroy();
    await eventually(() =>
      expect(broken.cursors[beforeBreak]).toEqual(baselineReceipt),
    );
    await inBatches(urls, checkLocal);
    const hashes = await blobHashes(writer);
    expect(new Set(hashes).size).toBe(3);
    const beforeCrash = await insert(writer, "acknowledged before crash");
    await inBatches(followers, checkLocal);
    await incumbent.stop("SIGKILL");
    const beforeRestart = relays.map((relay) => relay.cursors.length);
    await expect(
      execute(followers[0], "INSERT INTO notes(body) VALUES ('paused')"),
    ).rejects.toThrow();
    await inBatches(followers, async (url) => {
      await checkLocal(url);
      expect(await blobHashes(url, true)).toEqual(hashes);
    });
    await startWriter();
    await waitForWriter();
    await eventually(() => execute(followers[0], "SELECT 1"));
    await insert(followers[0], "after writer restart");
    await inBatches(urls, checkLocal);
    const resumed = relays.flatMap((relay, i) =>
      relay.cursors.slice(beforeRestart[i]),
    );
    expect(resumed).toEqual(Array(followers.length).fill(beforeCrash));
    archive.access.available = true;
    await waitForArchive(writer, committed!.revision);
    console.log(
      `${elapsed()} all 99 offline replicas verified three blob hashes and resumed revision ${beforeCrash.revision} after writer restart; all 100 applied the next write`,
    );
  }, 600_000);
});
