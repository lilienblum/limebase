import {
  afterAll,
  beforeAll,
  describe,
  expect,
  onTestFinished,
  test,
} from "bun:test";
import {
  CreateBucketCommand,
  CreateMultipartUploadCommand,
  DeleteBucketCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  ListObjectVersionsCommand,
  ListMultipartUploadsCommand,
  PutBucketVersioningCommand,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import {
  Wait,
  getContainerRuntimeClient,
  type StartedTestContainer,
} from "testcontainers";
import {
  advertisedLeader,
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  selectNotes,
  waitForMembers,
} from "./cluster-scenarios";
import {
  authToken,
  buildTestServer,
  decodeCommit,
  eventually,
  httpReceipt,
  workspace,
} from "./fixtures";
import { testClusterCoordination } from "./cluster-coordination";
import { testColdRecovery } from "./cold-recovery";
import { RustFSContainer } from "./rustfs-container";
import { storageScope, storageConnection } from "./storage";
import { testStorage } from "./storage-scenarios";
import { testTransferResume } from "./transfer-resume";

describe.serial("RustFS", () => {
  buildTestServer();
  let container: StartedTestContainer;
  let s3: S3Client;
  let env: NodeJS.ProcessEnv;
  let scope: ReturnType<typeof storageScope>;
  const bucket = "limebase-integration-tests";

  beforeAll(async () => {
    const credentials = {
      accessKeyId: crypto.randomUUID().replaceAll("-", "").slice(0, 20),
      secretAccessKey: crypto.randomUUID().replaceAll("-", ""),
    };
    const region = "us-east-1";
    container = await new RustFSContainer()
      .withEnvironment({
        RUSTFS_ACCESS_KEY: credentials.accessKeyId,
        RUSTFS_SECRET_KEY: credentials.secretAccessKey,
        RUSTFS_CONSOLE_ENABLE: "false",
      })
      .withWaitStrategy(Wait.forHttp("/health/ready", 9000))
      .start();
    const endpoint = `http://127.0.0.1:${container.getMappedPort(9000)}`;
    ({ client: s3, env } = storageConnection({
      backend: "RustFS",
      allowHttp: true,
      bucket,
      region,
      endpoint,
      credentials,
    }));
    await s3.send(new CreateBucketCommand({ Bucket: bucket }));
    scope = storageScope(s3, bucket, "e2e");
  }, 180_000);

  afterAll(async () => {
    try {
      await scope?.clean();
    } finally {
      s3?.destroy();
      await container?.stop({ remove: true, removeVolumes: true });
    }
  }, 180_000);

  test("a stalled recovery index leaves writes and strong reads available", async () => {
    const release = Promise.withResolvers<void>();
    let indexWrites = 0;
    let publishedIndexes = 0;
    let countRead = false;
    let commitGets = 0;
    const gate = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(request) {
        const url = new URL(request.url);
        const refreshing =
          request.method === "PUT" &&
          url.pathname.endsWith("/recovery-index-v1");
        if (refreshing && ++indexWrites === 1) await release.promise;
        if (
          countRead &&
          request.method === "GET" &&
          url.pathname.includes("/commits/")
        )
          commitGets++;
        const response = await fetch(
          env.LIMEBASE_STORAGE_ENDPOINT + url.pathname + url.search,
          {
            method: request.method,
            headers: request.headers,
            body: request.body,
            redirect: "manual",
          },
        );
        if (refreshing && response.ok) publishedIndexes++;
        return response;
      },
    });
    try {
      const { start } = await workspace(
        "index-stall",
        scope.prefix + "index-stall",
        {
          ...env,
          LIMEBASE_STORAGE_ENDPOINT: gate.url.origin,
        },
      );
      const { url } = await start(["--s3", "--commit-durability", "bucket"]);
      const origin = await execute(
        url,
        "CREATE TABLE counter AS SELECT 0 AS n",
      );
      await execute(url, "SELECT n FROM counter");
      for (let revision = 2; revision <= 98; revision++) {
        const result = await execute(url, "UPDATE counter SET n=n+1");
        expect(result.revision).toBe(
          String(Number(origin.revision) + revision - 1),
        );
      }
      expect(indexWrites).toBe(1);
      countRead = true;
      const { result } = await execute(url, "SELECT n FROM counter");
      expect(result.rows).toEqual([[{ type: "integer", value: "97" }]]);
      expect(commitGets).toBeLessThan(8);
      countRead = false;
      release.resolve();
      // Revisions 64 and 96 coalesce while 32 is uploading.
      await eventually(() => expect(publishedIndexes).toBe(2));
    } finally {
      release.resolve();
      gate.stop(true);
    }
  }, 60_000);

  function stallPublication() {
    const reachedSlot = Promise.withResolvers<void>();
    const releaseSlot = Promise.withResolvers<void>();
    let blockedPath: string | undefined;
    const gate = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      idleTimeout: 75,
      async fetch(request) {
        const url = new URL(request.url);
        if (request.method === "PUT" && url.pathname === blockedPath) {
          reachedSlot.resolve();
          await releaseSlot.promise;
        }
        // Preserve the original signed Host header while forwarding to RustFS.
        return fetch(
          env.LIMEBASE_STORAGE_ENDPOINT + url.pathname + url.search,
          {
            method: request.method,
            headers: request.headers,
            body: request.body,
            redirect: "manual",
          },
        );
      },
    });
    return {
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: gate.url.origin },
      block(key: string) {
        blockedPath = "/" + bucket + "/" + key;
      },
      reached: reachedSlot.promise,
      release: releaseSlot.resolve,
      async stop() {
        releaseSlot.resolve();
        await gate.stop(true);
      },
    };
  }

  test("a durable connection reads the latest local write and waits for bucket publication on commit", async () => {
    const gate = stallPublication();
    try {
      const { startNode, prefix } = await clusterWorkspace(
        "stream-publication",
        [],
        gate.env,
        scope.prefix,
      );
      const urls = nodeAddresses(2);
      await Promise.all(urls.map((url) => startNode(url)));
      const leader = await leaderOf(urls);
      const replica = urls.find((url) => url !== leader)!;
      const before = await execute(
        leader + "/durable",
        "CREATE TABLE notes AS SELECT 'first' AS body",
      );
      await eventually(() => expectNotes(replica, ["first"], true));
      const next = BigInt(before.revision!) + 1n;
      const slot = prefix + "/commits/" + next.toString().padStart(20, "0");
      gate.block(slot);
      const local = await execute(
        leader,
        "INSERT INTO notes VALUES ('second')",
      );
      expect(local.revision).toBe(String(next));
      await gate.reached;
      await expectNotes(leader, ["first", "second"]);
      const slots = await s3.send(
        new ListObjectsV2Command({ Bucket: bucket, Prefix: slot }),
      );
      expect(slots.KeyCount).toBe(0);
      await expectNotes(replica, ["first"], true);
      await expectNotes(replica + "/durable", ["first", "second"]);
      await expect(
        execute(replica, selectNotes, {
          read: "replica",
          minimum: String(next),
        }),
      ).rejects.toThrow(/^HTTP 503:/);
      // Forward the stronger request through the follower. Its data is locally
      // visible on the leader while the caller is still waiting for the bucket.
      let confirmed = false;
      const strict = execute(
        replica + "/durable",
        "INSERT INTO notes VALUES ('third')",
      ).then((result) => {
        confirmed = true;
        return result;
      });
      await eventually(() => expectNotes(leader, ["first", "second", "third"]));
      expect(confirmed).toBe(false);
      gate.release();
      const durableRevision = next + 1n;
      expect((await strict).revision).toBe(String(durableRevision));
      const committed = await s3.send(
        new GetObjectCommand({
          Bucket: bucket,
          Key:
            prefix + "/commits/" + durableRevision.toString().padStart(20, "0"),
        }),
      );
      expect(
        decodeCommit(await committed.Body!.transformToByteArray()).receipt
          .revision,
      ).toBe(Number(durableRevision));
      await eventually(() =>
        expectNotes(replica, ["first", "second", "third"], true),
      );
    } finally {
      await gate.stop();
    }
  }, 90_000);

  test("a durable connection returns the recoverable receipt when bucket confirmation times out", async () => {
    const gate = stallPublication();
    try {
      const { startNode, prefix, nodeDir } = await clusterWorkspace(
        "confirmation-timeout",
        [],
        gate.env,
        scope.prefix,
      );
      const urls = nodeAddresses(2);
      const nodes = await Promise.all(urls.map((url) => startNode(url)));
      const leader = await leaderOf(urls);
      const follower = urls.find((url) => url !== leader)!;
      const created = await execute(
        leader + "/durable",
        "CREATE TABLE notes (body TEXT)",
      );
      const revision = Number(created.revision!) + 1;
      const slot = prefix + "/commits/" + String(revision).padStart(20, "0");
      gate.block(slot);
      // This insert is intentionally unsafe to retry. Recovery must contain it exactly once.
      const pending = fetch(follower + "/durable/v1/pipeline", {
        method: "POST",
        headers: {
          authorization: "Bearer " + authToken,
          "content-type": "application/json",
        },
        body: JSON.stringify({
          requests: [
            {
              type: "execute",
              stmt: { sql: "INSERT INTO notes VALUES ('paid')" },
            },
          ],
        }),
        signal: AbortSignal.timeout(60_000),
      });
      await gate.reached;
      const response = await pending;
      expect(response.status).toBe(503);
      expect(await response.text()).toMatch(/local commit succeeded/i);
      expect(response.headers.get("x-limebase-commit-revision")).toBe(
        String(revision),
      );
      const id = response.headers.get("x-limebase-commit-id");
      expect(id).toMatch(/^[0-9a-f-]{36}$/);
      await expectNotes(leader, ["paid"]);
      const slots = await s3.send(
        new ListObjectsV2Command({ Bucket: bucket, Prefix: slot }),
      );
      expect(slots.KeyCount).toBe(0);
      gate.release();
      await eventually(async () => {
        const stored = await s3.send(
          new GetObjectCommand({ Bucket: bucket, Key: slot }),
        );
        const { receipt } = decodeCommit(
          await stored.Body!.transformToByteArray(),
        );
        expect({ revision, id }).toEqual(httpReceipt(receipt));
      });
      // Recover on the same advertised URL with an empty disk and no surviving peers.
      await Promise.all(nodes.map((node) => node.stop("SIGKILL")));
      const replacement = await startNode(leader, {
        cwd: nodeDir(leader) + "-empty",
      });
      await eventually(
        () => expectNotes(replacement.url, ["paid"], true),
        60_000,
      );
    } finally {
      await gate.stop();
    }
  }, 120_000);

  test("a failed storage run cleans its objects and preserves a neighboring prefix", async () => {
    const neighbor = "limebase-bench/" + crypto.randomUUID() + "/control";
    const control = { Bucket: bucket, Key: neighbor };
    await s3.send(new PutObjectCommand({ ...control, Body: "untouched" }));
    try {
      for (const listVersions of [false, true]) {
        const run = storageScope(s3, bucket, "bench", listVersions);
        const fail = async () => {
          try {
            await s3.send(
              new PutObjectCommand({
                Bucket: bucket,
                Key: run.prefix + "round-0/probe",
                Body: "temporary",
              }),
            );
            throw new Error("interrupted workload");
          } finally {
            await run.clean();
          }
        };
        await expect(fail()).rejects.toThrow("interrupted workload");
        const listing = await s3.send(
          new ListObjectsV2Command({ Bucket: bucket, Prefix: run.prefix }),
        );
        expect(listing.KeyCount).toBe(0);
      }
      const saved = await s3.send(new GetObjectCommand(control));
      expect(await saved.Body!.transformToString()).toBe("untouched");
    } finally {
      await s3.send(new DeleteObjectCommand(control));
    }
  });

  test("S3 cleanup removes old versions, delete markers, and unfinished uploads", async () => {
    const Bucket = "limebase-version-cleanup";
    await s3.send(new CreateBucketCommand({ Bucket }));
    await s3.send(
      new PutBucketVersioningCommand({
        Bucket,
        VersioningConfiguration: { Status: "Enabled" },
      }),
    );
    const run = storageScope(s3, Bucket, "e2e", true);
    const target = { Bucket, Key: run.prefix + "database" };
    try {
      await s3.send(new PutObjectCommand({ ...target, Body: "original" }));
      await s3.send(new PutObjectCommand({ ...target, Body: "updated" }));
      await s3.send(new DeleteObjectCommand(target));
      await s3.send(
        new CreateMultipartUploadCommand({
          Bucket,
          Key: run.prefix + "upload",
        }),
      );
      const before = await s3.send(new ListObjectVersionsCommand({ Bucket }));
      expect(before.Versions).toHaveLength(2);
      expect(before.DeleteMarkers).toHaveLength(1);
    } finally {
      await run.clean();
    }
    const versions = await s3.send(new ListObjectVersionsCommand({ Bucket }));
    expect(versions.Versions ?? []).toHaveLength(0);
    expect(versions.DeleteMarkers ?? []).toHaveLength(0);
    const uploads = await s3.send(new ListMultipartUploadsCommand({ Bucket }));
    expect(uploads.Uploads ?? []).toHaveLength(0);
    await s3.send(new DeleteBucketCommand({ Bucket }));
  }, 30_000);

  testStorage(() => ({ client: s3, env, bucket, scope }));
  testTransferResume(() => ({ s3, env, bucket, parentPrefix: scope.prefix }));
  testColdRecovery(() => ({ s3, env, bucket, parentPrefix: scope.prefix }));
  testClusterCoordination(() => ({
    s3,
    env,
    bucket,
    parentPrefix: scope.prefix,
  }));

  test("one load-balanced SQL endpoint serves replica reads while RustFS is stopped", async () => {
    const docker = (await getContainerRuntimeClient()).container;
    const rustfsContainer = docker.getById(container.getId());

    const { startNode } = await clusterWorkspace(
      "cluster-bucket-outage",
      ["orders", "reports"],
      env,
      scope.prefix,
    );
    const [ingressOrigin, ...members] = nodeAddresses(4);
    const urls = members.map((origin, i) => origin + `/members/${i}/db`);
    const warm = urls.slice(0, 2);
    const cold = urls[2];
    await Promise.all(warm.map((url) => startNode(url)));
    await Promise.all(warm.map((url) => waitForMembers(url, warm)));
    const orderUrls = warm.map((url) => url + "/databases/orders");
    await leaderOf(orderUrls);
    const reportUrls = warm.map((url) => url + "/databases/reports");
    await leaderOf(reportUrls);

    // One pool checks one path for every request. It forwards the client's
    // headers and never examines the SQL or retries a failed mutation.
    let cursor = 0;
    const routed = new Set<string>();
    const ingress = Bun.serve({
      hostname: "127.0.0.1",
      port: Number(new URL(ingressOrigin).port),
      async fetch(request) {
        const healthy = (
          await Promise.all(
            urls.map(async (url) => {
              try {
                const health = await fetch(url + "/ready", {
                  signal: AbortSignal.timeout(2000),
                });
                return health.status === 204 ? url : null;
              } catch {
                return null;
              }
            }),
          )
        ).filter((url) => url !== null);
        if (healthy.length === 0)
          return new Response("no healthy upstream", { status: 502 });
        const backend = healthy[cursor++ % healthy.length];
        routed.add(backend);
        return fetch(
          new Request(backend + new URL(request.url).pathname, request),
        );
      },
    });
    onTestFinished(() => ingress.stop(true));
    const url = ingress.url.origin + "/databases/orders";
    const reports = ingress.url.origin + "/databases/reports";
    await execute(url, "CREATE TABLE notes (body TEXT)");
    await execute(reports, "CREATE TABLE notes AS SELECT 'report' AS body");
    const { revision } = await execute(
      url,
      "INSERT INTO notes VALUES ('durable')",
    );
    expect(revision).toMatch(/^[1-9][0-9]*$/);
    await Promise.all(
      orderUrls.map((node) =>
        eventually(() => expectNotes(node, ["durable"], true)),
      ),
    );
    await Promise.all(
      reportUrls.map((node) =>
        eventually(() => expectNotes(node, ["report"], true)),
      ),
    );

    await docker.stop(rustfsContainer, { timeout: 1000 });
    try {
      expect((await docker.inspect(rustfsContainer)).State.Running).toBe(false);
      await eventually(async () => {
        for (const node of [...orderUrls, ...reportUrls]) {
          expect(await advertisedLeader(node)).toBeNull();
          const leader = await fetch(node + "/ready/leader", {
            signal: AbortSignal.timeout(3000),
          });
          expect(leader.status).toBe(503);
        }
      }, 30_000);

      // A fresh process cannot learn its peers while the bucket is down. The
      // ingress must keep sending replica reads to an already-ready member.
      await startNode(cold);
      const coldOrders = cold + "/databases/orders";
      expect((await fetch(cold + "/ready")).status).toBe(503);
      expect((await fetch(coldOrders + "/ready/local")).status).toBe(503);
      await expect(
        execute(coldOrders, selectNotes, {
          read: "replica",
          minimum: revision!,
        }),
      ).rejects.toThrow(/^HTTP 503:/);
      await expect(
        execute(coldOrders, "INSERT INTO notes VALUES ('cold offline')"),
      ).rejects.toThrow(/^HTTP 503:/);
      routed.clear();
      for (let i = 0; i < urls.length; i++) {
        const { result } = await execute(url, selectNotes, {
          read: "replica",
          minimum: revision!,
        });
        expect(result.rows).toEqual([[{ type: "text", value: "durable" }]]);
      }
      expect(routed).toEqual(new Set(warm));
      const report = await execute(reports, selectNotes, { read: "replica" });
      expect(report.result.rows).toEqual([[{ type: "text", value: "report" }]]);
      await expect(
        execute(reports, "INSERT INTO notes VALUES ('offline')"),
      ).rejects.toThrow(/^HTTP 503:/);
      await expect(
        execute(url, "INSERT INTO notes VALUES ('offline')"),
      ).rejects.toThrow(/^HTTP 503:/);
      await expect(execute(url, selectNotes)).rejects.toThrow(/^HTTP 503:/);
      await expect(
        execute(url, selectNotes, {
          read: "replica",
          minimum: "18446744073709551615",
        }),
      ).rejects.toThrow(/^HTTP 503:/);
    } finally {
      await docker.start(rustfsContainer);
    }

    // The pool admits a node when any database is ready. Wait for both leader
    // routes on every backend before checking single-attempt writes through it.
    await Promise.all(
      urls.flatMap((node) => [
        eventually(
          () => expectNotes(node + "/databases/orders", ["durable"]),
          30_000,
        ),
        eventually(
          () => expectNotes(node + "/databases/reports", ["report"]),
          30_000,
        ),
      ]),
    );
    await execute(url, "INSERT INTO notes VALUES ('recovered')");
    await expectNotes(url, ["durable", "recovered"]);
    await expectNotes(reports, ["report"]);
    await execute(reports, "INSERT INTO notes VALUES ('reports recovered')");
    await eventually(() =>
      expectNotes(cold + "/databases/orders", ["durable", "recovered"], true),
    );
    await eventually(() =>
      expectNotes(
        cold + "/databases/reports",
        ["report", "reports recovered"],
        true,
      ),
    );
  }, 90_000);
});
