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
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
} from "@aws-sdk/client-s3";
import {
  GenericContainer,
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
  testCluster,
} from "./cluster-scenarios";
import { buildTestServer, eventually, repo } from "./fixtures";

class RustFSContainer extends GenericContainer {
  constructor() {
    super("rustfs/rustfs:1.0.7");
    this.withExposedPorts(9000);
    // Docker may reassign an ephemeral port on restart. The running database
    // members must be able to reach the recovered bucket through the same URL.
    const socket = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: { data() {} },
    });
    this.hostConfig.PortBindings = {
      "9000/tcp": [{ HostIp: socket.hostname, HostPort: String(socket.port) }],
    };
    socket.stop(true);
  }
}

describe.serial("RustFS", () => {
  buildTestServer();
  let container: StartedTestContainer;
  let s3: S3Client;
  let env: NodeJS.ProcessEnv;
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
    s3 = new S3Client({ endpoint, region, credentials, forcePathStyle: true });
    await s3.send(new CreateBucketCommand({ Bucket: bucket }));
    env = {
      ...Object.fromEntries(
        Object.entries(Bun.env).filter(([key]) => !key.startsWith("AWS_")),
      ),
      AWS_ENDPOINT: endpoint,
      AWS_BUCKET: bucket,
      AWS_REGION: region,
      AWS_ALLOW_HTTP: "true",
      AWS_ACCESS_KEY_ID: credentials.accessKeyId,
      AWS_SECRET_ACCESS_KEY: credentials.secretAccessKey,
      AWS_EC2_METADATA_DISABLED: "true",
      AWS_MAX_ATTEMPTS: "1",
    };
  }, 180_000);

  afterAll(async () => {
    s3?.destroy();
    await container?.stop({ remove: true, removeVolumes: true });
  }, 30_000);

  test("S3 publication faults, recovery, cleanup, and read counts", async () => {
    await Bun.$`cargo test --locked -p limebase --lib tests::s3_ -- --ignored --test-threads=1`
      .cwd(repo)
      .env(env);
  }, 1_200_000);

  testCluster((name, databases) => clusterWorkspace(name, databases, env));

  test("cold recovery isolates missing and corrupted checkpoints and resumes after repair", async () => {
    const names = ["healthy", "missing", "damaged"];
    const { start, startNode, store, prefix } = await clusterWorkspace(
      "checkpoint-repair",
      names,
      env,
    );
    const seed = await start([
      ...store,
      ...names.flatMap((name) => ["--database", name]),
    ]);
    for (const name of names) {
      await execute(
        seed.url + "/databases/" + name,
        `CREATE TABLE notes AS SELECT '${name}' AS body`,
      );
    }
    await seed.stop();

    const saved = new Map<string, Uint8Array>();
    for (const name of ["missing", "damaged"]) {
      const objects = await s3.send(
        new ListObjectsV2Command({
          Bucket: bucket,
          Prefix: prefix + "/" + name + "/images/",
        }),
      );
      expect(objects.Contents).toHaveLength(1);
      const key = objects.Contents![0].Key!;
      const image = await s3.send(
        new GetObjectCommand({ Bucket: bucket, Key: key }),
      );
      const bytes = await image.Body!.transformToByteArray();
      expect(bytes.length).toBeGreaterThan(0);
      saved.set(key, bytes);
      if (name === "missing") {
        await s3.send(new DeleteObjectCommand({ Bucket: bucket, Key: key }));
      } else {
        const damaged = Uint8Array.from(bytes);
        damaged[damaged.length - 1] ^= 1;
        await s3.send(
          new PutObjectCommand({ Bucket: bucket, Key: key, Body: damaged }),
        );
      }
    }

    const [base] = nodeAddresses(1);
    await startNode(base);
    const healthy = base + "/databases/healthy";
    await leaderOf([healthy]);
    await execute(healthy, "INSERT INTO notes VALUES ('still writable')");
    expect((await fetch(base + "/ready")).status).toBe(204);
    for (const name of ["missing", "damaged"]) {
      const url = base + "/databases/" + name;
      for (const probe of ["/ready", "/ready/leader", "/ready/local"]) {
        expect((await fetch(url + probe)).status).toBe(503);
      }
      await expect(
        execute(url, selectNotes, { read: "replica" }),
      ).rejects.toThrow(/^HTTP 503:/);
      await expect(
        execute(url, "INSERT INTO notes VALUES ('unverified')"),
      ).rejects.toThrow(/^HTTP 503:/);
    }
    for (const [key, bytes] of saved) {
      await s3.send(
        new PutObjectCommand({ Bucket: bucket, Key: key, Body: bytes }),
      );
    }
    for (const name of ["missing", "damaged"]) {
      const url = base + "/databases/" + name;
      await leaderOf([url]);
      await eventually(() => expectNotes(url, [name], true));
      await execute(url, "INSERT INTO notes VALUES ('repaired')");
      await expectNotes(url, [name, "repaired"]);
    }
    await expectNotes(healthy, ["healthy", "still writable"]);
  }, 90_000);

  test("one load-balanced SQL endpoint serves replica reads while RustFS is stopped", async () => {
    const docker = (await getContainerRuntimeClient()).container;
    const rustfsContainer = docker.getById(container.getId());

    const { startNode } = await clusterWorkspace(
      "cluster-bucket-outage",
      ["orders", "reports"],
      env,
    );
    const [ingressOrigin, ...members] = nodeAddresses(4);
    const urls = members.map((origin, i) => origin + `/members/${i}/db`);
    const warm = urls.slice(0, 2);
    const cold = urls[2];
    await Promise.all(warm.map((url) => startNode(url, urls)));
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

      // The third configured member has never had a local disk or a bucket connection.
      await startNode(cold, urls);
      await eventually(async () =>
        expect((await fetch(cold + "/ready")).status).toBe(204),
      );
      const coldOrders = cold + "/databases/orders";
      expect((await fetch(coldOrders + "/ready/local")).status).toBe(503);
      await expect(
        execute(coldOrders, selectNotes, { read: "local" }),
      ).rejects.toThrow(/^HTTP 503:/);
      const forwarded = await execute(coldOrders, selectNotes, {
        read: "replica",
        minimum: revision!,
      });
      expect(forwarded.result.rows).toEqual([
        [{ type: "text", value: "durable" }],
      ]);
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
      expect(routed).toEqual(new Set(urls));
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

    await eventually(() => expectNotes(url, ["durable"]), 30_000);
    await execute(url, "INSERT INTO notes VALUES ('recovered')");
    await expectNotes(url, ["durable", "recovered"]);
    await eventually(() => expectNotes(reports, ["report"]));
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
