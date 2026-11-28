import { afterAll, describe, expect, onTestFinished, test } from "bun:test";
import {
  DeleteObjectCommand,
  GetObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  type S3Client,
} from "@aws-sdk/client-s3";
import {
  clusterWorkspace,
  execute,
  expectNotes,
  leaderOf,
  nodeAddresses,
  selectNotes,
  testCluster,
} from "./cluster-scenarios";
import {
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
  repo,
} from "./fixtures";
import { testSqliteTransfer } from "./sqlite-transfer";
import {
  storageConnection,
  storageScope,
  type StorageSettings,
} from "./storage";

type Fixture = {
  client: S3Client;
  bucket: string;
  env: NodeJS.ProcessEnv;
  scope: ReturnType<typeof storageScope>;
};

export function cloudStorageSuite(settings: StorageSettings) {
  describe.serial(settings.backend, () => {
    buildTestServer();
    const { client, env } = storageConnection(settings);
    const scope = storageScope(
      client,
      settings.bucket,
      "e2e",
      settings.listVersions,
    );
    afterAll(async () => {
      try {
        await scope.clean();
      } finally {
        client.destroy();
      }
    }, 300_000);
    testStorage(() => ({ client, env, bucket: settings.bucket, scope }));
  });
}

export function testStorage(fixture: () => Fixture) {
  testSqliteTransfer(fixture);
  test("embedded members use only the host's database and peer settings", async () => {
    const { env, bucket, scope } = fixture();
    const build =
      await Bun.$`cargo test --locked -p limebase-server --test embedded_storage --no-run --message-format=json-render-diagnostics`
        .cwd(repo)
        .text();
    const executable = build
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line))
      .find(
        (artifact) =>
          artifact.target?.name === "embedded_storage" && artifact.executable,
      )?.executable;
    if (!executable) throw new Error("missing embedded test executable");
    const poison = "http://127.0.0.1:1";
    const child = Bun.spawn([executable, "--ignored", "--nocapture"], {
      cwd: repo,
      stdout: "inherit",
      stderr: "inherit",
      // Only the test fixture reads stdin. The embedding API receives ordinary Rust values.
      stdin: new Blob([
        JSON.stringify({
          bucket,
          region: env.LIMEBASE_STORAGE_REGION,
          endpoint: env.LIMEBASE_STORAGE_ENDPOINT,
          access_key: env.LIMEBASE_STORAGE_ACCESS_KEY_ID,
          secret_key: env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY,
          token: env.LIMEBASE_STORAGE_SESSION_TOKEN,
          virtual_hosted_style_request:
            env.LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST === "true",
          prefix: scope.prefix + "embedded",
        }),
      ]),
      env: {
        ...env,
        LIMEBASE_STORAGE_BUCKET: "wrong-bucket",
        LIMEBASE_STORAGE_REGION: "wrong-region",
        LIMEBASE_STORAGE_ACCESS_KEY_ID: "wrong-key",
        LIMEBASE_STORAGE_SECRET_ACCESS_KEY: "wrong-secret",
        LIMEBASE_STORAGE_SESSION_TOKEN: "wrong-token",
        LIMEBASE_STORAGE_ENDPOINT: poison,
        LIMEBASE_STORAGE_ALLOW_HTTP: "false",
        LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST: "false",
        LIMEBASE_AUTH_TOKEN: "wrong-client",
        LIMEBASE_REPLICATION_TOKEN: "wrong-peer",
        LIMEBASE_ENCRYPTION_KEY: "invalid",
        HTTP_PROXY: poison,
        http_proxy: poison,
        HTTPS_PROXY: poison,
        https_proxy: poison,
        ALL_PROXY: poison,
        all_proxy: poison,
        NO_PROXY: "",
        no_proxy: "",
        SSL_CERT_FILE: "/missing/ca.pem",
        SSL_CERT_DIR: "/missing/roots",
        TURSO_TMPDIR: "/missing/scratch",
        SQLITE_TMPDIR: "/missing/scratch",
      },
    });
    onTestFinished(async () => {
      if (child.exitCode === null && child.signalCode === null)
        child.kill("SIGKILL");
      await child.exited;
    });
    expect(await child.exited).toBe(0);
  }, 1_200_000);

  test("S3 publication faults, recovery, cleanup, and read counts", async () => {
    const { env, scope } = fixture();
    await Bun.$`cargo test --locked -p limebase --lib tests::s3_ -- --ignored --test-threads=1`
      .cwd(repo)
      .env({ ...env, LIMEBASE_S3_TEST_PREFIX: scope.prefix });
  }, 1_200_000);

  testCluster((name, databases) => {
    const { env, scope } = fixture();
    return clusterWorkspace(name, databases, env, scope.prefix);
  });

  test("cold recovery isolates missing and corrupted checkpoints and resumes after repair", async () => {
    const { client: s3, bucket, env, scope } = fixture();
    const names = ["healthy", "missing", "damaged"];
    const { startNode, prefix } = await clusterWorkspace(
      "checkpoint-repair",
      names,
      env,
      scope.prefix,
    );
    // Prepare one checkpoint per database in the bucket before the first
    // cluster owner publishes its own election and recovery records.
    for (const name of names) {
      const sql = `CREATE TABLE notes AS SELECT '${name}' AS body`;
      await Bun.$`${binary} query --s3 --storage-prefix ${prefix} --database ${name} ${sql}`
        .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
        .quiet();
    }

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
      await eventually(() => expectNotes(url, [name], true));
      // Repair can restore the local snapshot before the leader has fenced
      // this database. Only writer readiness admits the next mutation.
      await eventually(async () =>
        expect((await fetch(url + "/ready/leader")).status).toBe(204),
      );
      await execute(url, "INSERT INTO notes VALUES ('repaired')");
      await expectNotes(url, [name, "repaired"]);
    }
    await expectNotes(healthy, ["healthy", "still writable"]);
  }, 300_000);
}
