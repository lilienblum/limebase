import { afterAll, beforeAll, describe, expect, test } from "bun:test";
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
import { Wait, type StartedTestContainer } from "testcontainers";
import { buildTestServer } from "../helpers/fixtures";
import { RustFSContainer } from "../helpers/rustfs-container";
import {
  storageScope,
  storageConnection,
  type StorageSettings,
} from "../helpers/storage";
import { storageCases } from "../helpers/storage-scenarios";
import { verifyTransferResume } from "../helpers/transfer-resume";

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
    const settings: StorageSettings = {
      backend: "RustFS",
      allowHttp: true,
      bucket,
      region,
      endpoint,
      credentials,
    };
    ({ client: s3, env } = storageConnection(settings));
    await s3.send(new CreateBucketCommand({ Bucket: bucket }));
    scope = storageScope(s3, bucket);
  }, 180_000);

  afterAll(async () => {
    try {
      await scope?.clean();
    } finally {
      s3?.destroy();
      await container?.stop({ remove: true, removeVolumes: true });
    }
  }, 180_000);

  test("a failed storage run cleans its objects and preserves a neighboring prefix", async () => {
    const neighbor = "limebase-e2e/" + crypto.randomUUID() + "/control";
    const control = { Bucket: bucket, Key: neighbor };
    await s3.send(new PutObjectCommand({ ...control, Body: "untouched" }));
    try {
      for (const listVersions of [false, true]) {
        const run = storageScope(s3, bucket, listVersions);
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
    const run = storageScope(s3, Bucket, true);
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

  for (const { name, run, timeout } of storageCases) {
    test(name, () => run({ client: s3, env, bucket, scope }), timeout);
  }
  test(
    "SIGKILL resumes native import backup and verified SQLite export",
    () => verifyTransferResume({ s3, env, bucket, parentPrefix: scope.prefix }),
    180_000,
  );
});
