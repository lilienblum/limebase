import assert from "node:assert/strict";
import {
  AbortMultipartUploadCommand,
  DeleteObjectsCommand,
  ListMultipartUploadsCommand,
  ListObjectsV2Command,
  ListObjectVersionsCommand,
  S3Client,
} from "@aws-sdk/client-s3";

export type StorageSettings = {
  backend: string;
  endpoint?: string;
  bucket: string;
  region: string;
  credentials: {
    accessKeyId: string;
    secretAccessKey: string;
    sessionToken?: string;
  };
  createBucket?: boolean;
  listVersions?: boolean;
};

function required(name: string) {
  const value = Bun.env[name];
  if (!value) throw new Error(`Set ${name} to run this storage suite`);
  return value;
}

export function r2Settings(): StorageSettings {
  const url = new URL(required("R2_ENDPOINT"));
  if (
    url.protocol !== "https:" ||
    !url.hostname.endsWith(".r2.cloudflarestorage.com") ||
    url.pathname !== "/" ||
    url.search ||
    url.hash ||
    url.username ||
    url.password
  ) {
    throw new Error(
      "R2_ENDPOINT must be the HTTPS S3 endpoint for your R2 account",
    );
  }
  return {
    backend: "Cloudflare R2",
    endpoint: url.origin,
    region: "auto",
    bucket: required("R2_BUCKET"),
    credentials: {
      accessKeyId: required("R2_ACCESS_KEY_ID"),
      secretAccessKey: required("R2_SECRET_ACCESS_KEY"),
      sessionToken: Bun.env.R2_SESSION_TOKEN,
    },
  };
}

export function s3Settings(): StorageSettings {
  return {
    backend: "Amazon S3",
    endpoint: Bun.env.AWS_ENDPOINT_URL ?? Bun.env.AWS_ENDPOINT,
    region: required("AWS_REGION"),
    bucket: required("AWS_BUCKET"),
    credentials: {
      accessKeyId: required("AWS_ACCESS_KEY_ID"),
      secretAccessKey: required("AWS_SECRET_ACCESS_KEY"),
      sessionToken: Bun.env.AWS_SESSION_TOKEN,
    },
    listVersions: true,
  };
}

export function storageConnection({
  endpoint,
  region,
  bucket,
  credentials,
}: StorageSettings) {
  const env = Object.fromEntries(
    Object.entries(Bun.env).filter(
      ([name]) => !name.startsWith("AWS_") && !name.startsWith("R2_"),
    ),
  );
  Object.assign(env, {
    AWS_BUCKET: bucket,
    AWS_REGION: region,
    AWS_EC2_METADATA_DISABLED: "true",
    AWS_ACCESS_KEY_ID: credentials.accessKeyId,
    AWS_SECRET_ACCESS_KEY: credentials.secretAccessKey,
    ...(endpoint && {
      AWS_ENDPOINT: endpoint,
      AWS_ALLOW_HTTP: String(endpoint.startsWith("http://")),
    }),
    ...(credentials.sessionToken && {
      AWS_SESSION_TOKEN: credentials.sessionToken,
    }),
  });
  const client = new S3Client({
    endpoint,
    // The database processes receive only the endpoint chosen above.
    ignoreConfiguredEndpointUrls: true,
    region,
    credentials,
    forcePathStyle: true,
  });
  return { client, env };
}

// Bind cleanup to a generated run prefix; callers never pass a bucket-wide deletion prefix.
export function storageScope(
  s3: S3Client,
  bucket: string,
  purpose: "bench" | "e2e",
  listVersions = false,
) {
  const prefix = `limebase-${purpose}/${crypto.randomUUID()}/`;
  console.log("Storage test prefix", prefix);
  const ownedKey = (key?: string) => {
    assert(
      key && key.startsWith(prefix),
      "object store returned a key outside " + prefix,
    );
    return key;
  };
  return {
    prefix,
    async clean() {
      // A killed member can leave a multipart upload that object listings do not expose.
      let previousUpload: string | undefined;
      for (;;) {
        const page = await s3.send(
          new ListMultipartUploadsCommand({ Bucket: bucket, Prefix: prefix }),
        );
        const uploads = page.Uploads ?? [];
        if (!uploads.length) break;
        assert.notEqual(
          uploads[0].UploadId,
          previousUpload,
          "multipart cleanup made no progress under " + prefix,
        );
        previousUpload = uploads[0].UploadId;
        for (const upload of uploads) {
          assert(upload.UploadId, "missing multipart upload ID");
          await s3.send(
            new AbortMultipartUploadCommand({
              Bucket: bucket,
              Key: ownedKey(upload.Key),
              UploadId: upload.UploadId,
            }),
          );
        }
      }
      let previousFirst: string | undefined;
      for (;;) {
        let objects;
        if (listVersions) {
          const page = await s3.send(
            new ListObjectVersionsCommand({ Bucket: bucket, Prefix: prefix }),
          );
          objects = [
            ...(page.Versions ?? []),
            ...(page.DeleteMarkers ?? []),
          ].map(({ Key, VersionId }) => {
            assert(VersionId, "missing S3 version ID");
            return { Key: ownedKey(Key), VersionId };
          });
        } else {
          const page = await s3.send(
            new ListObjectsV2Command({ Bucket: bucket, Prefix: prefix }),
          );
          objects = (page.Contents ?? []).map(({ Key }) => ({
            Key: ownedKey(Key),
          }));
        }
        if (!objects.length) return;
        const first = JSON.stringify(objects[0]);
        assert.notEqual(
          first,
          previousFirst,
          "object-store cleanup made no progress under " + prefix,
        );
        previousFirst = first;
        const result = await s3.send(
          new DeleteObjectsCommand({
            Bucket: bucket,
            Delete: { Objects: objects, Quiet: true },
          }),
        );
        assert(
          !result.Errors?.length,
          "object store failed to delete test objects under " + prefix,
        );
      }
    },
  };
}
