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
  allowHttp?: boolean;
  virtualHostedStyle?: boolean;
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

function r2Endpoint() {
  const url = new URL(required("LIMEBASE_STORAGE_ENDPOINT"));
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
      "LIMEBASE_STORAGE_ENDPOINT must be the HTTPS S3 endpoint for your R2 account",
    );
  }
  return url.origin;
}

function enabled(name: string) {
  const value = Bun.env[name]?.toLowerCase();
  if (value === undefined || ["0", "false", "off", "no", "n"].includes(value))
    return false;
  if (["1", "true", "on", "yes", "y"].includes(value)) return true;
  throw new Error(`${name} must be a boolean`);
}

export function cloudSettings(
  backend: "Amazon S3" | "Cloudflare R2",
): StorageSettings {
  const r2 = backend === "Cloudflare R2";
  return {
    backend,
    endpoint: r2 ? r2Endpoint() : Bun.env.LIMEBASE_STORAGE_ENDPOINT,
    allowHttp: enabled("LIMEBASE_STORAGE_ALLOW_HTTP"),
    virtualHostedStyle: enabled(
      "LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST",
    ),
    region: Bun.env.LIMEBASE_STORAGE_REGION ?? (r2 ? "auto" : "us-east-1"),
    bucket: required("LIMEBASE_STORAGE_BUCKET"),
    credentials: {
      accessKeyId: required("LIMEBASE_STORAGE_ACCESS_KEY_ID"),
      secretAccessKey: required("LIMEBASE_STORAGE_SECRET_ACCESS_KEY"),
      sessionToken: Bun.env.LIMEBASE_STORAGE_SESSION_TOKEN,
    },
    listVersions: !r2,
  };
}

export function storageConnection({
  endpoint,
  allowHttp = false,
  virtualHostedStyle = false,
  region,
  bucket,
  credentials,
}: StorageSettings) {
  if (endpoint && new URL(endpoint).protocol === "http:" && !allowHttp) {
    throw new Error(
      "Set LIMEBASE_STORAGE_ALLOW_HTTP=true to use an HTTP endpoint",
    );
  }
  const env = Object.fromEntries(
    Object.entries(Bun.env).filter(
      ([name]) => !name.startsWith("LIMEBASE_STORAGE_"),
    ),
  );
  Object.assign(env, {
    LIMEBASE_STORAGE_BUCKET: bucket,
    LIMEBASE_STORAGE_REGION: region,
    LIMEBASE_STORAGE_ACCESS_KEY_ID: credentials.accessKeyId,
    LIMEBASE_STORAGE_SECRET_ACCESS_KEY: credentials.secretAccessKey,
    LIMEBASE_STORAGE_ALLOW_HTTP: String(allowHttp),
    LIMEBASE_STORAGE_VIRTUAL_HOSTED_STYLE_REQUEST: String(virtualHostedStyle),
    ...(endpoint && { LIMEBASE_STORAGE_ENDPOINT: endpoint }),
    ...(credentials.sessionToken && {
      LIMEBASE_STORAGE_SESSION_TOKEN: credentials.sessionToken,
    }),
  });
  const client = new S3Client({
    endpoint,
    // The database processes receive only the endpoint chosen above.
    ignoreConfiguredEndpointUrls: true,
    region,
    credentials,
    forcePathStyle: !virtualHostedStyle,
    // A custom virtual-hosted endpoint already includes the bucket.
    ...(endpoint &&
      virtualHostedStyle && {
        endpointProvider: () => ({ url: new URL(endpoint) }),
      }),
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
