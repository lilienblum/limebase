import assert from "node:assert/strict";
import { ListObjectsV2Command, S3Client } from "@aws-sdk/client-s3";
import { describe, test } from "bun:test";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import {
  advertisedPrimary,
  appliedRevision,
  execute,
  expectNotes,
  nodeAddresses,
  selectNotes,
} from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  buildTestServer,
  eventually,
} from "../helpers/fixtures";

describe("Fixed primary recovery", () => {
  buildTestServer();

  test(
    "recovery leaves a replica on its configured primary until the operator repoints it",
    () =>
      withArchive(async (env) => {
        const [oldPrimary, replacement, follower] = nodeAddresses(3, "main");
        const room = await clusterWorkspace(
          "fixed-primary-recovery",
          ["main"],
          env,
        );
        const original = await room.startNode(oldPrimary);
        let replica = await room.startNode(follower, { writerUrl: oldPrimary });
        await eventually(() => execute(oldPrimary, "SELECT 1"));
        const initial = await execute(
          oldPrimary,
          "CREATE TABLE notes AS SELECT 'initial' AS body",
        );
        await waitForArchive(oldPrimary, Number(initial.revision));
        await eventually(async () =>
          assert.equal(
            await appliedRevision(follower),
            Number(initial.revision),
          ),
        );
        await original.stop("SIGKILL");

        await room.recover(room.nodeDir(replacement));
        await room.startNode(replacement);
        await eventually(() => execute(replacement, selectNotes));
        const recovered = await execute(
          replacement,
          "INSERT INTO notes VALUES ('recovered')",
        );
        const recoveredRevision = recovered.revision;
        assert(recoveredRevision);
        await waitForArchive(replacement, Number(recoveredRevision));

        // A replica can see the new history in the bucket without changing its route.
        await eventually(async () => {
          const { result } = await execute(follower, selectNotes, {
            read: "replica",
            minimum: recoveredRevision,
          });
          assert.deepEqual(result.rows, [
            [{ type: "text", value: "initial" }],
            [{ type: "text", value: "recovered" }],
          ]);
        });
        assert.equal(await advertisedPrimary(follower), oldPrimary);
        await assert.rejects(
          execute(follower, "INSERT INTO notes VALUES ('unrouted')"),
          /HTTP 50[23]/,
        );

        const client = new S3Client({
          endpoint: env.LIMEBASE_STORAGE_ENDPOINT,
          region: env.LIMEBASE_STORAGE_REGION,
          credentials: {
            accessKeyId: env.LIMEBASE_STORAGE_ACCESS_KEY_ID!,
            secretAccessKey: env.LIMEBASE_STORAGE_SECRET_ACCESS_KEY!,
          },
          forcePathStyle: true,
        });
        try {
          const listed = await client.send(
            new ListObjectsV2Command({
              Bucket: env.LIMEBASE_STORAGE_BUCKET,
              Prefix: room.prefix + "/",
            }),
          );
          assert(!listed.IsTruncated);
          const keys = listed.Contents?.map(({ Key }) => Key ?? "") ?? [];
          const root = room.prefix + "/limebase/v1/sql/main/";
          assert(keys.includes(root + "storage-owner"));
          assert(keys.every((key) => key.startsWith(root)));
          assert(
            keys.every(
              (key) =>
                !/(?:^|\/)(?:primary-locations\/|writer-address$|advertised-writer$)/.test(
                  key,
                ),
            ),
          );
        } finally {
          client.destroy();
        }

        await replica.stop("SIGKILL");
        replica = await room.startNode(follower, { writerUrl: replacement });
        await eventually(() => execute(follower, selectNotes));
        const forwarded = await execute(
          follower,
          "INSERT INTO notes VALUES ('forwarded')",
        );
        assert.equal(await advertisedPrimary(follower), replacement);
        await expectNotes(replacement, ["initial", "recovered", "forwarded"]);
        await eventually(async () =>
          assert.equal(
            await appliedRevision(follower),
            Number(forwarded.revision),
          ),
        );
        await expectNotes(
          replica.url,
          ["initial", "recovered", "forwarded"],
          true,
        );
      }),
    90_000,
  );
});
