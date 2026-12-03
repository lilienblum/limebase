import { join } from "node:path";
import { nodeAddresses } from "./cluster-scenarios";
import {
  authToken,
  binary,
  encryptionKey,
  recoverWriter,
  testDatabase,
  workspace,
} from "./workspace";

export async function fixedFixture(
  env: NodeJS.ProcessEnv,
  executable = binary,
) {
  const [writerUrl, replicaUrl] = nodeAddresses(2, testDatabase);
  const room = await workspace("fixed", "shop", env, executable);
  const { root, start } = room;
  const writerDisk = join(root, "writer");
  const replicaDisk = join(root, "replica");
  function startNode(url: string, directory: string, primaryUrl?: string) {
    return start(
      [
        "--bucket",
        "--database",
        testDatabase,
        "--dir",
        directory,
        ...(primaryUrl ? ["--primary-url", new URL(primaryUrl).origin] : []),
      ],
      { listen: new URL(url).host },
    );
  }
  function recover(destination = writerDisk, backupEnv = env) {
    return Bun.$`${executable} recover --database ${testDatabase} --storage-prefix shop --from-replica-dir ${replicaDisk} --dir ${destination}`
      .env({ ...backupEnv, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
      .quiet();
  }
  return {
    [Symbol.asyncDispose]: room[Symbol.asyncDispose],
    writerUrl,
    replicaUrl,
    writerDisk,
    replicaDisk,
    recover,
    startStandalone: (directory = writerDisk) =>
      start(["--bucket", "--database", testDatabase, "--dir", directory]),
    startWriter: (directory = writerDisk) => startNode(writerUrl, directory),
    recoverArchive: (destination = writerDisk) =>
      recoverWriter(destination, ["--storage-prefix", "shop"], env, executable),
    startReplica: () => startNode(replicaUrl, replicaDisk, writerUrl),
    async backupStatus() {
      const res = await fetch(writerUrl + "/cluster/v1/status", {
        headers: { authorization: "Bearer " + authToken },
        signal: AbortSignal.timeout(2000),
      });
      if (!res.ok) throw Error("backup status returned HTTP " + res.status);
      return res.json() as Promise<{
        archived_revision: number | null;
        oldest_unarchived_observed_ms: number | null;
      }>;
    },
  };
}
