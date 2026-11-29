import { join } from "node:path";
import { nodeAddresses } from "./cluster-scenarios";
import { binary, encryptionKey, recoverWriter, workspace } from "./fixtures";

export async function fixedFixture(
  env: NodeJS.ProcessEnv,
  executable = binary,
) {
  const [writerUrl, replicaUrl] = nodeAddresses(2);
  const { root, start } = await workspace("fixed", "shop", env, executable);
  const writerDisk = join(root, "writer");
  const replicaDisk = join(root, "replica");
  const replicationToken = "cluster-integration-test";
  function startNode(url: string, directory: string, flags: string[]) {
    return start(
      ["--s3", "--node-url", url, "--cluster-local-dir", directory, ...flags],
      { listen: new URL(url).host, replicationToken },
    );
  }
  function recoverReplica(
    destination: string,
    backupEnv: NodeJS.ProcessEnv,
    flags: string[],
  ) {
    return Bun.$`${executable} recover --s3 --storage-prefix shop --from-replica-dir ${replicaDisk} --cluster-local-dir ${destination} ${flags}`
      .env({ ...backupEnv, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
      .quiet();
  }
  return {
    writerUrl,
    replicaUrl,
    writerDisk,
    replicaDisk,
    recover: (destination = writerDisk, backupEnv = env) =>
      recoverReplica(destination, backupEnv, ["--node-url", writerUrl]),
    recoverStandalone: (destination: string) =>
      recoverReplica(destination, env, []),
    startStandalone: (directory = writerDisk) =>
      start(["--s3", "--cluster-local-dir", directory]),
    startWriter: (directory = writerDisk) =>
      startNode(writerUrl, directory, []),
    recoverArchive: (destination = writerDisk) =>
      recoverWriter(
        writerUrl,
        destination,
        ["--s3", "--storage-prefix", "shop"],
        env,
        executable,
      ),
    startReplica: () =>
      startNode(replicaUrl, replicaDisk, ["--writer-url", writerUrl]),
    async backupStatus() {
      const res = await fetch(writerUrl + "/cluster/v1/status", {
        headers: { authorization: "Bearer " + replicationToken },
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
