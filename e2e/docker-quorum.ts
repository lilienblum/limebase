import assert from "node:assert/strict";
import { realpath } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { CreateBucketCommand, S3Client } from "@aws-sdk/client-s3";
import { authToken, encryptionKey, eventually } from "./fixtures";
import { quorumStatus } from "./quorum-fixture";

async function docker(...args: string[]) {
  return (await Bun.$`docker ${args}`.quiet().text()).trim();
}

type Node = {
  alias: string;
  name: string;
  peer: string;
  relayUrl?: string;
  volume: string;
  url: string;
  live: boolean;
};
type Cluster = {
  nodes: Node[];
  writer(): Promise<Node>;
  blockArchive(): Promise<void>;
  kill(node: Node): Promise<void>;
  destroyDisk(node: Node): Promise<void>;
  start(node: Node, retired?: number): Promise<void>;
};

// All containers and volumes are owned by this invocation, including the archive.
export async function withDockerQuorum<T>(
  executable: string,
  run: (cluster: Cluster) => Promise<T>,
  peerDelay?: { rttMs: number },
) {
  const binary = await realpath(executable);
  const id = "limebase-drill-" + randomUUID();
  const label = "io.limebase.drill=" + id;
  const containers = new Set<string>();
  const volumes = new Set<string>();
  async function removeContainer(name: string) {
    assert(containers.has(name));
    await docker("rm", "--force", "--volumes", name);
    containers.delete(name);
  }
  async function createVolume(name: string) {
    assert.equal(
      await docker("volume", "create", "--label", label, name),
      name,
    );
    volumes.add(name);
  }
  async function removeVolume(name: string) {
    assert(volumes.has(name));
    await docker("volume", "rm", name);
    volumes.delete(name);
  }
  async function startContainer(
    name: string,
    alias: string,
    port: number,
    args: string[],
  ) {
    await docker(
      "create",
      "--name",
      name,
      "--label",
      label,
      "--network",
      id,
      "--network-alias",
      alias,
      "-p",
      `127.0.0.1::${port}`,
      ...args,
    );
    containers.add(name);
    await docker("start", name);
    const binding = await docker("port", name, String(port) + "/tcp");
    assert.match(binding, /^127\.0\.0\.1:\d+$/);
    return "http://" + binding;
  }
  async function deploy() {
    const archive = id + "-archive";
    const credentials = {
      accessKeyId: randomUUID().slice(0, 20),
      secretAccessKey: randomUUID(),
    };
    const endpoint = await startContainer(archive, "archive", 9000, [
      "-e",
      "RUSTFS_ACCESS_KEY=" + credentials.accessKeyId,
      "-e",
      "RUSTFS_SECRET_KEY=" + credentials.secretAccessKey,
      "-e",
      "RUSTFS_CONSOLE_ENABLE=false",
      "rustfs/rustfs:1.0.7",
    ]);
    const bucket = "shopping";
    const region = "us-east-1";
    const client = new S3Client({
      endpoint,
      region,
      credentials,
      forcePathStyle: true,
    });
    try {
      await eventually(async () => {
        assert(
          (
            await fetch(endpoint + "/health/ready", {
              signal: AbortSignal.timeout(2000),
            })
          ).ok,
        );
      }, 60_000);
      await client.send(new CreateBucketCommand({ Bucket: bucket }));
    } finally {
      client.destroy();
    }
    const nodes: Node[] = ["a", "b", "c"].map((alias) => ({
      alias,
      name: id + "-" + alias,
      peer: peerDelay ? `http://peer-${alias}:9090` : `http://${alias}:8080`,
      volume: id + "-" + alias + "-disk",
      url: "",
      live: false,
    }));
    if (peerDelay) {
      assert(
        Number.isInteger(peerDelay.rttMs) &&
          peerDelay.rttMs >= 0 &&
          peerDelay.rttMs <= 250,
      );
      const relay = await realpath(import.meta.dir + "/bench/peer-delay.ts");
      for (const node of nodes) {
        const alias = "peer-" + node.alias;
        node.relayUrl = await startContainer(id + "-" + alias, alias, 9090, [
          "--mount",
          `type=bind,src=${relay},dst=/relay.ts,readonly`,
          "--entrypoint",
          "bun",
          "mirror.gcr.io/oven/bun:1-alpine",
          "/relay.ts",
          `http://${node.alias}:8080`,
          String(peerDelay.rttMs),
        ]);
      }
    }
    async function start(node: Node, retired?: number) {
      await createVolume(node.volume);
      node.url = await startContainer(node.name, node.alias, 8080, [
        "--mount",
        `type=bind,src=${binary},dst=/opt/limebase,readonly`,
        "--mount",
        `type=volume,src=${node.volume},dst=/data`,
        "--workdir",
        "/data",
        "--entrypoint",
        "/opt/limebase",
        "-e",
        "LIMEBASE_AUTH_TOKEN=" + authToken,
        "-e",
        "LIMEBASE_ENCRYPTION_KEY=" + encryptionKey,
        "-e",
        "LIMEBASE_REPLICATION_TOKEN=cluster-integration-test",
        "-e",
        "LIMEBASE_STORAGE_ACCESS_KEY_ID=" + credentials.accessKeyId,
        "-e",
        "LIMEBASE_STORAGE_SECRET_ACCESS_KEY=" + credentials.secretAccessKey,
        "-e",
        "LIMEBASE_STORAGE_BUCKET=" + bucket,
        "-e",
        "LIMEBASE_STORAGE_REGION=" + region,
        "-e",
        "LIMEBASE_STORAGE_ENDPOINT=http://archive:9000",
        "-e",
        "LIMEBASE_STORAGE_ALLOW_HTTP=true",
        Bun.env.LIMEBASE_DOCKER_IMAGE ?? "rust:1-bookworm",
        "--listen",
        "0.0.0.0:8080",
        "--s3",
        "--storage-prefix",
        "orders",
        "--node-url",
        node.peer,
        "--cluster-local-dir",
        "/data/voter",
        ...nodes.flatMap((n) => ["--voter", n.peer]),
        ...(retired === undefined ? [] : ["--replace-voter", String(retired)]),
      ]);
      node.live = true;
    }
    // Settle every outstanding creation before an error can trigger cleanup.
    const started = await Promise.allSettled(nodes.map((n) => start(n)));
    for (const item of started)
      if (item.status === "rejected") throw item.reason;
    return {
      nodes,
      async writer() {
        return eventually(async () => {
          const live = nodes.filter((n) => n.live);
          const states = await Promise.all(
            live.map((n) => quorumStatus(n.url)),
          );
          const leader = states[0].leader_id;
          const writer = live.find((_, i) => states[i].node_id === leader);
          assert(writer && states.every((s) => s.leader_id === leader));
          return writer;
        }, 90_000);
      },
      async blockArchive() {
        await docker("stop", "--timeout", "2", archive);
        assert.equal(
          await docker("inspect", "--format", "{{.State.Running}}", archive),
          "false",
        );
      },
      async kill(node: Node) {
        assert(node.live);
        await docker("kill", "--signal", "KILL", node.name);
        node.live = false;
      },
      async destroyDisk(node: Node) {
        assert(!node.live);
        await removeContainer(node.name);
        await removeVolume(node.volume);
        node.volume += "-replacement";
      },
      start,
    };
  }
  await docker("network", "create", "--label", label, id);
  try {
    return await run(await deploy());
  } catch (err) {
    for (const name of containers) {
      console.error(
        name,
        (
          await Bun.$`docker logs --tail 8 ${name}`.quiet().nothrow()
        ).stderr.toString(),
      );
    }
    throw err;
  } finally {
    // Try every cleanup even if another one fails; surface any leftovers.
    const errors = [];
    for (const name of [...containers]) {
      try {
        await removeContainer(name);
      } catch (err) {
        errors.push(err);
      }
    }
    for (const name of [...volumes]) {
      try {
        await removeVolume(name);
      } catch (err) {
        errors.push(err);
      }
    }
    try {
      await docker("network", "rm", id);
    } catch (err) {
      errors.push(err);
    }
    if (errors.length)
      throw new AggregateError(errors, "Docker drill cleanup failed for " + id);
  }
}
