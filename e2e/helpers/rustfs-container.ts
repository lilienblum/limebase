import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eventually } from "./workspace";
import { GenericContainer, Wait } from "testcontainers";

import { CreateBucketCommand, type S3Client } from "@aws-sdk/client-s3";
import { storageConnection } from "./storage";

export class RustFSContainer extends GenericContainer {
  constructor() {
    super("rustfs/rustfs:1.0.7");
    this.withExposedPorts(9000);
    // Keep the loopback endpoint stable across a container restart.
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

async function startContainer(settings: Record<string, string>) {
  const container = await new RustFSContainer()
    .withEnvironment(settings)
    .withWaitStrategy(Wait.forHttp("/health/ready", 9000))
    .start();
  return {
    endpoint: `http://127.0.0.1:${container.getMappedPort(9000)}`,
    async [Symbol.asyncDispose]() {
      await container.stop({ remove: true, removeVolumes: true });
    },
  };
}

// A bare-metal job has its own isolated VM and no Docker daemon.
async function startProcess(binary: string, settings: Record<string, string>) {
  const dir = await mkdtemp(join(tmpdir(), "rustfs-"));
  const address = "127.0.0.1:9000";
  const endpoint = `http://${address}`;
  const child = Bun.spawn([binary, "server", "--address", address, dir], {
    env: { ...settings, RUSTFS_OBS_LOGGER_LEVEL: "warn" },
    stdout: "ignore",
    stderr: "inherit",
  });
  const stop = async () => {
    child.kill("SIGKILL");
    await child.exited;
    await rm(dir, { recursive: true, force: true });
  };
  try {
    await eventually(async () => {
      const response = await fetch(endpoint + "/health/ready", {
        signal: AbortSignal.timeout(1000),
      });
      if (!response.ok) throw new Error("RustFS is not ready");
    });
    return { endpoint, [Symbol.asyncDispose]: stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

export async function withRustFS(
  run: (
    env: NodeJS.ProcessEnv,
    endpoint: string,
    client: S3Client,
  ) => Promise<void>,
  binary?: string,
) {
  const accessKeyId = crypto.randomUUID().replaceAll("-", "").slice(0, 20);
  const secretAccessKey = crypto.randomUUID().replaceAll("-", "");
  const settings = {
    RUSTFS_ACCESS_KEY: accessKeyId,
    RUSTFS_SECRET_KEY: secretAccessKey,
    RUSTFS_CONSOLE_ENABLE: "false",
  };
  await using server = binary
    ? await startProcess(binary, settings)
    : await startContainer(settings);
  const { endpoint } = server;
  const bucket = "limebase-integration";
  const { env, client } = storageConnection({
    backend: "RustFS 1.0.7",
    allowHttp: true,
    endpoint,
    bucket,
    region: "us-east-1",
    credentials: { accessKeyId, secretAccessKey },
  });
  try {
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await run(env, endpoint, client);
  } finally {
    client.destroy();
  }
}
