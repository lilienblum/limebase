import { GenericContainer, Wait } from "testcontainers";

import { CreateBucketCommand, type S3Client } from "@aws-sdk/client-s3";
import { storageConnection } from "./storage";

export class RustFSContainer extends GenericContainer {
  constructor() {
    super("rustfs/rustfs:1.1.0");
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

export async function withRustFS(
  run: (
    env: NodeJS.ProcessEnv,
    endpoint: string,
    client: S3Client,
  ) => Promise<void>,
) {
  const accessKeyId = crypto.randomUUID().replaceAll("-", "").slice(0, 20);
  const secretAccessKey = crypto.randomUUID().replaceAll("-", "");
  const settings = {
    RUSTFS_ACCESS_KEY: accessKeyId,
    RUSTFS_SECRET_KEY: secretAccessKey,
    RUSTFS_CONSOLE_ENABLE: "false",
  };
  await using server = await startContainer(settings);
  const { endpoint } = server;
  const bucket = "limebase-integration";
  const { env, client } = storageConnection({
    backend: "RustFS 1.1.0",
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
