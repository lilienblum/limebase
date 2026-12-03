import { GenericContainer, Wait } from "testcontainers";

import { CreateBucketCommand } from "@aws-sdk/client-s3";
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

export async function withRustFS(
  run: (env: NodeJS.ProcessEnv, endpoint: string) => Promise<void>,
) {
  const accessKeyId = crypto.randomUUID().replaceAll("-", "").slice(0, 20);
  const secretAccessKey = crypto.randomUUID().replaceAll("-", "");
  const container = await new RustFSContainer()
    .withEnvironment({
      RUSTFS_ACCESS_KEY: accessKeyId,
      RUSTFS_SECRET_KEY: secretAccessKey,
      RUSTFS_CONSOLE_ENABLE: "false",
    })
    .withWaitStrategy(Wait.forHttp("/health/ready", 9000))
    .start();
  try {
    const endpoint = `http://127.0.0.1:${container.getMappedPort(9000)}`;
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
      await run(env, endpoint);
    } finally {
      client.destroy();
    }
  } finally {
    await container.stop({ remove: true, removeVolumes: true });
  }
}
