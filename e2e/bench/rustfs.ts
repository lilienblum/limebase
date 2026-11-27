import { Wait } from "testcontainers";
import { RustFSContainer } from "../rustfs-container";
import type { StorageSettings } from "../storage";

export async function withRustFS(
  run: (settings: StorageSettings & { endpoint: string }) => Promise<void>,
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
    await run({
      backend: "RustFS 1.0.7",
      allowHttp: true,
      endpoint: `http://127.0.0.1:${container.getMappedPort(9000)}`,
      bucket: "limebase-benchmark",
      region: "us-east-1",
      credentials: { accessKeyId, secretAccessKey },
      createBucket: true,
    });
  } finally {
    await container.stop({ remove: true, removeVolumes: true });
  }
}
