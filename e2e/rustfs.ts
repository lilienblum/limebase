import { CreateBucketCommand, S3Client } from "@aws-sdk/client-s3";
import { join } from "node:path";
import { GenericContainer, Wait } from "testcontainers";

class RustFSContainer extends GenericContainer {
  constructor() {
    super("rustfs/rustfs:1.0.7");
    this.withExposedPorts(9000);
    // Docker may reassign an ephemeral port on restart. The running database
    // members must be able to reach the recovered bucket through the same URL.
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

const credentials = {
  accessKeyId: crypto.randomUUID().replaceAll("-", "").slice(0, 20),
  secretAccessKey: crypto.randomUUID().replaceAll("-", ""),
};
const region = "us-east-1";
const bucket = "limebase-integration-tests";
await using rustfs = await new RustFSContainer()
  .withLabels({ "limebase.test.rustfs": credentials.accessKeyId })
  .withEnvironment({
    RUSTFS_ACCESS_KEY: credentials.accessKeyId,
    RUSTFS_SECRET_KEY: credentials.secretAccessKey,
    RUSTFS_CONSOLE_ENABLE: "false",
  })
  .withWaitStrategy(Wait.forHttp("/health/ready", 9000))
  .start();

const endpoint = `http://127.0.0.1:${rustfs.getMappedPort(9000)}`;
const s3 = new S3Client({
  endpoint,
  region,
  credentials,
  forcePathStyle: true,
});
try {
  await s3.send(new CreateBucketCommand({ Bucket: bucket }));
} finally {
  s3.destroy();
}

const env = {
  ...Object.fromEntries(
    Object.entries(Bun.env).filter(([key]) => !key.startsWith("AWS_")),
  ),
  AWS_ENDPOINT: endpoint,
  AWS_BUCKET: bucket,
  AWS_REGION: region,
  AWS_ALLOW_HTTP: "true",
  AWS_ACCESS_KEY_ID: credentials.accessKeyId,
  AWS_SECRET_ACCESS_KEY: credentials.secretAccessKey,
  AWS_EC2_METADATA_DISABLED: "true",
  AWS_MAX_ATTEMPTS: "1",
};
const repo = join(import.meta.dir, "..");
const storage =
  await Bun.$`cargo test --locked -p limebase --lib tests::s3_ -- --ignored --test-threads=1`
    .cwd(repo)
    .env(env)
    .nothrow();
process.exitCode = storage.exitCode;
if (storage.exitCode === 0) {
  await Bun.$`cargo build --locked -p limebase-cli`.cwd(repo);
  const cluster = await Bun.$`bun test cluster.test.ts`
    .cwd(import.meta.dir)
    .env({
      ...env,
      LIMEBASE_TEST_CLUSTER_RUSTFS: "1",
      LIMEBASE_TEST_RUSTFS_CONTAINER: rustfs.getId(),
    })
    .nothrow();
  process.exitCode = cluster.exitCode;
}
