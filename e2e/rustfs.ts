import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const binary = Bun.env.RUSTFS_BIN
  ? resolve(Bun.env.RUSTFS_BIN)
  : Bun.which("rustfs");
if (!binary || !Bun.which("aws")) {
  throw new Error(
    "The RustFS test runner requires rustfs (or RUSTFS_BIN) and the AWS CLI",
  );
}

const root = await mkdtemp(join(tmpdir(), "limebase-rustfs-"));
try {
  const data = join(root, "objects");
  await mkdir(data);
  const listener = Bun.listen({
    hostname: "127.0.0.1",
    port: 0,
    socket: { data() {} },
  });
  const address = `127.0.0.1:${listener.port}`;
  listener.stop(true);

  const accessKey = crypto.randomUUID().replaceAll("-", "").slice(0, 20);
  const secretKey = crypto.randomUUID().replaceAll("-", "");
  const endpoint = `http://${address}`;
  const bucket = "limebase-integration-tests";
  const env = {
    ...Object.fromEntries(
      Object.entries(Bun.env).filter(([name]) => !name.startsWith("AWS_")),
    ),
    AWS_ENDPOINT: endpoint,
    AWS_BUCKET: bucket,
    AWS_REGION: "us-east-1",
    AWS_ALLOW_HTTP: "true",
    AWS_ACCESS_KEY_ID: accessKey,
    AWS_SECRET_ACCESS_KEY: secretKey,
    AWS_EC2_METADATA_DISABLED: "true",
    AWS_MAX_ATTEMPTS: "1",
  };
  const rustfs = Bun.spawn([binary, "server", "--address", address, data], {
    cwd: root,
    env: {
      PATH: Bun.env.PATH,
      RUSTFS_ACCESS_KEY: accessKey,
      RUSTFS_SECRET_KEY: secretKey,
      RUSTFS_CONSOLE_ENABLE: "false",
      RUSTFS_OBS_LOG_DIRECTORY: join(root, "logs"),
    },
    stdin: "ignore",
    stdout: "ignore",
    stderr: "pipe",
  });
  const serverErrors = new Response(rustfs.stderr).text();
  try {
    let bucketCreated = false;
    let lastError = "";
    const deadline = performance.now() + 15_000;
    while (performance.now() < deadline) {
      if (rustfs.exitCode !== null || rustfs.signalCode !== null) {
        throw new Error(
          `RustFS exited before startup\n${(await serverErrors).trim()}`,
        );
      }
      const create =
        await Bun.$`aws --no-cli-pager --cli-connect-timeout 1 --cli-read-timeout 1 --endpoint-url ${endpoint} --region ${env.AWS_REGION} s3api create-bucket --bucket ${bucket}`
          .env(env)
          .quiet()
          .nothrow();
      if (create.exitCode === 0) {
        bucketCreated = true;
        break;
      }
      lastError = create.stderr.toString().trim();
      await Bun.sleep(150);
    }
    if (!bucketCreated)
      throw new Error(`Could not create the RustFS test bucket\n${lastError}`);

    const tests =
      await Bun.$`cargo test --locked -p limebase --lib tests::s3_ -- --ignored --test-threads=1`
        .cwd(join(import.meta.dir, ".."))
        .env(env)
        .nothrow();
    process.exitCode = tests.exitCode;
  } finally {
    if (rustfs.exitCode === null && rustfs.signalCode === null)
      rustfs.kill("SIGKILL");
    await rustfs.exited;
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
