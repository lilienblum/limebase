import assert from "node:assert/strict";
import { fork, type ChildProcess } from "node:child_process";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { cloudSettings, storageConnection, storageScope } from "../storage";
import { runCommerce } from "./commerce";

const [storage, ack] = process.argv.slice(2);
assert(
  (storage === "local" || storage === "r2" || storage === "sqlite") &&
    (ack === "wal" || ack === "checkpoint"),
  "usage: bun e2e/bench/turbolite.ts {local|r2|sqlite} {wal|checkpoint}",
);
const sqlite = storage === "sqlite";
assert(
  sqlite || process.env.TURBOLITE_BENCH_EXTENSION,
  "TurboLite requires TURBOLITE_BENCH_EXTENSION",
);
const extension = sqlite
  ? undefined
  : await realpath(process.env.TURBOLITE_BENCH_EXTENSION!);
const settings = storage === "r2" ? cloudSettings("Cloudflare R2") : undefined;
const client = settings && storageConnection(settings).client;
const scope =
  settings && client && storageScope(client, settings.bucket, "bench");
const root = await mkdtemp(join(tmpdir(), "turbolite-commerce-"));
const token = crypto.randomUUID();
const env = {
  PATH: process.env.PATH,
  HOME: process.env.HOME,
  TMPDIR: process.env.TMPDIR,
  TURBOLITE_BENCH_TOKEN: token,
  LIMEBASE_BENCH_ENGINE: sqlite ? "sqlite" : "turbolite",
  LIMEBASE_BENCH_FULLFSYNC: process.env.LIMEBASE_BENCH_FULLFSYNC,
  TURBOLITE_BENCH_EXTENSION: extension,
  TURBOLITE_BENCH_SQLITE: process.env.TURBOLITE_BENCH_SQLITE,
  TURBOLITE_BENCH_ACK: ack,
  ...(settings &&
    scope && {
      TURBOLITE_BENCH_BUCKET: settings.bucket,
      TURBOLITE_BENCH_PREFIX: scope.prefix,
      AWS_ACCESS_KEY_ID: settings.credentials.accessKeyId,
      AWS_SECRET_ACCESS_KEY: settings.credentials.secretAccessKey,
      AWS_SESSION_TOKEN: settings.credentials.sessionToken,
      AWS_REGION: settings.region,
      AWS_ENDPOINT_URL: settings.endpoint,
      AWS_EC2_METADATA_DISABLED: "true",
    }),
};
let child: ChildProcess | undefined;
let base: string;
async function start(directory: string) {
  const cwd = join(root, directory);
  await mkdir(cwd, { recursive: true });
  child = fork(join(import.meta.dir, "turbolite-adapter.ts"), [], {
    cwd,
    env: { ...env, TURBOLITE_BENCH_PATH: join(cwd, "app.db") },
    execArgv: [],
    stdio: ["ignore", "ignore", "inherit", "ipc"],
  });
  const signal = AbortSignal.timeout(60_000);
  const [address] = await Promise.race([
    once(child, "message", { signal }),
    once(child, "exit", { signal }).then(() => {
      throw new Error("TurboLite adapter exited before readiness");
    }),
  ]);
  assert(
    typeof address === "string" && /^http:\/\/127\.0\.0\.1:\d+$/.test(address),
    "unexpected adapter address",
  );
  base = address;
  return base + "/v1/pipeline";
}
async function terminate() {
  if (child && child.exitCode === null && child.signalCode === null) {
    const exited = once(child, "exit");
    child.kill("SIGKILL");
    await exited;
  }
  child = undefined;
}
async function control(route: string) {
  const response = await fetch(base + route, {
    method: "POST",
    headers: { authorization: `Bearer ${token}` },
    signal: AbortSignal.timeout(60_000),
  });
  assert.equal(await response.text(), "ok");
}
try {
  const url = await start("original");
  let finalCheckpointMs: number | undefined;
  let reopenToReadyMs = 0;
  const result = await runCommerce({
    url,
    token,
    freshConnections: Bun.env.COMMERCE_FRESH_CONNECTIONS === "1",
    restartBeforeRequest:
      Bun.env.COMMERCE_RETAINED_RESTARTS === "1"
        ? async () => {
            await terminate();
            const launch = performance.now();
            const next = await start("original");
            return { url: next, readyMs: performance.now() - launch };
          }
        : undefined,
    afterVerification: async () => {
      if (storage === "r2" && ack === "wal") {
        const started = performance.now();
        await control("/checkpoint");
        finalCheckpointMs = performance.now() - started;
      }
      await terminate();
      const started = performance.now();
      const next = await start(storage === "r2" ? "empty" : "original");
      reopenToReadyMs = performance.now() - started;
      await control("/integrity");
      return next;
    },
  });
  console.log(
    JSON.stringify({
      backend: sqlite ? "SQLite WAL FULL" : "TurboLite",
      storage,
      ack,
      ...(sqlite && { fullfsync: env.LIMEBASE_BENCH_FULLFSYNC === "1" }),
      finalCheckpointMs,
      reopenToReadyMs,
      ...result,
    }),
  );
} finally {
  try {
    await terminate();
    await scope?.clean();
  } finally {
    client?.destroy();
    await rm(root, { recursive: true, force: true });
  }
}
