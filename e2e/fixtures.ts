import { Root } from "protobufjs";
import { createHash } from "node:crypto";
import { beforeAll, onTestFinished } from "bun:test";
import { link, mkdtemp, readdir, rename, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

type StoredReceipt = { revision: number; id: Uint8Array };

// Decode the published bytes using the public schema and an independent runtime.
const storageSchema = new Root().loadSync(
  join(import.meta.dir, "../limebase/proto/cluster.proto"),
  {
    keepCase: true,
  },
);
const commitType = storageSchema.lookupType("limebase.storage.v1.Commit");
const leaseType = storageSchema.lookupType("limebase.storage.v1.ClusterLease");
const directoryType = storageSchema.lookupType(
  "limebase.storage.v1.MembershipDirectory",
);

export function decodeLease(bytes: Uint8Array) {
  return leaseType.toObject(leaseType.decode(bytes), { longs: Number }) as {
    schema: number;
    node: string;
    nonce: Uint8Array;
    epoch: StoredReceipt;
    directory?: StoredReceipt;
  };
}

export function decodeDirectory(bytes: Uint8Array) {
  return directoryType.toObject(directoryType.decode(bytes), {
    longs: Number,
  }) as {
    schema: number;
    version: StoredReceipt;
    members: { id: Uint8Array; address?: string; voter: boolean }[];
  };
}

// Read local journal frames independently of the Rust recovery implementation.
export async function localPublications(directory: string) {
  const records = new Map<number, Uint8Array>();
  for (const name of (await readdir(directory)).sort()) {
    if (!/^\d{20}\.log$/.test(name))
      throw new Error("Invalid journal segment name");
    const bytes = await Bun.file(join(directory, name)).bytes();
    const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    const extents = new Map<bigint, number>();
    let generation = -1n;
    for (const sector of [0, 4096, 8192, 12288]) {
      if (view.getUint32(sector) !== 0x4c425731) continue;
      const digest = createHash("sha256")
        .update(bytes.subarray(sector, sector + 28))
        .digest();
      if (!digest.equals(bytes.subarray(sector + 28, sector + 60))) continue;
      const candidate = view.getBigUint64(sector + 12);
      const extent = Number(view.getBigUint64(sector + 20));
      if (extents.has(candidate) && extents.get(candidate) !== extent) {
        throw new Error("Disagreeing journal watermarks");
      }
      extents.set(candidate, extent);
      if (candidate > generation) generation = candidate;
    }
    const committed = extents.get(generation);
    if (
      committed === undefined ||
      committed < 16384 ||
      committed > bytes.length
    ) {
      throw new Error("Invalid journal watermark");
    }
    let offset = 16384;
    while (offset < committed) {
      if (view.getUint32(offset) !== 0x4c424a31)
        throw new Error("Invalid journal magic");
      const revision = Number(view.getBigUint64(offset + 4));
      const len = Number(view.getBigUint64(offset + 12));
      const payload = offset + 84;
      const end = payload + len;
      if (end > committed || records.has(revision))
        throw new Error("Invalid journal frame");
      records.set(revision, bytes.slice(payload, end));
      offset = Math.ceil(end / 4096) * 4096;
    }
  }
  return records;
}

export function decodeCommit(bytes: Uint8Array) {
  return commitType.toObject(commitType.decode(bytes), { longs: Number }) as {
    receipt: StoredReceipt;
    epoch?: StoredReceipt;
    cluster_epoch?: StoredReceipt;
    sha256: Uint8Array;
    checkpoint?: {
      index?: {
        len: number;
        inline_hashes?: Uint8Array;
        block_hashes?: Uint8Array;
        mac: Uint8Array;
      };
    };
    patch?: { parent: StoredReceipt; indices: number[] };
  };
}

// The HTTP protocol exposes the same receipt UUID in its text representation.
export function httpReceipt({ revision, id }: StoredReceipt) {
  if (id.length !== 16) throw new Error("Invalid commit UUID");
  const hex = id.toHex();
  return {
    revision,
    id: [
      hex.slice(0, 8),
      hex.slice(8, 12),
      hex.slice(12, 16),
      hex.slice(16, 20),
      hex.slice(20),
    ].join("-"),
  };
}

export const repo = join(import.meta.dir, "..");
const release = Bun.env.LIMEBASE_TEST_RELEASE === "1";
const cargoBinary = join(
  repo,
  "target",
  release ? "release" : "debug",
  "limebase",
);
export const binary = cargoBinary + "-e2e";
let build: Promise<void> | undefined;
async function buildFixture() {
  await Bun.$`cargo build --locked -p limebase-server --features elections --target-dir target ${release ? ["--release"] : []}`.cwd(
    repo,
  );
  // Cargo can switch the top-level binary back to default features while
  // building the embedded Rust tests. Keep the fixture executable for this suite.
  const staged = binary + "-" + crypto.randomUUID();
  await link(cargoBinary, staged);
  try {
    await rename(staged, binary);
  } finally {
    await rm(staged, { force: true });
  }
}
export function buildTestServer() {
  beforeAll(() => (build ??= buildFixture()), 1_200_000);
}
export const encryptionKey = new Uint8Array(32).fill(0x42).toBase64();
export const authToken = "local-integration-test";

export async function workspace(
  name: string,
  prefix: string | null = "notes",
  env: NodeJS.ProcessEnv = Bun.env,
  executable = binary,
) {
  const root = await mkdtemp(join(tmpdir(), `limebase-${name}-`));
  const cleanup: (() => Promise<void>)[] = [];
  // Sustained runs leave tens of thousands of local replica slots to unlink.
  onTestFinished(async () => {
    await Promise.all(cleanup.map((stop) => stop()));
    await rm(root, { recursive: true, force: true });
  }, 120_000);

  async function start(
    flags: string[],
    {
      replicationToken,
      listen = "127.0.0.1:0",
      cwd = root,
      env: childEnv = env,
    }: {
      replicationToken?: string;
      listen?: string;
      cwd?: string;
      env?: NodeJS.ProcessEnv;
    } = {},
  ) {
    const child = Bun.spawn(
      [
        executable,
        "--listen",
        listen,
        ...(prefix === null ? [] : ["--storage-prefix", prefix]),
        ...flags,
      ],
      {
        cwd,
        env: {
          ...childEnv,
          LIMEBASE_REPLICATION_TOKEN: replicationToken,
          LIMEBASE_AUTH_TOKEN: authToken,
          LIMEBASE_ENCRYPTION_KEY: encryptionKey,
        },
        stdin: "ignore",
        stdout: "ignore",
        stderr: "pipe",
      },
    );
    const stop = async (signal: NodeJS.Signals = "SIGTERM") => {
      if (child.exitCode === null && child.signalCode === null)
        child.kill(signal);
      await child.exited;
    };
    cleanup.push(() => stop("SIGKILL"));

    const ready = Promise.withResolvers<string>();
    async function readStderr() {
      let listening = false;
      let startupLog = "";
      for await (const chunk of child.stderr.pipeThrough(
        new TextDecoderStream(),
      )) {
        // Keep consuming stderr after startup so later server logs cannot block it.
        if (Bun.env.LIMEBASE_TEST_LOGS === "1") {
          console.error(listen, chunk.trimEnd());
        }
        if (listening) continue;
        startupLog = (startupLog + chunk).slice(-8192);
        const url = startupLog.match(
          /^Serving limebase on (http:\/\/127\.0\.0\.1:\d+)\r?\n/m,
        )?.[1];
        if (url) {
          listening = true;
          ready.resolve(url);
        }
      }
      if (!listening) {
        const status = child.signalCode ?? (await child.exited);
        ready.reject(
          new Error(
            `Limebase exited before listening (${status})\n${startupLog.trim()}`,
          ),
        );
      }
    }
    void readStderr().catch(ready.reject);
    const timeout = setTimeout(
      () =>
        ready.reject(
          new Error("Limebase did not start listening within 15 seconds"),
        ),
      15_000,
    );
    try {
      return {
        url: await ready.promise,
        stop,
        signal: (signal: NodeJS.Signals) => child.kill(signal),
      };
    } catch (error) {
      await stop("SIGKILL");
      throw error;
    } finally {
      clearTimeout(timeout);
    }
  }

  return { root, start };
}

export async function eventually<T>(
  observe: () => T | Promise<T>,
  timeout = 20_000,
  pollMs = 100,
): Promise<T> {
  const deadline = performance.now() + timeout;
  for (;;) {
    try {
      return await observe();
    } catch (err) {
      if (performance.now() >= deadline) throw err;
      await Bun.sleep(pollMs);
    }
  }
}
