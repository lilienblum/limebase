import { beforeAll, onTestFinished } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const repo = join(import.meta.dir, "..");
export const binary = join(repo, "target/debug/limebase");
let build: Promise<void> | undefined;

// Register in each suite so a filtered test also builds the current checkout.
export function buildTestServer() {
  beforeAll(
    () =>
      (build ??=
        Bun.$`cargo build --locked -p limebase-server --target-dir target`
          .cwd(repo)
          .then(() => {})),
    1_200_000,
  );
}
export const key = new Uint8Array(32).fill(0x42);
export const authToken = "local-integration-test";

export async function workspace(
  name: string,
  prefix: string | null = "notes",
  env: NodeJS.ProcessEnv = Bun.env,
  executable = binary,
) {
  const root = await mkdtemp(join(tmpdir(), `limebase-${name}-`));
  const cleanup: (() => Promise<void>)[] = [];
  onTestFinished(async () => {
    await Promise.all(cleanup.map((stop) => stop()));
    await rm(root, { recursive: true, force: true });
  });

  async function start(
    flags: string[],
    {
      legacy = false,
      replicationToken,
      listen = "127.0.0.1:0",
      cwd = root,
    }: {
      legacy?: boolean;
      replicationToken?: string;
      listen?: string;
      cwd?: string;
    } = {},
  ) {
    const child = Bun.spawn(
      [
        executable,
        "serve",
        "--listen",
        listen,
        ...(prefix === null ? [] : ["--prefix", prefix]),
        ...flags,
      ],
      {
        cwd,
        env: {
          ...env,
          LIMEBASE_REPLICATION_TOKEN: replicationToken,
          LIMEBASE_AUTH_TOKEN: legacy ? undefined : authToken,
          LIMEBASE_ENCRYPTION_KEY: legacy ? undefined : key.toBase64(),
          CLIONEDB_AUTH_TOKEN: legacy ? authToken : "old-token",
          CLIONEDB_ENCRYPTION_KEY: legacy ? key.toHex() : "old-key",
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
): Promise<T> {
  const deadline = performance.now() + timeout;
  for (;;) {
    try {
      return await observe();
    } catch (err) {
      if (performance.now() >= deadline) throw err;
      await Bun.sleep(100);
    }
  }
}
