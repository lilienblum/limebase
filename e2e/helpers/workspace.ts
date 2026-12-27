import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export const repo = join(import.meta.dir, "../..");

const release = Bun.env.LIMEBASE_TEST_RELEASE === "1";
export const binary = join(
  repo,
  "target",
  release ? "release" : "debug",
  "limebase",
);
export const encryptionKey = crypto
  .getRandomValues(new Uint8Array(32))
  .toBase64();
export const authToken = crypto.getRandomValues(new Uint8Array(32)).toBase64();
export const testDatabase = "main";

// The previous writer must be fenced before the caller restores a new disk.
export function recoverWriter(
  directory: string,
  storage: string[],
  env: NodeJS.ProcessEnv,
  executable = binary,
) {
  const database = storage.includes("--database")
    ? []
    : ["--database", testDatabase];
  return Bun.$`${executable} recover ${storage} ${database} --dir ${directory}`
    .env({ ...env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
    .quiet();
}

export async function workspace(
  name: string,
  prefix: string | null = "notes",
  env: NodeJS.ProcessEnv = Bun.env,
  executable = binary,
) {
  const root = await mkdtemp(join(tmpdir(), `limebase-${name}-`));
  const cleanup: (() => Promise<void>)[] = [];
  async function start(
    flags: string[],
    {
      listen = "127.0.0.1:0",
      cwd = root,
      env: childEnv = env,
    }: {
      listen?: string;
      cwd?: string;
      env?: NodeJS.ProcessEnv;
    } = {},
  ) {
    const faults = executable.endsWith("/ha_faults");
    const child = Bun.spawn(
      [
        executable,
        "--listen",
        listen,
        ...(prefix === null ||
        !flags.some((f) => f === "--bucket" || f === "--archive-dir")
          ? []
          : ["--storage-prefix", prefix]),
        ...flags,
      ],
      {
        cwd,
        env: {
          ...childEnv,
          LIMEBASE_AUTH_TOKEN: authToken,
          LIMEBASE_ENCRYPTION_KEY: encryptionKey,
        },
        stdin: faults ? "pipe" : "ignore",
        stdout: faults ? "pipe" : "ignore",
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
      const origin = await ready.promise;
      return {
        async inject(sql: string) {
          if (!faults || !child.stdin || !child.stdout || sql.includes("\n"))
            throw Error("Journal injection requires the ha_faults test driver");
          child.stdin.write(sql + "\n");
          await child.stdin.flush();
          const reader = child.stdout.getReader();
          try {
            const reply = await reader.read();
            if (new TextDecoder().decode(reply.value) !== "ok\n")
              throw Error("Journal fault failed");
          } finally {
            reader.releaseLock();
          }
        },
        pid: child.pid,
        origin,
        url: `${origin}/sql/${testDatabase}`,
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

  return {
    root,
    start,
    async [Symbol.asyncDispose]() {
      await Promise.all(cleanup.map((stop) => stop()));
      await rm(root, { recursive: true, force: true });
    },
  };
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
