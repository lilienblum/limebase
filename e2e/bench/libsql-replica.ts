import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { nodeAddresses } from "../cluster-scenarios";
import { eventually } from "../fixtures";

type Settings = { journalMode: string; synchronous: string; fullfsync: string };
type Writer = { writerUrl: string; settings: Settings };
type Replicated = Writer & {
  replicaUrl: string;
  waitApplied(frame: number): Promise<void>;
  verifyLocalReads(check?: () => Promise<void>): Promise<void>;
};

async function query(origin: string, sql: string) {
  const response = await fetch(origin + "/v2/pipeline", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      requests: [{ type: "execute", stmt: { sql } }, { type: "close" }],
    }),
    signal: AbortSignal.timeout(5000),
  });
  assert(response.ok, "sqld SQL returned HTTP " + response.status);
  const { results } = await response.json();
  assert.equal(results[0].type, "ok", JSON.stringify(results[0].error));
  return results[0].response.result;
}

async function configure(writerUrl: string, admin: string): Promise<Settings> {
  await eventually(() => query(writerUrl, "SELECT 1"), 30_000);
  const config = admin + "/v1/namespaces/default/config";
  const current = await fetch(config, { signal: AbortSignal.timeout(5000) });
  assert(current.ok);
  const update = await fetch(config, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      ...(await current.json()),
      durability_mode: "strong",
    }),
    signal: AbortSignal.timeout(5000),
  });
  assert(update.ok, "sqld durability config returned HTTP " + update.status);
  const pragma = async (name: string) =>
    String((await query(writerUrl, "PRAGMA " + name)).rows[0][0].value);
  const journalMode = await pragma("journal_mode");
  const synchronous = await pragma("synchronous");
  const fullfsync = await pragma("fullfsync");
  assert.equal(journalMode, "wal");
  assert.equal(synchronous, "2", "libSQL must use FULL synchronous");
  return { journalMode, synchronous, fullfsync };
}

async function cluster<T>(
  binary: string,
  replicated: boolean,
  run: (pair: Writer, replica?: Replicated) => Promise<T>,
) {
  const directory = await mkdtemp(join(tmpdir(), "limebase-libsql-shop-"));
  const [writerUrl, admin, grpc, replicaUrl, replicaAdmin] = nodeAddresses(
    replicated ? 5 : 2,
  );
  const processes: Bun.Subprocess[] = [];
  const launch = (
    name: string,
    origin: string,
    admin: string,
    options: string[],
  ) => {
    const child = Bun.spawn(
      [
        resolve(binary),
        "--db-path",
        join(directory, name),
        "--http-listen-addr",
        new URL(origin).host,
        "--admin-listen-addr",
        new URL(admin).host,
        "--no-welcome",
        ...options,
      ],
      {
        cwd: directory,
        stdout: "ignore",
        stderr: "inherit",
        env: {
          HOME: directory,
          PATH: Bun.env.PATH,
          SQLD_DISABLE_NAMESPACES: "true",
          RUST_LOG: "warn",
        },
      },
    );
    processes.push(child);
    return child;
  };
  try {
    const writer = launch(
      "writer",
      writerUrl,
      admin,
      replicated ? ["--grpc-listen-addr", new URL(grpc).host] : [],
    );
    const settings = await configure(writerUrl, admin);
    const primary = { writerUrl, settings };
    if (!replicated) return await run(primary);

    await query(
      writerUrl,
      "CREATE TABLE replication_probe(v INTEGER PRIMARY KEY)",
    );
    const seed = await query(
      writerUrl,
      "INSERT INTO replication_probe VALUES(27)",
    );
    launch("replica", replicaUrl, replicaAdmin, ["--primary-grpc-url", grpc]);

    async function waitApplied(frame: number) {
      assert(
        Number.isSafeInteger(frame) && frame > 0,
        "expected a native committed WAL frame index",
      );
      await eventually(
        async () => {
          const result = await query(replicaUrl, "SELECT 1");
          assert(
            result.replication_index != null &&
              Number(result.replication_index) >= frame,
          );
        },
        60_000,
        25,
      );
    }
    const delegated = async () => {
      const response = await fetch(
        replicaAdmin + "/v1/namespaces/default/stats",
        { signal: AbortSignal.timeout(5000) },
      );
      assert(response.ok);
      const stats = await response.json();
      assert(Number.isSafeInteger(stats.write_requests_delegated));
      return Number(stats.write_requests_delegated);
    };
    await waitApplied(Number(seed.replication_index));
    const baseline = await delegated();
    async function verifyLocalReads(check?: () => Promise<void>) {
      process.kill(writer.pid, "SIGSTOP");
      try {
        assert.equal(
          (await query(replicaUrl, "SELECT v FROM replication_probe"))
            .rows[0][0].value,
          "27",
        );
        if (check) await check();
        assert.equal(
          await delegated(),
          baseline,
          "sqld delegated a request from the read replica",
        );
      } finally {
        process.kill(writer.pid, "SIGCONT");
      }
    }
    await verifyLocalReads();
    const pair = { ...primary, replicaUrl, waitApplied, verifyLocalReads };
    const result = await run(primary, pair);
    await verifyLocalReads();
    return result;
  } finally {
    try {
      for (const child of processes.reverse()) {
        child.kill("SIGTERM");
        await child.exited;
      }
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
}

export function withLibsqlWriter<T>(
  binary: string,
  run: (writer: Writer) => Promise<T>,
) {
  return cluster(binary, false, run);
}

export function withLibsqlReplica<T>(
  binary: string,
  run: (pair: Replicated) => Promise<T>,
) {
  return cluster(binary, true, (_primary, pair) => run(pair!));
}
