import assert from "node:assert/strict";
import {
  copyFileSync,
  mkdtempSync,
  rmSync,
  readdirSync,
  readFileSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { Database } from "bun:sqlite";
import {
  authToken,
  binary,
  encryptionKey,
  eventually,
  workspace,
} from "./workspace";

type Member = Awaited<
  ReturnType<Awaited<ReturnType<typeof workspace>>["start"]>
>;
type Status = {
  role: "voter" | "learner" | "read-replica";
  state: "loading" | "operating" | "waiting-for-leader" | "stopped";
  address: string | null;
  committed: number;
  replica_lag_entries?: number;
  routing?: {
    election_waits: number;
    election_redirects: number;
    unavailable: number;
    timestamp_errors: number;
  };
  latency?: Record<
    "read_index" | "native_sync" | "replication" | "journal_sync",
    {
      count: number;
      total_us: number;
      max_us: number;
      over_10ms: number;
      over_100ms: number;
    }
  >;
  ready: boolean;
  term: number;
  leader: string | null;
  voter_lag_entries: Record<string, number> | null;
  archive_lag_entries: number | null;
  journal_bytes: number;
};
type Diagnostics = {
  applied_revision: number;
  archived_revision: number;
  archived_micros: number;
};
type Cell = { type: string; value?: string };
type Result =
  | { type: "ok"; response: { result: { rows: Cell[][] } } }
  | { type: "error"; error: { message: string; code: string } };

export const backupPath = "/sql/shop/cluster/v1/backup";
export const pipelinePath = "/sql/shop/v1/pipeline";
export function pipeline(sql: string) {
  return { requests: [{ type: "execute", stmt: { sql } }, { type: "close" }] };
}
export async function until(
  check: () => boolean | Promise<boolean>,
  seconds = 20,
) {
  await eventually(async () => assert(await check()), seconds * 1000);
}
export const release = resolve(
  Bun.env.LIMEBASE_BIN ?? "target/release/limebase",
);

// Each fixture has its own group identity, keys and journals.
export async function raftFixture(
  voters: 1 | 3,
  options: {
    executable?: string;
    rustfs?: NodeJS.ProcessEnv;
    noArchive?: boolean;
    large?: boolean;
    guarded?: boolean;
  } = {},
) {
  const executable = options.executable ?? binary;
  const cluster = crypto.randomUUID();
  const env: NodeJS.ProcessEnv = {
    ...Bun.env,
    ...options.rustfs,
    TOKIO_WORKER_THREADS: "3",
    RUST_BACKTRACE: "1",
    LIMEBASE_AUTH_TOKEN: authToken,
    LIMEBASE_ENCRYPTION_KEY: encryptionKey,
    LIMEBASE_RAFT_TOKEN: crypto.getRandomValues(new Uint8Array(32)).toBase64(),
    ...(options.large
      ? {
          LIMEBASE_MAX_VALUE_BYTES: "20000000",
          LIMEBASE_STATEMENT_TIMEOUT: "180",
        }
      : {}),
  };
  if (options.rustfs)
    assert(env.LIMEBASE_STORAGE_ENDPOINT?.startsWith("http://127.0.0.1:"));
  const disk = await workspace("ha", null, env, executable);
  const { root } = disk;
  const archive = join(root, "archive");
  const source = options.rustfs
    ? ["--storage-prefix", "quorum-" + cluster]
    : ["--archive-dir", archive];
  const storage = options.noArchive
    ? []
    : options.rustfs
      ? ["--bucket", ...source]
      : source;
  const ids = voters === 1 ? [1] : [1, 2, 3];
  const nodes = new Map<number, Member>();
  const ports = ids.map(() =>
    Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {} } }),
  );
  const addresses = ports.map((s) => "127.0.0.1:" + s.port);
  for (const listener of ports) listener.stop(true);
  const peers = addresses.map((host) => "http://" + host);
  const copy = voters + 1;
  const journalPath = join(root, "1", "raft.sqlite");
  function journal<T extends unknown[]>(sql: string) {
    // Turso owns the live file exclusively. Inspect a private copy, including
    // the WAL. SQLite ignores any unfinished transaction at the tail.
    const scratch = mkdtempSync(join(root, "inspection-"));
    try {
      const path = join(scratch, "raft.sqlite");
      copyFileSync(journalPath, path);
      copyFileSync(journalPath + "-wal", path + "-wal");
      using db = new Database(path);
      return db.query(sql).values() as T[];
    } finally {
      rmSync(scratch, { recursive: true, force: true });
    }
  }
  async function start(id: number, extra: string[] = [], restoreDir?: string) {
    assert(!nodes.has(id));
    const flags = restoreDir
      ? ["--dir", restoreDir]
      : [
          "--dir",
          join(root, String(id)),
          ...storage,
          "--cluster-id",
          cluster,
          "--address",
          peers[id - 1],
          ...(extra.includes("--join") ? [] : ["--preferred-leader", peers[0]]),
          ...(options.guarded
            ? ["--voter-guard", join(root, "guard-" + id)]
            : []),
          ...(extra.includes("--join")
            ? []
            : peers.flatMap((p) => ["--voter", p])),
          ...extra,
        ];
    nodes.set(
      id,
      await disk.start(flags, {
        listen: restoreDir ? "127.0.0.1:0" : addresses[id - 1],
      }),
    );
  }
  async function reader(
    id: number,
    extra: string[] = [],
    group = cluster,
    dir = join(root, String(id)),
  ) {
    assert(id > voters && !nodes.has(id));
    const readerEnv = { ...env };
    delete readerEnv.LIMEBASE_RAFT_TOKEN;
    nodes.set(
      id,
      await disk.start(
        [
          "--dir",
          dir,
          "--read-replica",
          "--cluster-id",
          group,
          ...(extra.includes("--join")
            ? []
            : peers.flatMap((p) => ["--voter", p])),
          ...extra,
        ],
        { env: readerEnv },
      ),
    );
  }
  async function kill(id: number) {
    const child = nodes.get(id);
    assert(child);
    nodes.delete(id);
    await child.stop("SIGKILL");
  }
  async function pause(...ids: number[]) {
    const children = ids.map((id) => {
      const child = nodes.get(id);
      assert(child);
      return child;
    });
    for (const child of children) child.signal("SIGSTOP");
    // Sending SIGSTOP is asynchronous. A still-running peer thread could
    // acknowledge a new ReadIndex and invalidate the partition test.
    if (process.platform === "linux") {
      await eventually(
        () => {
          for (const { pid } of children) {
            const path = `/proc/${pid}/task`;
            const tasks = readdirSync(path);
            assert(tasks.length);
            for (const tid of tasks) {
              const status = readFileSync(join(path, tid, "status"), "utf8");
              assert.match(
                status,
                /^State:\s+T\b/m,
                `Thread ${tid} still running`,
              );
            }
          }
        },
        5000,
        5,
      );
    }
  }
  function resume(...ids: number[]) {
    for (const id of ids) nodes.get(id)?.signal("SIGCONT");
  }
  async function request(
    id: number,
    path: string,
    body?: string | object,
    method = body === undefined ? "GET" : "POST",
    expected = 200,
  ) {
    const child = nodes.get(id);
    assert(child);
    const json = typeof body === "object";
    const res = await fetch(child.origin + path, {
      method,
      headers: {
        Authorization: "Bearer " + authToken,
        ...(json ? { "Content-Type": "application/json" } : {}),
      },
      body: json ? JSON.stringify(body) : body,
      signal: AbortSignal.timeout(120000),
    });
    if (res.status !== expected)
      assert.fail(
        method +
          " " +
          path +
          " returned " +
          res.status +
          " " +
          (await res.text()).slice(0, 512),
      );
    return res;
  }
  async function read<T>(id: number, path: string) {
    return (await request(id, path)).json() as Promise<T>;
  }
  const status = (id: number) => read<Status>(id, "/cluster/v1/raft/status");
  const diagnostics = (id: number, database = "shop") =>
    read<Diagnostics>(id, "/sql/" + database + "/cluster/v1/diagnostics");
  async function preferred(seconds = 30) {
    await eventually(async () => {
      const states = await Promise.all(ids.map(status));
      assert(
        states[0].ready &&
          states.every(
            (s) =>
              s.term === states[0].term && s.leader === new URL(peers[0]).href,
          ),
      );
    }, seconds * 1000);
  }
  async function boot(extra: string[] = []) {
    for (const id of ids)
      await start(
        id,
        options.guarded
          ? ["--init-voter-guard", ...extra]
          : voters === 3
            ? ["--init-voter", ...extra]
            : extra,
      );
    await preferred();
  }
  async function leader(candidates = ids, seconds = 30) {
    return eventually(async () => {
      for (const id of candidates)
        if (nodes.has(id) && (await status(id)).ready) return id;
      throw Error("Waiting for a ready leader");
    }, seconds * 1000);
  }
  async function sql(
    id: number,
    statement: string,
    replica = false,
    database = "shop",
  ) {
    const res = await request(
      id,
      "/sql/" + database + (replica ? "-replica" : "") + "/v1/pipeline",
      pipeline(statement),
    );
    const body = (await res.json()) as { results: Result[] };
    const result = body.results[0];
    if (result.type === "error")
      throw Error(result.error.code + " " + result.error.message);
    return {
      rows: result.response.result.rows.map((row) =>
        row.map((v) => v.value ?? null),
      ),
      stamp: Number(res.headers.get("x-limebase-commit-micros")),
    };
  }
  async function count(id: number, replica = false) {
    return Number(
      (await sql(id, "SELECT count(*) FROM jobs", replica)).rows[0][0],
    );
  }
  async function flush(id = 1) {
    const r = await request(id, backupPath, "");
    return ((await r.json()) as { target_revision: number }).target_revision;
  }
  // The commit and the archived interval that covers it may have different times.
  async function point(id = 1, commit = 0) {
    const target = await flush(id);
    const info = await diagnostics(id);
    assert.equal(info.archived_revision, target);
    assert.equal(info.applied_revision, target);
    assert(info.archived_micros >= commit && info.archived_micros > 0);
    return info.archived_micros;
  }
  async function recover(
    stamp?: number | string,
    kv = false,
    expectError?: RegExp,
  ) {
    const dir = join(root, "restore-" + crypto.randomUUID());
    const flags = [
      ...source,
      ...(kv ? ["--kv", "jobs"] : ["--database", "shop"]),
      "--dir",
      dir,
    ];
    if (stamp !== undefined) flags.push("--at", String(stamp));
    const result = await Bun.$`${executable} recover ${flags}`
      .cwd(root)
      .env(env)
      .quiet()
      .nothrow();
    const error = result.stderr.toString();
    if (expectError) {
      assert.notEqual(result.exitCode, 0, "unexpected restore success");
      assert.match(error, expectError);
    } else assert.equal(result.exitCode, 0, error);
    return dir;
  }
  async function restore(stamp?: number | string, kv = false) {
    await start(copy, [], await recover(stamp, kv));
  }
  return {
    root,
    archive,
    env,
    source,
    peers,
    addresses,
    copy,
    ids,
    voters,
    nodes,
    journal,
    journalPath,
    boot,
    reader,
    start,
    kill,
    pause,
    resume,
    request,
    read,
    sql,
    count,
    status,
    preferred,
    leader,
    diagnostics,
    flush,
    point,
    recover,
    restore,
    [Symbol.asyncDispose]: () => disk[Symbol.asyncDispose](),
  };
}

export type RaftFixture = Awaited<ReturnType<typeof raftFixture>>;
