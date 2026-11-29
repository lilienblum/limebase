import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { test } from "bun:test";
import { withArchive } from "../archive-fixture";
import { appliedRevision, nodeAddresses } from "../cluster-scenarios";
import { authToken, eventually, workspace } from "../fixtures";
import { fixedFixture } from "../fixed-fixture";
import { runCommerce } from "./commerce";
import { binary, timeout } from "./commerce-node";

const pipeline = (origin: string) => origin + "/v2/pipeline";
const sqld = Bun.env.LIBSQL_BENCH_BINARY;

test.skipIf(!sqld)(
  "mixed shopping on local libSQL",
  async () => {
    const directory = await mkdtemp(join(tmpdir(), "limebase-libsql-shop-"));
    const [origin, admin] = nodeAddresses(2);
    const child = Bun.spawn(
      [
        resolve(sqld!),
        "--db-path",
        join(directory, "shop.sqld"),
        "--http-listen-addr",
        new URL(origin).host,
        "--admin-listen-addr",
        new URL(admin).host,
        "--no-welcome",
      ],
      {
        cwd: directory,
        stdout: "ignore",
        stderr: "inherit",
        env: {
          PATH: Bun.env.PATH,
          HOME: directory,
          SQLD_DISABLE_NAMESPACES: "true",
          RUST_LOG: "warn",
        },
      },
    );
    try {
      const config = admin + "/v1/namespaces/default/config";
      const readPragmas = async () => {
        const names = ["journal_mode", "synchronous", "fullfsync"];
        const response = await fetch(pipeline(origin), {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            requests: [
              ...names.map((name) => ({
                type: "execute",
                stmt: { sql: "PRAGMA " + name },
              })),
              { type: "close" },
            ],
          }),
          signal: AbortSignal.timeout(2000),
        });
        assert(response.ok);
        const { results } = await response.json();
        return names.map((_, i) => {
          assert.equal(results[i].type, "ok");
          return String(results[i].response.result.rows[0][0].value);
        });
      };
      await eventually(readPragmas, 30_000);
      const current = await fetch(config, {
        signal: AbortSignal.timeout(2000),
      });
      assert(current.ok);
      const settings = await current.json();
      const updated = await fetch(config, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ ...settings, durability_mode: "strong" }),
        signal: AbortSignal.timeout(5000),
      });
      assert(updated.ok, "durability config returned HTTP " + updated.status);
      const [journalMode, synchronous, fullfsync] = await readPragmas();
      assert.equal(journalMode, "wal");
      assert.equal(synchronous, "2", "libSQL must use FULL synchronous");
      const result = await runCommerce({
        url: pipeline(origin),
        mixedLocal: { requireWriteReceipts: false },
      });
      console.log(
        JSON.stringify({
          backend: "libSQL",
          journalMode,
          synchronous,
          fullfsync,
          ...result,
        }),
      );
    } finally {
      child.kill("SIGTERM");
      await child.exited;
      await rm(directory, { recursive: true, force: true });
    }
  },
  timeout,
);

test(
  "mixed shopping on standalone Limebase",
  async () => {
    const ws = await workspace("mixed-commerce", "shop", Bun.env, binary);
    const node = await ws.start(["--data-dir", join(ws.root, "local")]);
    const result = await runCommerce({
      url: pipeline(node.url),
      token: authToken,
      mixedLocal: { requireWriteReceipts: true },
    });
    console.log(JSON.stringify({ backend: "Limebase standalone", ...result }));
  },
  timeout,
);

test(
  "mixed shopping with replication and backup",
  () =>
    withArchive(async (env) => {
      const pair = await fixedFixture(env, binary);
      const writer = await pair.startWriter();
      const replica = await pair.startReplica();
      try {
        await eventually(
          async () => assert((await fetch(writer.url + "/ready/leader")).ok),
          60_000,
        );
        const archiveRevision = async () =>
          (await pair.backupStatus()).archived_revision;
        const replicaRevision = () => appliedRevision(replica.url);
        const waitFor = async (
          readRevision: () => Promise<number | null>,
          target: number,
          start: number,
        ) => {
          await eventually(
            async () => assert(((await readRevision()) ?? -1) >= target),
            300_000,
            100,
          );
          return performance.now() - start;
        };
        const lag: {
          round: number;
          concurrency: number;
          lastCommit: number;
          backupBehind: number;
          replicaBehind: number;
          backupMs: number;
          replicaMs: number;
        }[] = [];
        const result = await runCommerce({
          url: pipeline(writer.url),
          token: authToken,
          mixedLocal: {
            requireWriteReceipts: true,
            replicaUrl: pipeline(replica.url + "/replica"),
          },
          async onPhase({ state, round, concurrency, lastCommit }) {
            const start = performance.now();
            if (state === "start") {
              await Promise.all([
                waitFor(archiveRevision, lastCommit, start),
                waitFor(replicaRevision, lastCommit, start),
              ]);
              return;
            }
            const [archived, applied] = await Promise.all([
              archiveRevision(),
              replicaRevision(),
            ]);
            assert(archived !== null && applied !== null);
            const [backupMs, replicaMs] = await Promise.all([
              waitFor(archiveRevision, lastCommit, start),
              waitFor(replicaRevision, lastCommit, start),
            ]);
            lag.push({
              round,
              concurrency,
              lastCommit,
              backupBehind: lastCommit - archived,
              replicaBehind: lastCommit - applied,
              backupMs,
              replicaMs,
            });
          },
        });
        console.log(
          JSON.stringify({
            backend: "Limebase with replica and RustFS",
            lag,
            ...result,
          }),
        );
      } finally {
        await Promise.all([writer.stop("SIGKILL"), replica.stop("SIGKILL")]);
      }
    }),
  timeout,
);
