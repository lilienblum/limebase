import assert from "node:assert/strict";
import { rm } from "node:fs/promises";
import { join, dirname } from "node:path";
import { Database as SQLite } from "bun:sqlite";
import { describe, onTestFinished, test } from "bun:test";

import { execute, nodeAddresses } from "../helpers/cluster-scenarios";
import {
  clusterWorkspace,
  authToken,
  binary,
  buildTestServer,
  encryptionKey,
  eventually,
} from "../helpers/fixtures";
import { fixedFixture } from "../helpers/fixed-fixture";
import { waitForArchive, withArchive } from "../helpers/archive-fixture";
import { streamRelay } from "../helpers/stream-relay";

describe("Cold replica reads", () => {
  buildTestServer();

  function gatedPayloads(env: NodeJS.ProcessEnv) {
    const endpoint = env.LIMEBASE_STORAGE_ENDPOINT!;
    const counts = { blocked: 0, ranged: 0, confirmations: 0 };
    let ownerGate: { wait: Promise<void>; calls: number } | undefined;
    const checkpoints = new Set<number>();
    let hold = false;
    let holdConfirmations = false;
    const gateway = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      async fetch(req) {
        const url = new URL(req.url);
        if (
          ownerGate &&
          req.method === "GET" &&
          url.pathname.endsWith("/storage-owner")
        ) {
          ownerGate.calls++;
          await ownerGate.wait;
        }
        if (
          holdConfirmations &&
          req.method === "PUT" &&
          url.pathname.includes("/native-v1/through/")
        ) {
          counts.confirmations++;
          return new Response(null, { status: 403 });
        }
        if (
          hold &&
          req.method === "GET" &&
          url.pathname.includes("/native-v1/data/") &&
          checkpoints.has(Number(url.pathname.split("/").at(-1)!.split("-")[0]))
        ) {
          if (!req.headers.has("range")) {
            counts.blocked++;
            return new Response(null, { status: 403 });
          }
          counts.ranged++;
        }
        const bytes = req.body && (await req.arrayBuffer());
        if (
          req.method === "PUT" &&
          url.pathname.includes("/native-v1/through/") &&
          bytes
        ) {
          const wire = Buffer.from(bytes);
          const end = 2 + wire.readUInt16LE();
          const manifest = JSON.parse(wire.subarray(34, end).toString());
          if (!manifest.after) checkpoints.add(manifest.sequence);
        }
        const reply = await fetch(endpoint + url.pathname + url.search, {
          method: req.method,
          headers: req.headers,
          body: bytes,
          redirect: "error",
          decompress: false,
        });
        if (!reply.body || req.method === "HEAD") return reply;
        return new Response(await reply.arrayBuffer(), {
          status: reply.status,
          headers: reply.headers,
        });
      },
    });
    return {
      [Symbol.asyncDispose]: () => gateway.stop(true),
      env: { ...env, LIMEBASE_STORAGE_ENDPOINT: gateway.url.origin },
      counts,
      holdOwner(wait: Promise<void>) {
        ownerGate = { wait, calls: 0 };
        return ownerGate;
      },
      holdConfirmations() {
        holdConfirmations = true;
      },
      block() {
        hold = true;
      },
      allow() {
        hold = false;
      },
    };
  }

  const catalogSql = (payloadBytes: number) =>
    `CREATE TABLE catalog AS WITH RECURSIVE seq(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM seq WHERE i<96) SELECT i,printf('item-%d',i) AS title,randomblob(${payloadBytes}) AS payload FROM seq`;
  const createCatalog = catalogSql(16384);
  const lookup = "SELECT title FROM catalog WHERE rowid=42";
  async function checkItem(url: string, replica: boolean) {
    const reply = await execute(url, lookup, {
      read: replica ? "replica" : undefined,
    });
    assert.deepEqual(reply.result.rows, [[{ type: "text", value: "item-42" }]]);
  }

  async function status(url: string): Promise<{
    write_ready: boolean;
    applied_revision?: number;
    archive_read_revision?: number;
  }> {
    const result = await fetch(url + "/cluster/v1/status", {
      headers: { authorization: "Bearer " + authToken },
    });
    assert(result.ok);
    return result.json();
  }

  test(
    "a timed-out cold read shares its unfinished archive verification with later clients",
    () =>
      withArchive(async (env) => {
        await using gate = gatedPayloads(env);
        await using pair = await fixedFixture(gate.env);
        const writer = await pair.startWriter();
        await eventually(() => execute(writer.url, "SELECT 1"));
        const catalog = await execute(writer.url, createCatalog);
        await waitForArchive(writer.url, Number(catalog.revision));
        writer.signal("SIGSTOP");
        const release = Promise.withResolvers<void>();
        const owner = gate.holdOwner(release.promise);
        try {
          const replica = await pair.startReplica();
          const read = () =>
            execute(replica.url, lookup, {
              read: "replica",
              minimum: catalog.revision!,
            });
          // Wait for a real foreground deadline while the initial GET is pending.
          await eventually(async () => {
            const start = performance.now();
            await assert.rejects(read(), /HTTP 503/);
            assert(owner.calls > 0 && performance.now() - start >= 2900);
          });
          const waiting = owner.calls;
          const clients = Array.from({ length: 4 }, () => eventually(read));
          await Bun.sleep(150);
          assert.equal(owner.calls, waiting);
          release.resolve();
          for (const reply of await Promise.all(clients)) {
            assert.equal(reply.result.rows[0][0].value, "item-42");
          }
          assert.equal((await status(replica.url)).applied_revision ?? 0, 0);
          assert(owner.calls > 0);
        } finally {
          release.resolve();
          writer.signal("SIGCONT");
        }
      }),
    120_000,
  );

  test(
    "cold replicas read verified pages while a fresh writer waits for explicit recovery",
    () =>
      withArchive(async (env) => {
        await using gate = gatedPayloads(env);
        await using pair = await fixedFixture(gate.env);
        let writer = await pair.startWriter();
        await eventually(() => execute(writer.url, "SELECT 1"));
        await execute(writer.url, "SELECT 1", { read: "replica" });
        await assert.rejects(
          execute(writer.url, "SELECT 1", { read: "replica", minimum: "1" }),
          /HTTP 503/,
        );
        // Exercise the streamed archive restore (more than one 8 MiB block).
        const catalog = await execute(writer.url, catalogSql(393216));
        const tail =
          "SELECT hex(substr(payload,-32)),length(payload) FROM catalog WHERE i=96";
        const expectedTail = (await execute(writer.url, tail)).result.rows;
        await waitForArchive(writer.url, Number(catalog.revision));
        await writer.stop("SIGKILL");
        await rm(pair.writerDisk, { recursive: true });
        gate.block();
        const replica = await pair.startReplica();
        await eventually(() => checkItem(replica.url, true));
        assert.equal((await status(replica.url)).applied_revision ?? 0, 0);
        assert(gate.counts.ranged > 0);
        assert.equal((await fetch(replica.url + "/ready")).status, 204);
        writer = await pair.startWriter();
        await eventually(() => checkItem(writer.url, true));
        await assert.rejects(checkItem(writer.url, false), /HTTP 503/);
        assert.equal((await status(writer.url)).write_ready, false);
        await assert.rejects(
          execute(
            writer.url,
            "INSERT INTO catalog VALUES(97,'too early',null)",
          ),
          /HTTP 503/,
        );
        await writer.stop("SIGKILL");
        gate.allow();
        const replacementDisk = pair.writerDisk + "-recovered";
        await pair.recoverArchive(replacementDisk);
        writer = await pair.startWriter(replacementDisk);
        await eventually(() => checkItem(writer.url, false));
        assert.deepEqual(
          (await execute(writer.url, tail)).result.rows,
          expectedTail,
        );
        const next = await execute(
          writer.url,
          "INSERT INTO catalog VALUES(97,'ready',null)",
        );
        await eventually(async () => {
          const result = await execute(
            replica.url,
            "SELECT title FROM catalog WHERE i=97",
            { read: "replica", minimum: next.revision! },
          );
          assert.deepEqual(result.result.rows, [
            [{ type: "text", value: "ready" }],
          ]);
        });
        await replica.stop("SIGKILL");
        await writer.stop("SIGKILL");
      }),
    120_000,
  );

  // A replica can read from different verified sources before and after COMMIT.
  async function readAcrossCommit(
    url: string,
    baton: string,
    sql: string,
    minimum: string,
  ) {
    const resume = () =>
      fetch(url + "-replica/v2/pipeline", {
        method: "POST",
        headers: {
          authorization: "Bearer " + authToken,
          "content-type": "application/json",
          "x-limebase-min-revision": minimum,
        },
        body: JSON.stringify({
          baton,
          requests: [sql, "COMMIT", sql, "DELETE FROM marker"].map((sql) => ({
            type: "execute",
            stmt: { sql },
          })),
        }),
      });
    const reply = await resume();
    assert.equal(reply.status, 200);
    const { results } = await reply.json();
    assert.equal(results[1].type, "ok");
    assert.equal(results[3].error.code, "SQLITE_READONLY");
    assert.equal((await resume()).status, 400);
    return [results[0], results[2]].map(
      (entry) => entry.response.result.rows[0][0].value,
    );
  }

  test(
    "an ordinary read refreshes a lagging replica while history replay is blocked",
    () =>
      withArchive(async (env) => {
        await using gate = gatedPayloads(env);
        await using pair = await fixedFixture(gate.env);
        const writer = await pair.startWriter();
        let replica = await pair.startReplica();
        await eventually(() => execute(writer.url, "SELECT 1"));
        const first = await execute(
          writer.url,
          "CREATE TABLE marker AS SELECT 1 AS n",
        );
        const waitApplied = (revision: string) =>
          eventually(async () =>
            assert.equal(
              (await status(replica.url)).applied_revision,
              Number(revision),
            ),
          );
        await waitApplied(first.revision!);
        const pinned = await execute(
          replica.url,
          "BEGIN TRANSACTION READONLY",
          {
            read: "replica",
            minimum: first.revision!,
          },
        );
        assert(pinned.baton);
        const anchor = await execute(writer.url, "UPDATE marker SET n=2");
        await waitApplied(anchor.revision!);
        assert.deepEqual(
          await readAcrossCommit(
            replica.url,
            pinned.baton,
            "SELECT n FROM marker",
            first.revision!,
          ),
          ["1", "2"],
        );
        await replica.stop("SIGKILL");
        const catalog = await execute(writer.url, createCatalog);
        await waitForArchive(writer.url, Number(catalog.revision));
        await writer.stop("SIGKILL");
        gate.block();
        replica = await pair.startReplica();
        await eventually(() => checkItem(replica.url, true));
        const refreshed = await status(replica.url);
        assert.equal(refreshed.archive_read_revision, Number(catalog.revision));
        assert.equal(refreshed.applied_revision, Number(anchor.revision));
        assert(gate.counts.ranged > 0);

        const minimum = catalog.revision!;
        const { baton } = await execute(
          replica.url,
          "BEGIN TRANSACTION READONLY",
          {
            read: "replica",
            minimum,
          },
        );
        assert(baton);
        await assert.rejects(
          execute(replica.url, lookup, {
            read: "replica",
            baton,
            minimum: String(Number(minimum) + 1),
          }),
          /HTTP 409/,
        );
        assert.deepEqual(
          await readAcrossCommit(replica.url, baton, lookup, minimum),
          ["item-42", "item-42"],
        );
        await replica.stop("SIGKILL");
      }),
    90_000,
  );

  test(
    "a cold follower proxies a newer snapshot only to a writer that proves the same archive",
    () =>
      withArchive(async (env) => {
        const [writerUrl, replicaUrl] = nodeAddresses(2, "main");
        const room = await clusterWorkspace("cold-proxy", ["main"], env);
        let mismatch = false;
        let forwardedReads = 0;
        const relay = await streamRelay(writerUrl, {
          beforeForward(path, headers) {
            if (path.endsWith("/stream")) throw new Error("stream unavailable");
            if (path.startsWith("/main-replica/")) {
              assert.match(
                String(headers["x-limebase-expected-archive"] ?? ""),
                /^[0-9a-f]{96}$/,
              );
              forwardedReads++;
              if (mismatch)
                headers["x-limebase-expected-archive"] = "00".repeat(48);
            }
          },
        });
        onTestFinished(() => relay.close());
        const writer = await room.startNode(writerUrl);
        await eventually(() => execute(writer.url, "SELECT 1"));
        const catalog = await execute(writer.url, createCatalog);
        const unavailable = Bun.serve({
          hostname: "127.0.0.1",
          port: 0,
          async fetch() {
            await Bun.sleep(5000);
            return new Response(null, { status: 403 });
          },
        });
        onTestFinished(() => unavailable.stop(true));
        const replica = await room.startNode(replicaUrl, {
          writerUrl: writer.url,
          env: {
            ...env,
            ...relay.env,
            LIMEBASE_STORAGE_ENDPOINT: unavailable.url.origin,
          },
        });
        const firstRead = performance.now();
        await eventually(() => checkItem(replica.url, true));
        assert(
          performance.now() - firstRead < 2500,
          "the cold read waited for the unresponsive bucket",
        );
        const write = await execute(
          writer.url,
          "INSERT INTO catalog VALUES(97,'new',null)",
        );
        const reply = await execute(
          replica.url,
          "SELECT title FROM catalog WHERE i=97",
          { read: "replica", minimum: write.revision! },
        );
        assert.deepEqual(reply.result.rows, [[{ type: "text", value: "new" }]]);
        assert.equal((await status(replica.url)).applied_revision ?? 0, 0);
        assert.equal((await status(replica.url)).archive_read_revision ?? 0, 0);
        assert(forwardedReads >= 2);
        mismatch = true;
        await assert.rejects(
          execute(replica.url, lookup, {
            read: "replica",
            minimum: catalog.revision!,
          }),
          /HTTP 503/,
        );
        await replica.stop("SIGKILL");
        await writer.stop("SIGKILL");
      }),
    90_000,
  );

  test(
    "a staged archive tail is invisible to the follower and prevents strong reads during writer recovery",
    () =>
      withArchive(async (env) => {
        await using gate = gatedPayloads(env);
        await using pair = await fixedFixture(gate.env);
        let writer = await pair.startWriter();
        await eventually(() => execute(writer.url, "SELECT 1"));
        const anchor = await execute(
          writer.url,
          "CREATE TABLE anchor AS SELECT 1 AS n",
        );
        await waitForArchive(writer.url, Number(anchor.revision));
        gate.holdConfirmations();
        const staged = await execute(writer.url, createCatalog);
        await eventually(() => assert(gate.counts.confirmations > 0));
        await writer.stop("SIGKILL");
        await rm(pair.writerDisk, { recursive: true });
        const replica = await pair.startReplica();
        await eventually(async () =>
          assert.equal(
            (await status(replica.url)).applied_revision,
            Number(anchor.revision),
          ),
        );
        await assert.rejects(
          execute(replica.url, "SELECT 1", {
            read: "replica",
            minimum: staged.revision!,
          }),
          /HTTP 503/,
        );
        const catalog = await execute(
          replica.url,
          "SELECT count(*) FROM sqlite_schema WHERE name='catalog'",
          { read: "replica" },
        );
        assert.equal(catalog.result.rows[0][0].value, "0");
        const cli = (...args: string[]) =>
          Bun.$`${binary} ${args} --bucket --database main --storage-prefix shop`
            .env({ ...gate.env, LIMEBASE_ENCRYPTION_KEY: encryptionKey })
            .quiet();
        const schema =
          "SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE '__turso_%' ORDER BY name";
        const queried = await cli("query", schema);
        assert.deepEqual(JSON.parse(queried.text()).rows, [["anchor"]]);
        const file = join(dirname(pair.writerDisk), "confirmed.sqlite");
        await cli("dump", file);
        const dump = new SQLite(file, { readonly: true });
        try {
          assert.deepEqual(dump.query(schema).values(), [["anchor"]]);
          assert.deepEqual(dump.query("PRAGMA integrity_check").values(), [
            ["ok"],
          ]);
        } finally {
          dump.close();
        }
        gate.block();
        assert.notEqual((await pair.recoverArchive().nothrow()).exitCode, 0);
        assert(gate.counts.blocked > 0);
        writer = await pair.startWriter();
        await assert.rejects(
          execute(writer.url, "SELECT n FROM anchor"),
          /HTTP 503/,
        );
        assert.equal((await status(writer.url)).write_ready, false);
        await writer.stop("SIGKILL");
        await replica.stop("SIGKILL");
      }),
    90_000,
  );
});
