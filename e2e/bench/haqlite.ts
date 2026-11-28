// bun test ./e2e/bench/haqlite.ts (HAQLITE_BENCH_BINARY and R2 settings)
import assert from "node:assert/strict";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import { test } from "bun:test";
import { DeleteObjectCommand } from "@aws-sdk/client-s3";
import { nodeAddresses } from "../cluster-scenarios";
import { eventually } from "../fixtures";
import { cloudSettings, storageConnection, storageScope } from "../storage";
import { runCommerce } from "./commerce";

test(
  "HaQLite Continuous commerce and independent R2 restore",
  async () => {
    assert(
      Bun.env.HAQLITE_BENCH_BINARY,
      "set HAQLITE_BENCH_BINARY to the release server",
    );
    const binary = await realpath(Bun.env.HAQLITE_BENCH_BINARY);
    const settings = cloudSettings("Cloudflare R2");
    const { client } = storageConnection(settings);
    const scope = storageScope(client, settings.bucket, "bench");
    // Upstream puts the lease at <database-name>/_lease.json regardless of serve.prefix.
    const name = "limebase-bench-haqlite-" + crypto.randomUUID();
    const root = await mkdtemp(join(tmpdir(), "haqlite-commerce-"));
    const env = {
      HOME: Bun.env.HOME,
      PATH: Bun.env.PATH,
      AWS_REGION: settings.region,
      AWS_ENDPOINT_URL_S3: settings.endpoint,
      AWS_ACCESS_KEY_ID: settings.credentials.accessKeyId,
      AWS_SECRET_ACCESS_KEY: settings.credentials.secretAccessKey,
      ...(settings.credentials.sessionToken && {
        AWS_SESSION_TOKEN: settings.credentials.sessionToken,
      }),
      AWS_EC2_METADATA_DISABLED: "true",
      HADB_BUCKET: settings.bucket,
      RUST_LOG: "warn",
    };
    const [url, forwarding] = nodeAddresses(2);
    const token = crypto.randomUUID();
    const headers = {
      authorization: "Bearer " + token,
      "content-type": "application/json",
    };
    const pipeline = url + "/v2/pipeline";
    async function query(sql: string): Promise<(string | number)[][]> {
      const response = await fetch(pipeline, {
        method: "POST",
        headers,
        signal: AbortSignal.timeout(45_000),
        body: JSON.stringify({
          requests: [
            { type: "execute", stmt: { sql, args: [] } },
            { type: "close" },
          ],
        }),
      });
      assert(response.ok);
      const entry = (await response.json()).results[0];
      assert(entry.response?.result, entry.error?.code);
      return entry.response.result.rows.map(
        (row: { type: string; value: string }[]) =>
          row.map((cell) =>
            cell.type === "integer" ? Number(cell.value) : cell.value,
          ),
      );
    }
    const attempts: { attempt: number; verified: boolean; detail: string }[] =
      [];
    let node: Bun.Subprocess | undefined;
    try {
      const config = [
        "[s3]",
        "bucket=" + JSON.stringify(settings.bucket),
        "endpoint=" + JSON.stringify(settings.endpoint),
        "[serve]",
        "db_path=" + JSON.stringify(join(root, name + ".db")),
        "prefix=" + JSON.stringify(scope.prefix),
        "secret=" + JSON.stringify(token),
        "port=" + new URL(url).port,
        "forwarding_port=" + new URL(forwarding).port,
      ].join("\n");
      await writeFile(join(root, "haqlite.toml"), config, { mode: 0o600 });
      node = Bun.spawn([binary, "serve"], {
        cwd: root,
        env,
        stdout: Bun.file(join(root, "server.log")),
        stderr: Bun.file(join(root, "server.err")),
      });
      await eventually(
        async () => {
          assert.equal(node!.exitCode, null);
          const status = await fetch(url + "/status", {
            headers,
            signal: AbortSignal.timeout(5000),
          });
          assert.equal((await status.json()).role, "Leader");
        },
        60_000,
        250,
      );
      const session = {
        synchronous: (await query("PRAGMA synchronous"))[0][0],
        journalMode: (await query("PRAGMA journal_mode"))[0][0],
        autoCheckpoint: (await query("PRAGMA wal_autocheckpoint"))[0][0],
        sqliteVersion: (await query("SELECT sqlite_version()"))[0][0],
      };
      const result = await runCommerce({
        url: pipeline,
        token,
        afterVerification: async () => {
          const names = (
            await query(
              "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'shop_%' ORDER BY name",
            )
          ).flat();
          assert.equal(names.length, 4);
          const contents = new Map<string, (string | number)[][]>();
          for (const table of names) {
            assert(
              typeof table === "string" &&
                /^shop_[a-f0-9]{32}_(customers|products|orders|lines)$/.test(
                  table,
                ),
            );
            const sql = "SELECT * FROM " + table + " ORDER BY 1,2";
            contents.set(sql, await query(sql));
          }
          for (let attempt = 1; attempt <= 5; attempt++) {
            const file = join(root, "restored-" + attempt + ".db");
            const restore = Bun.spawn(
              [
                binary,
                "restore",
                name,
                "--prefix",
                scope.prefix,
                "--output",
                file,
              ],
              {
                cwd: root,
                env,
                stdout: "ignore",
                stderr: "ignore",
                timeout: 45_000,
              },
            );
            let detail = "restore command failed";
            if ((await restore.exited) === 0) {
              try {
                using restored = new Database(file, { readonly: true });
                assert.deepEqual(
                  restored.query("PRAGMA integrity_check").values(),
                  [["ok"]],
                );
                for (const [sql, expected] of contents)
                  assert.deepEqual(restored.query(sql).values(), expected);
                attempts.push({
                  attempt,
                  verified: true,
                  detail: "all four tables matched",
                });
                break;
              } catch (error) {
                detail =
                  error instanceof Error && /malformed/i.test(error.message)
                    ? "malformed SQLite file"
                    : "schema, contents or integrity differed";
              }
            }
            attempts.push({ attempt, verified: false, detail });
            if (attempt < 5) await Bun.sleep(1500);
          }
        },
      });
      const { recoveredStateVerified, ...liveVerification } =
        result.verification;
      console.log(
        JSON.stringify({
          backend: "HaQLite",
          storage: "R2",
          mode: "SingleWriter Continuous",
          session,
          ...result,
          verification: liveVerification,
          restoreAttempts: attempts,
        }),
      );
      assert(
        attempts.some((a) => a.verified),
        "independent R2 restore did not match the live state",
      );
    } finally {
      try {
        if (node) {
          node.kill("SIGKILL");
          await node.exited;
        }
        try {
          await scope.clean();
        } finally {
          await client.send(
            new DeleteObjectCommand({
              Bucket: settings.bucket,
              Key: name + "/_lease.json",
            }),
          );
        }
      } finally {
        client.destroy();
        await rm(root, { recursive: true, force: true });
      }
    }
  },
  10 * 60_000,
);
