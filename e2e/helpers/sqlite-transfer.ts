import { expect, onTestFinished } from "bun:test";
import { Database as SQLite } from "bun:sqlite";
import { join } from "node:path";
import {
  GetObjectCommand,
  ListObjectsV2Command,
  type S3Client,
} from "@aws-sdk/client-s3";
import { binary, encryptionKey, authToken, workspace } from "./fixtures";

export async function verifySqliteTransfer(fixture: {
  client: S3Client;
  bucket: string;
  env: NodeJS.ProcessEnv;
  scope: { prefix: string };
}) {
  const { env, scope, client, bucket } = fixture;
  const { root, start } = await workspace("sqlite-transfer", null, env);
  const disk = join(root, "disk");
  const prefix = scope.prefix + "sqlite-transfer";
  const storage = ["--bucket", "--storage-prefix", prefix];
  const args = [...storage, "--database", "catalog"];
  const cli = (flags: string[], key = encryptionKey) =>
    Bun.$`${binary} ${flags}`
      .env({
        ...env,
        LIMEBASE_ENCRYPTION_KEY: key,
        LIMEBASE_AUTH_TOKEN: authToken,
      })
      .quiet()
      .nothrow();
  const run = async (...flags: string[]) => {
    const result = await cli(flags);
    if (result.exitCode !== 0) throw Error(result.stderr.toString());
    return result.text();
  };
  const input = join(root, "a 'source'.db");
  const source = new SQLite(input, { create: true });
  onTestFinished(() => source.close());
  source.exec(`
      PRAGMA journal_mode=WAL;
      PRAGMA wal_autocheckpoint=0;
      CREATE TABLE catalog (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT, payload BLOB);
      CREATE TABLE audit (entry TEXT);
      CREATE TABLE archive (payload BLOB);
      INSERT INTO archive VALUES (zeroblob(11534336));
      CREATE INDEX by_name ON catalog(name);
      CREATE VIEW labels AS SELECT id, name FROM catalog;
      CREATE TRIGGER log_insert AFTER INSERT ON catalog BEGIN INSERT INTO audit VALUES (new.name); END;
      INSERT INTO catalog VALUES(1, 'from the WAL', randomblob(102400));
      INSERT INTO catalog VALUES(21, 'removed', NULL);
      DELETE FROM catalog WHERE id=21;
      INSERT INTO audit(rowid,entry) VALUES(980,'explicit rowid');
      PRAGMA user_version=31;
      PRAGMA application_id=1234;
    `);
  source.exec("BEGIN; INSERT INTO catalog(name) VALUES ('uncommitted')");
  // A sibling history already exists under the same deployment prefix.
  const reports = [...storage, "--database", "reports"];
  const sibling = join(root, "reports.sqlite");
  const other = new SQLite(sibling, { create: true });
  other.exec("CREATE TABLE totals(value INTEGER)");
  other.close();
  await run("import", ...reports, "--dir", disk, sibling);
  await run("import", ...args, "--dir", disk, input);
  for (const name of ["reports", "catalog"]) {
    expect(
      await Bun.file(join(disk, "sql", name, "data", "main.db")).exists(),
    ).toBe(true);
  }
  expect(
    JSON.parse(await run("query", ...reports, "SELECT count(*) FROM totals"))
      .rows,
  ).toEqual([[0]]);
  expect(
    (await cli(["query", ...reports, "SELECT * FROM catalog"])).exitCode,
  ).not.toBe(0);
  expect(await run("cleanup", ...args)).toMatch(/published=[1-9]/);
  expect(source.query("SELECT count(*) AS n FROM catalog").get()).toEqual({
    n: 2,
  });
  source.exec("ROLLBACK");
  const expectedBlob = source
    .query("SELECT hex(payload) AS h FROM catalog")
    .get() as { h: string };
  const read = JSON.parse(
    await run("query", ...args, "SELECT id, name FROM labels"),
  );
  expect(read.rows).toEqual([[1, "from the WAL"]]);
  const images = await client.send(
    new ListObjectsV2Command({
      Bucket: bucket,
      Prefix: prefix + "/sql/catalog/archive/native-v1/data/",
    }),
  );
  const image = await client.send(
    new GetObjectCommand({ Bucket: bucket, Key: images.Contents![0].Key }),
  );
  const encrypted = await image.Body!.transformToByteArray();
  expect(Buffer.from(encrypted.subarray(0, 5)).toString()).toBe("Turso");
  expect(Buffer.from(encrypted).includes(Buffer.from("from the WAL"))).toBe(
    false,
  );
  const server = await start([...storage, "--dir", disk]);
  const write = JSON.parse(
    await run(
      "query",
      "--url",
      server.origin,
      "--database",
      "catalog",
      "INSERT INTO catalog(name) VALUES ('through SQL') RETURNING id",
    ),
  );
  expect(write.rows).toEqual([[22]]);
  await run("backup", "--url", server.origin, "--database", "catalog");
  await server.stop();
  const output = join(root, "dump.sqlite");
  const wrongKey = new Uint8Array(32).fill(9).toBase64();
  expect((await cli(["dump", ...args, output], wrongKey)).exitCode).not.toBe(0);
  expect(await Bun.file(output).exists()).toBe(false);
  await run("dump", ...args, output);
  const local = new SQLite(output, { readonly: true });
  try {
    expect(local.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
    expect(local.query("PRAGMA user_version").values()).toEqual([[31]]);
    expect(local.query("PRAGMA application_id").values()).toEqual([[1234]]);
    expect(
      local
        .query("SELECT length(payload), hex(substr(payload, -4)) FROM archive")
        .values(),
    ).toEqual([[11534336, "00000000"]]);
    expect(
      local.query("SELECT hex(payload) FROM catalog WHERE id=1").values(),
    ).toEqual([[expectedBlob.h]]);
    expect(local.query("SELECT * FROM labels ORDER BY id").values()).toEqual([
      [1, "from the WAL"],
      [22, "through SQL"],
    ]);
    expect(
      local
        .query("SELECT rowid, entry FROM audit WHERE rowid>=980 ORDER BY rowid")
        .values(),
    ).toEqual([
      [980, "explicit rowid"],
      [981, "through SQL"],
    ]);
    expect(
      local
        .query(
          "SELECT name FROM sqlite_schema WHERE type='index' AND name='by_name'",
        )
        .values(),
    ).toEqual([["by_name"]]);
  } finally {
    local.close();
  }
  expect(
    (await cli(["import", ...args, "--dir", disk, input])).stderr.toString(),
  ).toContain("empty destination database");
  expect((await cli(["dump", ...args, output])).stderr.toString()).toContain(
    "already exists",
  );
  expect(
    (
      await cli([
        "dump",
        ...storage,
        "--database",
        "absent",
        join(root, "missing.db"),
      ])
    ).exitCode,
  ).not.toBe(0);
}
