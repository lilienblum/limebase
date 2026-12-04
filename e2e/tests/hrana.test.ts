import { describe, expect, onTestFinished, test } from "bun:test";
import {
  clusterWorkspace,
  authToken,
  workspace,
  buildTestServer,
} from "../helpers/fixtures";
import { primaryOf, nodeAddresses } from "../helpers/cluster-scenarios";

describe("Hrana SQL sessions", () => {
  buildTestServer();

  function hrana(url: string, pipelineVersion = 1) {
    function post(path: string, body: unknown) {
      return fetch(url + path, {
        method: "POST",
        headers: {
          authorization: `Bearer ${authToken}`,
          "content-type": "application/json",
        },
        body: JSON.stringify(body),
      });
    }

    return {
      pipeline: (requests: unknown[], baton: string | null = null) =>
        post(`/v${pipelineVersion}/pipeline`, { baton, requests }),
      cursor: (steps: unknown[], baton: string | null = null) =>
        post("/v1/cursor", { baton, batch: { steps } }),
    };
  }

  function statement(sql: string, want_rows?: boolean) {
    return { sql, want_rows };
  }

  function execute(sql: string, wantRows?: boolean) {
    return { type: "execute", stmt: statement(sql, wantRows) };
  }

  test("v1 bindings preserve int64 values, NULL and literal parameter markers", async () => {
    const { start } = await workspace("bindings");
    const { url } = await start([]);
    const { pipeline } = hrana(url);
    const exact = "9223372036854775807";
    const response = await pipeline([
      {
        type: "execute",
        stmt: {
          sql: "SELECT ?2 AS exact, ?1 AS absent, '@literal' AS text /* ?3 */",
          args: [{ type: "null" }, { type: "integer", value: exact }],
        },
      },
      {
        type: "execute",
        stmt: {
          sql: "SELECT :word || :word AS value",
          named_args: [{ name: "word", value: { type: "text", value: "ab" } }],
        },
      },
      execute("SELECT ?"),
    ]);
    expect(response.status).toBe(200);
    const { results } = await response.json();
    expect(results[0].response.result.rows).toEqual([
      [
        { type: "integer", value: exact },
        { type: "null" },
        { type: "text", value: "@literal" },
      ],
    ]);
    expect(results[1].response.result.rows).toEqual([
      [{ type: "text", value: "abab" }],
    ]);
    expect(results[2].type).toBe("error");
    expect(results[2].error.message).toMatch(/bound arguments/);
  });

  test("stored SQL belongs to its baton and closes independently of the stream", async () => {
    const { start } = await workspace("stored-sql");
    const { url } = await start([]);
    const { pipeline } = hrana(url);
    const prepared = {
      type: "execute",
      stmt: {
        sql_id: 7,
        named_args: [{ name: "word", value: { type: "text", value: "kept" } }],
      },
    };

    const stored = await (
      await pipeline([
        { type: "store_sql", sql_id: 7, sql: "SELECT :word AS value" },
        { type: "store_sql", sql_id: 7, sql: "SELECT 'replaced' AS value" },
      ])
    ).json();
    expect(stored.baton).toBeTruthy();
    expect(stored.results[1]).toMatchObject({
      type: "error",
      error: { message: "duplicate SQL ID" },
    });

    const otherStream = await (await pipeline([prepared])).json();
    expect(otherStream.results[0]).toMatchObject({
      type: "error",
      error: { message: "unknown SQL ID" },
    });

    const used = await (
      await pipeline(
        [
          { type: "describe", sql_id: 7 },
          prepared,
          { type: "close_sql", sql_id: 7 },
          prepared,
        ],
        stored.baton,
      )
    ).json();
    expect(used.baton).toBeNull();
    expect(used.results[0].response.result).toMatchObject({
      is_readonly: true,
      cols: [{ name: "value" }],
      params: [{ name: ":word" }],
    });
    expect(used.results[1].response.result.rows).toEqual([
      [{ type: "text", value: "kept" }],
    ]);
    expect(used.results[2]).toMatchObject({ type: "ok" });
    expect(used.results[3]).toMatchObject({
      type: "error",
      error: { message: "unknown SQL ID" },
    });
  });

  test("foreign key enforcement belongs to the Hrana session", async () => {
    const { start } = await workspace("session-foreign-keys");
    const { url } = await start([]);
    const { pipeline } = hrana(url);
    const configured = await (
      await pipeline([
        execute("CREATE TABLE parent (id INTEGER PRIMARY KEY)"),
        execute("CREATE TABLE child (parent_id INTEGER REFERENCES parent(id))"),
        execute("PRAGMA foreign_keys=on"),
      ])
    ).json();
    expect(configured.results.map((r: { type: string }) => r.type)).toEqual([
      "ok",
      "ok",
      "ok",
    ]);
    expect(configured.baton).toBeTruthy();

    const orphan = execute("INSERT INTO child VALUES (999)");
    const other = await (await pipeline([orphan])).json();
    expect(other.results[0]).toMatchObject({ type: "ok" });

    const enabled = await (
      await pipeline(
        [
          execute("PRAGMA foreign_keys"),
          execute("BEGIN IMMEDIATE"),
          orphan,
          execute("ROLLBACK"),
        ],
        configured.baton,
      )
    ).json();
    expect(enabled.results[0].response.result.rows).toEqual([
      [{ type: "integer", value: "1" }],
    ]);
    expect(enabled.results[1].type).toBe("ok");
    expect(enabled.results[2]).toMatchObject({
      type: "error",
      error: {
        message: expect.stringMatching(/foreign key constraint failed/i),
      },
    });
    expect(enabled.results[3].type).toBe("ok");
    expect(enabled.baton).toBeTruthy();

    const disabled = await (
      await pipeline(
        [execute("PRAGMA foreign_keys=off"), orphan],
        enabled.baton,
      )
    ).json();
    expect(disabled.results.map((r: { type: string }) => r.type)).toEqual([
      "ok",
      "ok",
    ]);
    expect(disabled.baton).toBeNull();
  });

  test("RETURNING reports affected rows and rolls back an unencodable result", async () => {
    const { start } = await workspace("returning");
    const { url } = await start([]);
    const { pipeline } = hrana(url);

    const response = await pipeline([
      execute("CREATE TABLE notes (id INTEGER PRIMARY KEY)"),
      { type: "describe", sql: "PRAGMA user_version" },
      { type: "describe", sql: "PRAGMA user_version = 17" },
      execute("BEGIN IMMEDIATE"),
      execute("INSERT INTO notes VALUES (1) RETURNING id"),
      execute("UPDATE notes SET id = 2 RETURNING id", false),
      execute("INSERT INTO notes VALUES (3) RETURNING 1.0e+999"),
      execute("COMMIT"),
    ]);
    expect(response.status).toBe(200);
    const { results } = await response.json();
    expect(results[1].response.result.is_readonly).toBe(true);
    expect(results[2].response.result.is_readonly).toBe(false);
    expect(results[4].response.result).toMatchObject({
      affected_row_count: 1,
      last_insert_rowid: "1",
      rows: [[{ type: "integer", value: "1" }]],
    });
    expect(results[5].response.result).toMatchObject({
      affected_row_count: 1,
      rows: [],
    });
    expect(results[6]).toMatchObject({
      type: "error",
      error: { message: "non-finite floating-point result" },
    });
    expect(results[7]).toMatchObject({ type: "ok" });

    const reopened = await (
      await pipeline([execute("SELECT id FROM notes")])
    ).json();
    expect(reopened.results[0].response.result.rows).toEqual([
      [{ type: "integer", value: "2" }],
    ]);
  });

  test("cursor streams SQL errors, skips guarded steps, and retains its transaction", async () => {
    const { start } = await workspace("cursor");
    const { url } = await start([]);
    const { pipeline, cursor } = hrana(url);
    const created = await (
      await pipeline([execute("CREATE TABLE notes (body TEXT)")])
    ).json();
    expect(created.results[0]).toMatchObject({ type: "ok" });

    const response = await cursor([
      { stmt: statement("BEGIN") },
      {
        condition: {
          type: "and",
          conds: [
            { type: "ok", step: 0 },
            { type: "not", cond: { type: "is_autocommit" } },
          ],
        },
        stmt: statement("INSERT INTO notes VALUES ('uncommitted')"),
      },
      {
        condition: { type: "ok", step: 1 },
        stmt: statement("SELECT body FROM notes"),
      },
      { condition: { type: "error", step: 1 }, stmt: statement("ROLLBACK") },
      { stmt: statement("SELECT * FROM absent") },
      { condition: { type: "error", step: 4 }, stmt: statement("SELECT 42") },
    ]);
    expect(response.status).toBe(200);
    expect(response.headers.get("content-type")).toBe("application/x-ndjson");
    const [header, ...entries] = (await response.text())
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line));
    expect(header.baton).toBeTruthy();
    expect(
      entries
        .filter((entry) => entry.type === "step_begin")
        .map((entry) => entry.step),
    ).toEqual([0, 1, 2, 5]);
    expect(
      entries.filter((entry) => entry.type === "row").map((entry) => entry.row),
    ).toEqual([
      [{ type: "text", value: "uncommitted" }],
      [{ type: "integer", value: "42" }],
    ]);
    expect(entries.find((entry) => entry.type === "step_error")).toMatchObject({
      step: 4,
      error: { code: "SQL_ERROR" },
    });

    const rolledBack = await (
      await pipeline(
        [execute("ROLLBACK"), execute("SELECT body FROM notes")],
        header.baton,
      )
    ).json();
    expect(rolledBack.results[0]).toMatchObject({ type: "ok" });
    expect(rolledBack.results[1].response.result.rows).toEqual([]);
    expect(rolledBack.baton).toBeNull();
  });

  test("a rollback conflict releases the writer and discards the private transaction", async () => {
    const { start } = await workspace("writer-conflict");
    const { url } = await start([]);
    const { pipeline } = hrana(url);

    const active = await (
      await pipeline([
        execute("CREATE TABLE notes (id INTEGER PRIMARY KEY)"),
        execute("BEGIN IMMEDIATE"),
        execute("INSERT INTO notes VALUES (1)"),
      ])
    ).json();
    expect(active.baton).toBeTruthy();
    expect(active.results[2]).toMatchObject({ type: "ok" });

    const blocked = await (
      await pipeline([
        execute("INSERT INTO notes VALUES (2)"),
        execute("SELECT id FROM notes"),
      ])
    ).json();
    expect(blocked.results[0]).toMatchObject({
      type: "error",
      error: { code: "SQLITE_BUSY" },
    });
    expect(blocked.results[1].response.result.rows).toEqual([]);

    const rolledBack = await (
      await pipeline(
        [
          execute("INSERT OR ROLLBACK INTO notes VALUES (1)"),
          { type: "get_autocommit" },
        ],
        active.baton,
      )
    ).json();
    expect(rolledBack.results[0]).toMatchObject({ type: "error" });
    expect(rolledBack.results[1].response.is_autocommit).toBe(true);
    expect(rolledBack.baton).toBeNull();

    const written = await (
      await pipeline([
        execute("INSERT INTO notes VALUES (2)"),
        execute("SELECT id FROM notes"),
      ])
    ).json();
    expect(written.results[0]).toMatchObject({ type: "ok" });
    expect(written.results[1].response.result.rows).toEqual([
      [{ type: "integer", value: "2" }],
    ]);
  });

  test("an aborted SDK transaction stays closed when its baton changes endpoint", async () => {
    const { start } = await workspace("aborted-sdk-baton");
    const { url } = await start([]);
    const sdk = hrana(url, 2);
    const legacy = hrana(url);
    const failed = await (
      await sdk.pipeline([
        execute("CREATE TABLE notes(id INTEGER PRIMARY KEY)"),
        execute("BEGIN IMMEDIATE"),
        execute("INSERT INTO notes VALUES (1)"),
        execute("INSERT OR ROLLBACK INTO notes VALUES (1)"),
      ])
    ).json();
    expect(failed.results[3].type).toBe("error");
    expect(failed.baton).toBeTruthy();

    const attempt = await (
      await legacy.pipeline(
        [execute("INSERT INTO notes VALUES (2)")],
        failed.baton,
      )
    ).json();
    expect(attempt.results[0].error.code).toBe("TRANSACTION_CLOSED");
    const cursor = await legacy.cursor(
      [{ stmt: statement("SELECT * FROM notes") }],
      attempt.baton,
    );
    const entries = (await cursor.text())
      .trim()
      .split("\n")
      .map((line) => JSON.parse(line));
    expect(entries[1]).toMatchObject({
      type: "step_error",
      error: { code: "TRANSACTION_CLOSED" },
    });
    const clean = await (
      await sdk.pipeline(
        [execute("ROLLBACK"), execute("SELECT * FROM notes")],
        entries[0].baton,
      )
    ).json();
    expect(clean.results[0].type).toBe("ok");
    expect(clean.results[1].response.result.rows).toEqual([]);
  });

  test("malformed Hrana requests preserve the active transaction", async () => {
    const { start } = await workspace("hrana");
    const { url, stop } = await start([]);
    const { pipeline, cursor } = hrana(url);
    const begin = await pipeline([
      execute("CREATE TABLE notes(body TEXT)"),
      execute("BEGIN"),
      execute("INSERT INTO notes VALUES ('kept')"),
    ]);
    const { baton, results } = await begin.json();
    expect(baton).toBeTruthy();
    expect(results.map((result: { type: string }) => result.type)).toEqual([
      "ok",
      "ok",
      "ok",
    ]);

    const misplacedClose = await pipeline(
      [{ type: "close" }, execute("ROLLBACK")],
      baton,
    );
    expect(misplacedClose.status).toBe(400);

    const batch = {
      steps: [
        { stmt: statement("INSERT INTO notes VALUES ('discarded')") },
        {
          condition: { type: "not", cond: { type: "ok", step: 1 } },
          stmt: statement("SELECT 1"),
        },
      ],
    };
    const rejectedCursor = await cursor(batch.steps, baton);
    expect(rejectedCursor.status).toBe(400);

    const badBatch = await pipeline([{ type: "batch", batch }], baton);
    expect(badBatch.status).toBe(200);
    const retry = await badBatch.json();
    expect(retry.results[0].type).toBe("error");
    const commit = await pipeline(
      [execute("COMMIT"), execute("SELECT body FROM notes")],
      retry.baton,
    );
    expect(commit.status).toBe(200);
    const finished = await commit.json();
    expect(
      finished.results.map((result: { type: string }) => result.type),
    ).toEqual(["ok", "ok"]);
    expect(finished.results[1].response.result.rows).toEqual([
      [{ type: "text", value: "kept" }],
    ]);
    await stop();
  }, 30000);

  test("a forwarded cursor commits a named transaction and streams its results", async () => {
    const { startNode } = await clusterWorkspace("forward-cursor", ["orders"]);
    const [primary, secondary] = nodeAddresses(2);
    const writer = primary + "/sql/orders";
    const follower = secondary + "/sql/orders";
    await startNode(primary);
    await primaryOf([writer]);
    await startNode(secondary, { writerUrl: primary });
    expect(await primaryOf([writer, follower])).toBe(writer);

    const connection = hrana(follower);
    const begin = await connection.pipeline([execute("BEGIN IMMEDIATE")]);
    expect(begin.status).toBe(200);
    const transaction = await begin.json();
    expect(transaction.baton).toBeTruthy();
    expect(
      (
        await hrana(follower + "-replica").pipeline(
          [execute("COMMIT")],
          transaction.baton,
        )
      ).status,
    ).toBe(400);
    const created = await connection.cursor(
      [
        { stmt: statement("CREATE TABLE items(id INTEGER PRIMARY KEY)") },
        {
          stmt: statement(
            "INSERT INTO items VALUES (42) RETURNING id, hex(zeroblob(40000))",
          ),
        },
        { stmt: statement("COMMIT") },
      ],
      transaction.baton,
    );
    expect(created.status).toBe(200);
    expect(
      Number(created.headers.get("x-limebase-commit-revision")),
    ).toBeGreaterThan(0);
    const entries = (await created.text())
      .trimEnd()
      .split("\n")
      .map((line) => JSON.parse(line));
    expect(entries.some((entry) => entry.last_insert_rowid === "42")).toBe(
      true,
    );
    expect(entries.find((entry) => entry.type === "row").row[1].value).toBe(
      "0".repeat(80000),
    );

    const report = await hrana(follower).cursor([
      {
        stmt: statement(
          "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<4096) SELECT i, zeroblob(1024) FROM n",
        ),
      },
    ]);
    expect(report.status).toBe(200);
    expect(report.headers.get("x-limebase-commit-revision")).toBeNull();
    const reader = report
      .body!.pipeThrough(new TextDecoderStream())
      .getReader();
    let prefix = "";
    try {
      while (!prefix.includes('"type":"row"')) {
        const { value, done } = await reader.read();
        if (done) throw new Error("report ended before its first row");
        prefix += value;
      }
      expect(prefix).toContain('"baton":null');
      expect(prefix).not.toContain('"type":"step_end"');
    } finally {
      await reader.cancel();
    }
    const after = await (
      await hrana(writer).pipeline([execute("SELECT id FROM items")])
    ).json();
    expect(after.results[0].response.result.rows[0][0].value).toBe("42");
  }, 60_000);
});
