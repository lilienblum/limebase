import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/sync";
import assert from "node:assert/strict";
import { join } from "node:path";

const [url, authToken, root] = process.argv.slice(2);
const remote = createClient({ url, authToken });
const select = "SELECT id, title FROM notes ORDER BY id";
const insert = "INSERT INTO notes(id, title) VALUES (?, ?)";
const opts = {
  url,
  authToken,
  path: join(root, "author.db"),
  clientName: "author",
};
const pending = [
  [2, "Map"],
  [3, "Tent"],
  [4, "Compass"],
];
const seed = [1, "Notebook"];
const conflict = [99, "Tent"];

async function storedNotes() {
  const { rows } = await remote.execute(select);
  return noteValues(rows);
}

function noteValues(rows) {
  return rows.map(({ id, title }) => [id, title]);
}

async function watermark() {
  const { rows } = await remote.execute(
    "SELECT client_id, pull_gen, change_id FROM turso_sync_last_change_id",
  );
  assert.equal(rows.length, 1);
  return [rows[0].client_id, rows[0].pull_gen, rows[0].change_id];
}

let client;
try {
  await remote.execute(
    "CREATE TABLE notes(id INTEGER PRIMARY KEY, title TEXT UNIQUE)",
  );
  client = await connect(opts);
  await client.run(insert, ...seed);
  await client.push();
  const before = await watermark();
  await remote.execute({ sql: insert, args: conflict });
  await client.transactionAsync(async (tx) => {
    for (const note of pending) await tx.run(insert, ...note);
  })();

  await assert.rejects(client.push(), /constraint|unique/i);
  assert.deepEqual(await storedNotes(), [seed, conflict]);
  assert.deepEqual(await watermark(), before);
  await client.close();
  client = undefined;
  await remote.execute("DELETE FROM notes WHERE id = ?", [conflict[0]]);

  let lost = false;
  client = await connect({
    ...opts,
    async fetch(input, init) {
      const response = await fetch(input, init);
      if (!lost && new URL(input).pathname === "/v2/pipeline" && response.ok) {
        // Discard the acknowledgment only after another connection can read the whole push.
        const notes = await storedNotes();
        if (notes.length === 1 + pending.length) {
          assert.deepEqual(notes, [seed, ...pending]);
          await response.arrayBuffer();
          lost = true;
          throw new Error("lost push acknowledgment");
        }
      }
      return response;
    },
  });
  await assert.rejects(client.push(), /lost push acknowledgment/);
  assert.equal(lost, true);
  const committed = await watermark();
  assert.notDeepEqual(committed, before);
  await client.close();
  client = undefined;

  client = await connect(opts);
  await client.push();
  await client.pull();
  assert.deepEqual(await storedNotes(), [seed, ...pending]);
  assert.deepEqual(noteValues(await client.all(select)), [seed, ...pending]);
  assert.deepEqual(await watermark(), committed);

  // Each client starts with the same schema. The SDK rewrites CREATE to
  // IF NOT EXISTS, even when the two devices defined different constraints.
  const other = await connect({
    ...opts,
    path: join(root, "other.db"),
    clientName: "other",
  });
  try {
    await client.run("CREATE TABLE rules(code TEXT UNIQUE)");
    await other.run("CREATE TABLE rules(code TEXT)");
    await client.push();
    const firstSchema = await watermark();
    await assert.rejects(other.push(), /conflicting sync schema/);
    assert.deepEqual(await watermark(), firstSchema);
    const { rows } = await remote.execute(
      "SELECT sql FROM sqlite_schema WHERE name='rules'",
    );
    assert.match(rows[0].sql, /UNIQUE/i);
  } finally {
    await other.close();
  }

  // All three devices install the same application migrations while offline.
  // The later pushes see the fully migrated CREATE in the writer's sqlite_schema.
  const teammate = await connect({
    ...opts,
    path: join(root, "teammate.db"),
    clientName: "teammate",
  });
  let migrationBatches = 0;
  const chunked = await connect({
    ...opts,
    path: join(root, "chunked.db"),
    clientName: "chunked",
    pushOperationsThreshold: 1,
    async fetch(input, init) {
      if (new URL(input).pathname === "/v2/pipeline") {
        const { requests } = await new Response(init.body).json();
        if (
          requests.some(
            (r) => r.batch?.steps[0]?.stmt.sql === "BEGIN IMMEDIATE",
          )
        )
          migrationBatches++;
      }
      return fetch(input, init);
    },
  });
  try {
    for (const [db, id] of [
      [client, 1],
      [teammate, 2],
      [chunked, 3],
    ]) {
      await db.run("CREATE TABLE tasks(id INTEGER PRIMARY KEY)");
      await db.run("ALTER TABLE tasks ADD COLUMN title TEXT DEFAULT 'todo'");
      await db.run("ALTER TABLE tasks ADD COLUMN complete INTEGER DEFAULT 0");
      await db.run("INSERT INTO tasks VALUES (?, ?, 1)", id, `task-${id}`);
    }
    await client.push();
    await teammate.push();
    await chunked.push();
    assert.equal(migrationBatches, 4);
    const tasks = "SELECT id, title, complete FROM tasks ORDER BY id";
    const expected = [
      { id: 1, title: "task-1", complete: 1 },
      { id: 2, title: "task-2", complete: 1 },
      { id: 3, title: "task-3", complete: 1 },
    ];
    const { rows } = await remote.execute(tasks);
    assert.deepEqual(
      rows.map(({ id, title, complete }) => ({ id, title, complete })),
      expected,
    );
    for (const db of [client, teammate, chunked]) {
      await db.pull();
      assert.deepEqual(await db.all(tasks), expected);
    }
  } finally {
    await Promise.all([teammate.close(), chunked.close()]);
  }
} finally {
  await client?.close();
  remote.close();
}
