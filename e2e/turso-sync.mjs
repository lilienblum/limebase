import { createClient } from "@libsql/client";
import { connect } from "@tursodatabase/sync";
import assert from "node:assert/strict";
import { join } from "node:path";

const [phase, url, authToken, root] = process.argv.slice(2);
const remote = createClient({ url, authToken });
const columns = ["id", "body"];
const select = "SELECT id, body FROM notes ORDER BY id";
const insert = "INSERT INTO notes(id, body) VALUES (?, ?)";
const edit = "UPDATE notes SET body = ? WHERE id = ?";
const seed = [1, "Packing list"];
const offline = [2, "Add field guide"];
const direct = [3, "Check ferry times"];
const updatedOffline = [2, "Add field guide and map"];

const clients = [];
async function open(name, token = authToken) {
  const client = await connect({
    path: join(root, `${name}.db`),
    clientName: name,
    url,
    authToken: token,
  });
  clients.push(client);
  return client;
}

function rows(result) {
  return result.map((row) => columns.map((col) => row[col]));
}

async function checkRemote(expected) {
  assert.deepEqual(rows((await remote.execute(select)).rows), expected);
}

async function checkLocal(client, expected) {
  assert.deepEqual(rows(await client.all(select)), expected);
}

try {
  switch (phase) {
    case "bootstrap": {
      const first = await open("before-schema");
      assert.deepEqual(await first.get("SELECT 1 AS ready"), { ready: 1 });
      await assert.rejects(open("unauthorized", "wrong-token"), /401/);
      await remote.batch([
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)",
        { sql: insert, args: seed },
      ]);
      await first.pull();
      await checkLocal(first, [seed]);
      await checkLocal(await open("author"), [seed]);
      await checkLocal(await open("observer"), [seed]);
      break;
    }
    case "offline": {
      const author = await open("author");
      await author.run(insert, ...offline);
      await checkLocal(author, [seed, offline]);
      await checkLocal(await open("observer"), [seed]);
      break;
    }
    case "publish": {
      await checkRemote([seed]);
      let token = "wrong-token";
      const author = await open("author", async () => token);
      await assert.rejects(author.push(), /401/);
      await checkRemote([seed]);

      token = authToken;
      await author.push();
      await author.push();
      await checkRemote([seed, offline]);

      const observer = await open("observer");
      await checkLocal(observer, [seed]);
      await observer.pull();
      await checkLocal(observer, [seed, offline]);

      await observer.run(edit, updatedOffline[1], offline[0]);
      await remote.execute({ sql: insert, args: direct });
      await observer.pull();
      await checkLocal(observer, [seed, updatedOffline, direct]);
      await checkRemote([seed, offline, direct]);
      break;
    }
    case "reopen": {
      const observer = await open("observer");
      await checkLocal(observer, [seed, updatedOffline, direct]);
      await observer.push();
      await observer.push();
      await checkRemote([seed, updatedOffline, direct]);
      const author = await open("author");
      await author.pull();
      await checkLocal(author, [seed, updatedOffline, direct]);

      // Both clients start at the same remote state and edit the same field.
      await observer.pull();
      const authorEdit = [1, "Pack tent"];
      const observerEdit = [1, "Pack stove"];
      const separateEdit = [2, "Bring printed map"];
      await author.run(edit, authorEdit[1], authorEdit[0]);
      await author.run("DELETE FROM notes WHERE id = ?", direct[0]);
      await observer.run(edit, observerEdit[1], observerEdit[0]);
      await observer.run(edit, separateEdit[1], separateEdit[0]);
      await author.push();
      await checkRemote([authorEdit, updatedOffline]);

      await observer.pull();
      await checkLocal(observer, [observerEdit, separateEdit]);
      await observer.push();
      await checkRemote([observerEdit, separateEdit]);
      await author.pull();
      await checkLocal(author, [observerEdit, separateEdit]);
      break;
    }
    default:
      throw new Error(`Unknown test phase: ${phase}`);
  }
} finally {
  for (const client of clients) await client.close();
  remote.close();
}
