import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { cp, mkdtemp, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { createClient } from '@libsql/client';
import { connect } from '@tursodatabase/serverless';

const fixture = fileURLToPath(new URL('../../../limebase/tests/fixtures/format-1', import.meta.url));
const binary = fileURLToPath(new URL('../../../target/debug/limebase', import.meta.url));
const authToken = 'local-integration-test';

async function start(cwd, t, flags, legacy = false) {
  const key = Buffer.alloc(32, 0x42);
  const child = spawn(binary, ['serve', '--listen', '127.0.0.1:0', '--prefix', 'notes', ...flags], {
    cwd,
    env: {
      ...process.env,
      LIMEBASE_AUTH_TOKEN: legacy ? undefined : authToken,
      LIMEBASE_ENCRYPTION_KEY: legacy ? undefined : key.toString('base64'),
      CLIONEDB_AUTH_TOKEN: legacy ? authToken : 'old-token',
      CLIONEDB_ENCRYPTION_KEY: legacy ? key.toString('hex') : 'old-key',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  const exited = once(child, 'exit');
  const stop = async () => { child.kill(); await exited; };
  t.after(stop);
  const lines = createInterface({ input: child.stderr });
  const [message] = await Promise.race([
    once(lines, 'line'), exited.then(() => { throw new Error('server exited before listening'); }),
  ]);
  const url = message.match(/http:\/\/127\.0\.0\.1:\d+/)?.[0];
  assert.ok(url, message);
  return { url, stop };
}

test('real SDKs can read v0, commit, roll back and recover after restart', { timeout: 30000 }, async t => {
  const root = await mkdtemp(join(tmpdir(), 'limebase-sdk-'));
  const dir = join(root, 'clionedb-data');
  const index = join(root, 'checkpoint-index');
  try {
    await cp(fixture, dir, { recursive: true });
    const { url, stop } = await start(root, t, ['--data-dir', dir, '--incremental', '--checkpoint-index', index]);
    for (const path of ['/v2/pipeline', '/v3/pipeline', '/v3/cursor']) {
      for (const authorization of ['', 'Bearer incorrect']) {
        const response = await fetch(url + path, { method: 'POST', headers: { authorization }, body: 'invalid' });
        assert.equal(response.status, 401);
      }
    }
    const client = createClient({ url, authToken });
    const turso = connect({ url, authToken });
    assert.equal((await client.execute('SELECT body FROM notes')).rows[0].body, 'written by v0');
    assert.equal((await turso.get('SELECT body FROM notes')).body, 'written by v0');
    assert.equal((await readdir(join(dir, 'notes', 'commits'))).length, 1);

    await client.executeMultiple('CREATE TABLE things (id INTEGER PRIMARY KEY, data BLOB); CREATE INDEX by_data ON things(data);');
    const bytes = Uint8Array.from([0, 17, 255]);
    const inserted = await client.execute({ sql: 'INSERT INTO things(data) VALUES (:v)', args: { v: bytes } });
    assert.equal(inserted.rowsAffected, 1);
    const row = await turso.get('SELECT data FROM things WHERE id=?', inserted.lastInsertRowid);
    assert.deepEqual(new Uint8Array(row.data), bytes);

    const tx = await client.transaction('write');
    await tx.execute("INSERT INTO notes VALUES ('rolled back')");
    assert.equal((await turso.get('SELECT count(*) AS n FROM notes')).n, 1);
    await tx.rollback();

    await client.batch(["INSERT INTO notes VALUES ('first')", "INSERT INTO notes VALUES ('second')"], 'write');
    await assert.rejects(client.batch(["INSERT INTO notes VALUES ('oops')", 'INSERT INTO absent VALUES (1)'], 'write'));
    await turso.run('INSERT INTO notes VALUES (?)', 'from Turso SDK');
    client.close();
    await turso.close();
    assert.ok((await readdir(join(dir, 'notes', 'wal'))).length > 0);
    await stop();

    assert.equal((await readdir(index)).length, 1);
    const restarted = await start(root, t, ['--checkpoint-index', index], true);
    const reader = createClient({ url: restarted.url, authToken });
    const result = await reader.execute('SELECT body FROM notes ORDER BY rowid');
    assert.deepEqual(result.rows.map(r => r.body), ['written by v0', 'first', 'second', 'from Turso SDK']);
    reader.close();

    for (const folder of ['commits', 'images']) {
      for (const file of await readdir(join(fixture, 'notes', folder))) {
        const path = join('notes', folder, file);
        assert.deepEqual(await readFile(join(dir, path)), await readFile(join(fixture, path)));
      }
    }
    await restarted.stop();
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});
