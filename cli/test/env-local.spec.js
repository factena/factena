import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));

function invoke(...args) {
  return spawnSync(
    process.execPath,
    [cli, 'env', ...args, '--runtime', 'local'],
    {
      encoding: 'utf8',
      timeout: 6000,
      env: {
        PATH: '',
        HOME: process.env.HOME,
        DATABASE_URL: 'http://user:sentinel@localhost/db',
      },
    },
  );
}

test('standalone discovery works without cluster or container tools', () => {
  const result = invoke('list');

  assert.equal(result.status, 0, result.stderr);
  assert.match(result.stdout, /NAME/);
});

test('wrong connection scheme fails before build without revealing credentials', () => {
  const result = invoke('up', 'postgres', '--name', 'test-invalid-local');

  assert.equal(result.status, 1);
  assert.match(result.stderr, /PostgreSQL URL/);
  assert.doesNotMatch(result.stderr, /sentinel/);
});

test('MongoDB requires a database and replica set, and accepts multiple members', async () => {
  const { connection } = await import('../dist/env/local.js');
  const uri = 'mongodb://db1:27017,db2:27017/dev?replicaSet=rs0';

  assert.deepEqual(connection('mongodb', uri), {
    MONGODB_URI: uri,
    MONGODB_DATABASE: 'dev',
  });
  assert.throws(() => connection('mongodb', 'mongodb://localhost/test'));
  assert.throws(() =>
    connection('mongodb', 'mongodb://localhost/?replicaSet=rs0'),
  );
  assert.throws(() =>
    connection('mongodb', 'mongodb://localhost/admin?replicaSet=rs0'),
  );
});

test('stale record cannot identify the current test process as an adapter', async () => {
  const { control } = await import('../dist/env/local.js');
  const { randomUUID } = await import('node:crypto');

  await assert.rejects(
    control({ pid: process.pid, instance: randomUUID(), port: 2113 }, true),
    /identity/,
  );
  assert.ok(process.pid > 1);
});
