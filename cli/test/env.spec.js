import test from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));

function invoke(...args) {
  return spawnSync(process.execPath, [cli, 'env', ...args], {
    encoding: 'utf8',
    timeout: 5000,
    env: { ...process.env, KUBECONFIG: '/dev/null' },
  });
}

test('environment help describes lifecycle without cluster access', () => {
  const result = invoke('--help');

  assert.equal(result.status, 0);
  assert.match(result.stdout, /factena env up/);
  assert.match(result.stdout, /destroy/);
});

test('reject unsafe or ambiguous targets before cluster access', () => {
  for (const args of [
    ['down', '../default'],
    ['up', 'postgres', '--name', '-x'],
    ['up', 'mysql', '--name', 'test'],
    ['destroy', 'postgres', '--yes'],
    ['stop', 'pg', 'extra'],
    ['up', 'mongodb', '--runtime', 'unsupported'],
  ]) {
    const result = invoke(...args);

    assert.equal(result.status, 1);
    assert.match(result.stderr, /Invalid|Expected|Unsupported/);
  }
});

test('namespace ownership and backend are mandatory, not inferred from a prefix', async () => {
  const { identity } = await import('../dist/env/state.js');
  const metadata = {
    name: 'kcli-env-dev',
    uid: '42',
    labels: { 'kcli.dev/owner': 'env-v1', 'kcli.dev/backend': 'mongodb' },
  };

  assert.equal(identity(metadata, 'dev').backend, 'mongodb');
  assert.throws(() => identity({ ...metadata, labels: {} }, 'dev'));
  assert.throws(() => identity(metadata, 'other'));
  assert.throws(() => identity(metadata, 'dev', 'postgres'));
  assert.throws(() =>
    identity({ ...metadata, deletionTimestamp: 'pending' }, 'dev'),
  );
});

test('timeout stops a child and failure output redacts secrets', async () => {
  const { run } = await import('../dist/env/process.js');

  await assert.rejects(
    run(process.execPath, ['-e', 'setInterval(()=>{},1000)'], 200),
    /timed out/,
  );
  await assert.rejects(
    run(process.execPath, [
      '-e',
      `console.error('postgres://bob:sentinel@db/pg');process.exit(1)`,
    ]),
    (e) => !e.message.includes('sentinel'),
  );
});
