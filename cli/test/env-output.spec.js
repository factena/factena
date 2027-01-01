import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));

function invoke(...args) {
  return spawnSync(process.execPath, [cli, 'env', ...args, '--json'], {
    encoding: 'utf8',
    timeout: 10000,
    env: { ...process.env, PATH: '', KUBECONFIG: '/dev/null' },
  });
}

test('local list is a single JSON document without shell tools', () => {
  const result = invoke('list', '--runtime', 'local');

  assert.equal(result.status, 0, result.stderr);
  assert.ok(Array.isArray(JSON.parse(result.stdout)));
});

test('environment errors are structured, no fallback to another environment', () => {
  const result = invoke('url', 'not-created-4a675f', '--runtime', 'local');

  assert.equal(result.status, 1);
  assert.match(JSON.parse(result.stdout).error, /Unknown local environment/);
});

test('addon flags fail before any changes on invalid combinations', () => {
  for (const args of [
    ['up', 'postgres', '--lab', '--monitoring'],
    ['down', 'mongodb', '--lab'],
    ['up', 'postgres', '--monitoring', '--runtime', 'local'],
    ['up', 'postgres', '--lab', '--runtime', 'compose'],
  ]) {
    const result = invoke(...args);

    assert.equal(result.status, 1);
    assert.match(JSON.parse(result.stdout).error, /addon|Kubernetes/);
  }
});
