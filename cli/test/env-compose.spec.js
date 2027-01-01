import test from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { definition, binding, checkOwner } from '../dist/env/compose.js';

const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));

test('compose services publish only the adapter on dynamic loopback', () => {
  for (const backend of ['postgres', 'mongodb']) {
    const doc = definition('trial', backend, 'kurrentdb-adapter:trial');

    assert.deepEqual(doc.services.adapter.ports, ['127.0.0.1::2113']);
    assert.equal(doc.services.database.ports, undefined);
    assert.equal(doc.services.adapter.environment.EVENT_STORE_BACKEND, backend);
    assert.ok(doc.services.database.healthcheck.test);
    assert.equal(doc.services.adapter.pull_policy, 'never');
    assert.ok(doc.volumes.data);
    assert.throws(() =>
      checkOwner(doc.volumes.data.labels, 'different', backend),
    );
    assert.throws(() => checkOwner({}, 'trial', backend));
    assert.throws(() =>
      checkOwner(
        doc.volumes.data.labels,
        'trial',
        backend === 'postgres' ? 'mongodb' : 'postgres',
      ),
    );
  }
});

test('reject missing, multiple and nonlocal bindings', () => {
  const local = { HostIp: '127.0.0.1', HostPort: '34001' };

  assert.equal(binding([local]), 'kurrentdb://127.0.0.1:34001?tls=false');

  for (const bindings of [
    [],
    [local, local],
    [{ ...local, HostIp: '0.0.0.0' }],
    [{ ...local, HostPort: '0' }],
  ]) {
    assert.throws(() => binding(bindings));
  }
});

test('reject ambiguous flags without talking to a runtime', () => {
  for (const flags of [
    ['--runtime', 'compose', '--runtime', 'kubernetes'],
    ['--runtime', 'compose', '--name', '../test'],
    ['--name', 'foo', '--name', 'bar'],
  ]) {
    assert.throws(
      () =>
        execFileSync(
          process.execPath,
          [cli, 'env', 'up', 'postgres', ...flags],
          { stdio: 'pipe' },
        ),
      /Invalid|Expected/,
    );
  }
});
