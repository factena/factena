import assert from 'node:assert/strict';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { KurrentDBClient, jsonEvent, NO_STREAM, START, WrongExpectedVersionError } from '@kurrent/kurrentdb-client';
import { execFileSync, spawn, spawnSync } from 'node:child_process';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { runProgram } from '../dist/commands/program.js';

const cli = fileURLToPath(new URL('../dist/index.js', import.meta.url));
const name = process.env.KCLI_TEST_K3D_ENV;
const target = ['--env', name, '--runtime', 'kubernetes'];
const env = { ...process.env, KDB_CONNECTION: 'kurrentdb://user:***@127.0.0.1:1?tls=false' };

function run(...args) {
  return JSON.parse(execFileSync(process.execPath, [cli, 'test', ...args, '--json'], {
    env, encoding: 'utf8', timeout: 30000,
  }));
}

test('rejects ambiguous targets before opening a client or proxy', async () => {
  for (const args of [
    ['test', 'append', '--runtime', 'local'],
    ['test', 'read', '--env', 'one', '--env', 'two'],
    ['trace', '--env', 'one', '--upstream-port', '2113'],
    ['trace', '--env', 'one', '--proxy-host', '0.0.0.0'],
  ]) {
    await assert.rejects(runProgram(args), /requires --env|Duplicate|cannot combine|loopback/i);
  }
});

test('named k3d SDK probes ignore configured endpoint and emit only JSON', { skip: !name }, () => {
  assert.equal(run('--env', name).ok, true);
  assert.equal(run('append', ...target).appended, 1);
  assert.equal(run('read', ...target).read, 2);
  assert.equal(run('subscribe', ...target).delivered, 3);
});

test('k3d trace routes loopback SDK calls and preserves gRPC trailers', { skip: !name, timeout: 45000 }, async () => {
  const child = spawn(process.execPath, [cli, 'trace', ...target, '--proxy-port', '0', '--json'], {
    env: { ...env, TRACE_UPSTREAM_PORT: '1' },
  });
  const closed = once(child, 'close');
  let logs = '';

  child.stderr.on('data', chunk => { logs += chunk; });
  child.stdout.on('data', chunk => { logs += chunk; });
  const stream = `kcli-trace-${randomUUID()}`;
  const secret = randomUUID();

  try {
    await Promise.race([once(child.stdout, 'data'), closed, new Promise((_, reject) => {
      setTimeout(() => reject(new Error('Trace startup timed out')), 20000).unref();
    })]);
    const port = logs.match(/listening on port ([1-9]\d*)/)?.[1];

    assert.ok(port, logs);
    const client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;

    try {
      const event = jsonEvent({ type: 'trace-test', data: { secret } });

      await client.appendToStream(stream, [event], { streamState: NO_STREAM });
      const events = await Array.fromAsync(client.readStream(stream, { fromRevision: START, maxCount: 1 }));

      assert.equal(events[0]?.event?.data.secret, secret);
      const subscription = client.subscribeToStream(stream, { fromRevision: START });

      try {
        const first = await subscription[Symbol.asyncIterator]().next();

        assert.equal(first.value?.event?.data.secret, secret);
      } finally {
        await subscription.unsubscribe();
      }

      await assert.rejects(client.appendToStream(stream, [jsonEvent({ type: 'conflict', data: {} })], {
        streamState: NO_STREAM,
      }), { constructor: WrongExpectedVersionError });
    } finally {
      await client.dispose();
    }
  } finally {
    child.kill('SIGTERM');
    const timer = setTimeout(() => child.kill('SIGKILL'), 3000);
    const [code] = await closed;

    clearTimeout(timer);
    assert.equal(code, 0, logs);
  }

  for (const line of logs.trim().split('\n')) {
    assert.equal(typeof JSON.parse(line).message, 'string');
  }

  assert.match(logs, /HTTP\/2 .*Read/);
  assert.ok(!logs.includes(secret) && !logs.includes(stream));
  assert.doesNotMatch(logs, /hidden|tlsCaFile|kurrentdb:\/\//);
});

test('invalid runtime never falls back to configured endpoint or leaks credentials', () => {
  for (const command of ['test', 'trace']) {
    const result = spawnSync(process.execPath, [cli, command, '--env', 'one', '--runtime', 'invalid', '--json'], {
      env, encoding: 'utf8', timeout: 5000,
    });

    assert.equal(result.status, 1);
    assert.match(JSON.parse(result.stdout).error, /runtime/i);
    assert.doesNotMatch(result.stdout + result.stderr, /hidden|kurrentdb:\/\//);
  }
});
