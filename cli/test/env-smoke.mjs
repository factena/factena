// Opt-in: use only with a fresh, disposable kcli environment.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
} from '@kurrent/kurrentdb-client';

const [, , name, existing] = process.argv;
const url = execFileSync(
  process.execPath,
  [
    fileURLToPath(new URL('../dist/index.js', import.meta.url)),
    'env',
    'url',
    name,
  ],
  { encoding: 'utf8', timeout: 30000 },
).trim();
const endpoint = new URL(url);

if (['compose', 'local'].includes(process.env.KCLI_SMOKE_RUNTIME)) {
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.ok(endpoint.port);
  assert.equal(endpoint.searchParams.get('tls'), 'false');
} else {
  assert.equal(endpoint.hostname, `${name}.adapter.localhost`);
  assert.equal(endpoint.searchParams.get('tls'), 'true');
  assert.ok(endpoint.searchParams.get('tlsCaFile'));
}

const client = KurrentDBClient.connectionString(url);
const id = existing ?? randomUUID();
const stream = `kcli-smoke-${id}`;
const deadline = setTimeout(() => {
  throw new Error('SDK smoke timeout');
}, 30000);

try {
  if (!existing) {
    await client.appendToStream(
      stream,
      jsonEvent({ id, type: 'EnvironmentStarted', data: { name } }),
      { streamState: NO_STREAM },
    );
  }

  const ids = [];

  for await (const { event } of client.readStream(stream, {
    fromRevision: START,
    maxCount: 1,
  })) {
    ids.push(event?.id);
  }

  assert.deepEqual(ids, [id]);
  const subscription = client.subscribeToStream(stream, {
    fromRevision: START,
  });

  try {
    const iterator = subscription[Symbol.asyncIterator]();
    const first = await iterator.next();

    assert.ok(!first.done);
    assert.equal(first.value.event?.id, id);

    if (!existing) {
      const live = randomUUID();

      await client.appendToStream(
        stream,
        jsonEvent({ id: live, type: 'EnvironmentLive', data: { name } }),
        { streamState: 0n },
      );
      const next = await iterator.next();

      assert.ok(!next.done);
      assert.equal(next.value.event?.id, live);
    }
  } finally {
    await subscription.unsubscribe();
  }

  console.log(id);
} finally {
  await client.dispose();
  clearTimeout(deadline);
}
