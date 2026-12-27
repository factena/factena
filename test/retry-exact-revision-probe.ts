import 'reflect-metadata';
import { strict as assert } from 'node:assert';
import { randomUUID } from 'node:crypto';
import { jsonEvent, NO_STREAM, START } from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';

async function run(label: string, setup: typeof setupKurrentDbBackend) {
  const backend = await setup();
  const client = backend.getClient();

  try {
    for (const mode of ['after-commit', 'no-write'] as const) {
      const stream = `retry-probe-${label}-${mode}-${randomUUID()}`;
      const seedId = randomUUID(),
        id = randomUUID(),
        rivalId = randomUUID();
      const seed = jsonEvent({ id: seedId, type: 'probe', data: { n: 0 } });
      const event = jsonEvent({ id, type: 'probe', data: { n: 1 } });
      const rival = jsonEvent({ id: rivalId, type: 'probe', data: { n: 2 } });
      const create = await client.appendToStream(stream, seed, {
        streamState: NO_STREAM,
      });

      assert.equal(create.nextExpectedRevision, 0n);

      async function append(ev: typeof event) {
        try {
          const r = await client.appendToStream(stream, ev, {
            streamState: 0n,
          });

          return {
            status: 'success',
            revision: String(r.nextExpectedRevision),
          };
        } catch (e: unknown) {
          return {
            status: 'error',
            constructor: (e as { constructor?: { name?: unknown } })
              ?.constructor?.name,
            name: (e as { name?: unknown })?.name,
            code: (e as { code?: unknown })?.code,
          };
        }
      }

      const first =
        mode === 'after-commit' ? await append(event) : { status: 'not-sent' };
      const before: { id: string; revision: string }[] = [];

      for await (const item of client.readStream(stream, {
        fromRevision: START,
        maxCount: 20,
      })) {
        before.push({
          id: item.event!.id,
          revision: String(item.event!.revision),
        });
      }

      const retry = await append(event);
      const differentId = await append(rival);
      const after: { id: string; revision: string }[] = [];

      for await (const item of client.readStream(stream, {
        fromRevision: START,
        maxCount: 20,
      })) {
        after.push({
          id: item.event!.id,
          revision: String(item.event!.revision),
        });
      }

      assert.deepEqual(
        before,
        mode === 'after-commit'
          ? [
              { id: seedId, revision: '0' },
              { id, revision: '1' },
            ]
          : [{ id: seedId, revision: '0' }],
      );
      assert.deepEqual(after, [
        { id: seedId, revision: '0' },
        { id, revision: '1' },
      ]);

      if (mode === 'after-commit') {
        assert.deepEqual(first, { status: 'success', revision: '1' });
      }

      if (mode === 'after-commit' && label === 'mongodb') {
        assert.deepEqual(retry, {
          status: 'error',
          constructor: 'WrongExpectedVersionError',
          name: 'Error',
          code: undefined,
        });
      } else {
        assert.deepEqual(retry, { status: 'success', revision: '1' });
      }

      assert.deepEqual(differentId, {
        status: 'error',
        constructor: 'WrongExpectedVersionError',
        name: 'Error',
        code: undefined,
      });
      console.log(
        'PROBE',
        JSON.stringify({
          label,
          mode,
          stream,
          seedId,
          id,
          first,
          before,
          retry,
          differentId,
          after,
        }),
      );
    }
  } finally {
    await backend.dispose();
  }
}

(async () => {
  await run('reference', setupKurrentDbBackend);
  await run('mongodb', setupMongoDBBackend);
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
