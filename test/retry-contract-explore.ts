import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { strict as assert } from 'node:assert';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';
import { jsonEvent, NO_STREAM, START } from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';

(async () => {
  const backend =
    process.env.RETRY_BACKEND === 'mongo'
      ? await setupMongoDBBackend()
      : await setupKurrentDbBackend();
  const client = backend.getClient();
  const event = (id: string = randomUUID(), n = 0) =>
    jsonEvent({ id, type: 'probe', data: { n } });

  try {
    for (const scenario of [
      'exact',
      'prefix',
      'extension',
      'second-changed-id',
      'first-changed-id',
      'changed-content',
      'later-write',
      'wrong-offset',
      'duplicate-id-batch',
    ] as const) {
      const stream = `retry-contract-${scenario}-${randomUUID()}`;
      const seed = event(),
        a = event(undefined, 1),
        b = event(undefined, 2),
        c = event(undefined, 3);

      await client.appendToStream(stream, seed, { streamState: NO_STREAM });
      const original = await client.appendToStream(stream, [a, b], {
        streamState: 0n,
      });
      const positions = new Map<string, unknown>();

      for await (const item of client.readStream(stream, {
        fromRevision: START,
        maxCount: 20,
      })) {
        positions.set(item.event!.id, item.event!.position);
      }

      if (scenario === 'later-write') {
        await client.appendToStream(stream, c, { streamState: 2n });
      }

      const selectRetry = (): (typeof a)[] => {
        let retry: (typeof a)[] = [a, b];

        if (scenario === 'prefix') {
          retry = [a];
        }

        if (scenario === 'extension') {
          retry = [a, b, c];
        }

        if (scenario === 'second-changed-id') {
          retry = [a, c];
        }

        if (scenario === 'first-changed-id') {
          retry = [c, b];
        }

        if (scenario === 'changed-content') {
          retry = [event(a.id, 100), event(b.id, 200)];
        }

        if (scenario === 'duplicate-id-batch') {
          retry = [a, a];
        }

        return retry;
      };

      const retry = selectRetry();

      let outcome: unknown;

      try {
        const r = await client.appendToStream(stream, retry, {
          streamState: scenario === 'wrong-offset' ? 1n : 0n,
        });

        assert.ok(r.position);
        assert.deepEqual(
          r.position,
          scenario === 'prefix' ? positions.get(a.id) : original.position,
        );
        outcome = {
          status: 'success',
          revision: String(r.nextExpectedRevision),
        };
      } catch (e: unknown) {
        outcome = {
          status: 'error',
          constructor: (e as { constructor?: { name?: unknown } })?.constructor
            ?.name,
          name: (e as { name?: unknown })?.name,
        };
      }

      const read: unknown[] = [];

      for await (const item of client.readStream(stream, {
        fromRevision: START,
        maxCount: 20,
      })) {
        read.push({
          id: item.event!.id,
          revision: String(item.event!.revision),
          data: item.event!.data,
        });
      }

      console.log(
        'CASE',
        JSON.stringify({
          scenario,
          ids: { seed: seed.id, a: a.id, b: b.id, c: c.id },
          outcome,
          read,
        }),
      );
      const expectedEvents =
        scenario === 'later-write' ? [seed, a, b, c] : [seed, a, b];

      assert.deepEqual(
        read,
        expectedEvents.map((e, i) => ({
          id: e.id,
          revision: String(i),
          data: e.data,
        })),
      );

      if (
        ['exact', 'prefix', 'changed-content', 'later-write'].includes(scenario)
      ) {
        assert.deepEqual(
          outcome,
          { status: 'success', revision: scenario === 'prefix' ? '1' : '2' },
          scenario,
        );
      } else {
        assert.deepEqual(
          outcome,
          {
            status: 'error',
            constructor: 'WrongExpectedVersionError',
            name: 'Error',
          },
          scenario,
        );
      }
    }
  } finally {
    await backend.dispose();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
