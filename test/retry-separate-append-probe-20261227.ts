import 'reflect-metadata';
import { strict as assert } from 'node:assert';
import { randomUUID } from 'node:crypto';
import { jsonEvent, NO_STREAM, START } from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';

delete process.env.KURRENTDB_TEST_CONNECTION_STRING;
delete process.env.KURRENTDB_TEST_IMAGE;
const pos = (p: { commit: bigint; prepare: bigint } | undefined) =>
  p && { commit: String(p.commit), prepare: String(p.prepare) };

async function run(label: string, setup: typeof setupKurrentDbBackend) {
  const backend = await setup();
  const client = backend.getClient();

  try {
    for (const scenario of ['separate', 'prefix'] as const) {
      const stream = `retry-boundaries-${label}-${scenario}-${randomUUID()}`;
      const event = (n: number) =>
        jsonEvent({ id: randomUUID(), type: 'boundary-probe', data: { n } });
      const seed = event(0),
        a = event(1),
        b = event(2);

      await client.appendToStream(stream, seed, { streamState: NO_STREAM });
      const originalA = await client.appendToStream(
        stream,
        scenario === 'separate' ? a : [a, b],
        { streamState: 0n },
      );
      const originalB =
        scenario === 'separate'
          ? await client.appendToStream(stream, b, { streamState: 1n })
          : originalA;

      async function read() {
        const events: {
          id: string;
          type: string;
          data: unknown;
          revision: string;
          position: ReturnType<typeof pos>;
        }[] = [];

        for await (const item of client.readStream(stream, {
          fromRevision: START,
          maxCount: 20,
        })) {
          const e = item.event!;

          events.push({
            id: e.id,
            type: e.type,
            data: e.data,
            revision: String(e.revision),
            position: pos(e.position),
          });
        }

        return events;
      }

      const before = await read();

      assert.deepEqual(
        before.map(({ id, type, data, revision }) => ({
          id,
          type,
          data,
          revision,
        })),
        [seed, a, b].map((e, i) => ({
          id: e.id,
          type: e.type,
          data: e.data,
          revision: String(i),
        })),
      );
      let outcome:
        | {
            status: 'success';
            revision: string;
            position: ReturnType<typeof pos>;
          }
        | {
            status: 'error';
            constructor?: string;
            name?: string;
            code?: unknown;
          };

      try {
        const r = await client.appendToStream(
          stream,
          scenario === 'separate' ? [a, b] : [a],
          { streamState: 0n },
        );

        outcome = {
          status: 'success',
          revision: String(r.nextExpectedRevision),
          position: pos(r.position),
        };
      } catch (e: unknown) {
        outcome = {
          status: 'error',
          constructor: e instanceof Error ? e.constructor.name : undefined,
          name: e instanceof Error ? e.name : undefined,
          code:
            typeof e === 'object' && e !== null && 'code' in e
              ? e.code
              : undefined,
        };
      }

      const after = await read();

      assert.deepEqual(after, before, 'retry changed stored events');

      if (outcome.status === 'success') {
        const end = scenario === 'separate' ? 2 : 1;

        assert.equal(outcome.revision, String(end));
        assert.deepEqual(outcome.position, before[end].position);
      }

      console.log(
        'RESULT ' +
          JSON.stringify({
            label,
            scenario,
            stream,
            originalA: {
              revision: String(originalA.nextExpectedRevision),
              position: pos(originalA.position),
            },
            originalB: {
              revision: String(originalB.nextExpectedRevision),
              position: pos(originalB.position),
            },
            outcome,
            before,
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
