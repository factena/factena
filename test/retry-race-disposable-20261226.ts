import 'reflect-metadata';
import { strict as assert } from 'node:assert';
import { randomUUID } from 'node:crypto';
import { Worker } from 'node:worker_threads';
import { join } from 'node:path';
import { jsonEvent, NO_STREAM, START } from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';

(async () => {
  delete process.env.KURRENTDB_TEST_CONNECTION_STRING;
  delete process.env.KURRENTDB_TEST_IMAGE;
  const name = process.env.RACE_BACKEND === 'mongo' ? 'mongo' : 'reference';
  const backend = await (name === 'mongo'
    ? setupMongoDBBackend()
    : setupKurrentDbBackend());
  const client = backend.getClient();
  const workers: Record<string, Worker> = {};

  for (const label of ['original', 'retry']) {
    workers[label] = new Worker(
      join(__dirname, 'retry-race-worker-20261226.cjs'),
      { workerData: { address: backend.getGrpcAddress(), label } },
    );
  }

  const message = (w: Worker): Promise<{ result: string }> =>
    new Promise((resolve, reject) => {
      const onMessage = (value: { result: string }) => {
        w.off('error', onError);
        resolve(value);
      };

      const onError = (error: Error) => {
        w.off('message', onMessage);
        reject(error);
      };

      w.once('message', onMessage);
      w.once('error', onError);
    });

  await Promise.all(Object.values(workers).map(message));
  const counts: Record<string, number> = {};

  const bump = (key: string) => {
    counts[key] = (counts[key] || 0) + 1;
  };

  try {
    for (const kind of ['same-id', 'different-id'] as const) {
      for (let i = 0; i < 30; i++) {
        const stream = `disposable-race-${name}-${kind}-${randomUUID()}`;
        const mk = (id: string, label: string, n: number) =>
          jsonEvent({ id, type: 'race', data: { label, n } });
        const seed = mk(randomUUID(), 'seed', 0);
        const ids = [randomUUID(), randomUUID()];
        const other = kind === 'same-id' ? ids : [randomUUID(), randomUUID()];
        const orig = ids.map((id, n) => mk(id, 'original', n));
        const retry = other.map((id, n) => mk(id, 'retry', n));

        await client.appendToStream(stream, seed, { streamState: NO_STREAM });
        const completion: string[] = [];

        const append = async (label: string, eventIds: string[]) => {
          const response = message(workers[label]);

          workers[label].postMessage({ stream, ids: eventIds });
          const result = await response;

          completion.push(label);

          return result.result;
        };

        const order = i % 2 ? ['retry', 'original'] : ['original', 'retry'];
        const p: Record<string, Promise<string>> = {};

        for (const label of order) {
          p[label] = append(label, label === 'original' ? ids : other);
        }

        const [o, r] = await Promise.all([p.original, p.retry]);

        assert.deepEqual(
          [o, r].sort(),
          kind === 'same-id'
            ? ['ok:2', 'ok:2']
            : ['WrongExpectedVersionError', 'ok:2'],
          `race outcomes ${kind} round ${i}`,
        );
        const actual: { id: string; revision: string; data: unknown }[] = [];

        for await (const item of client.readStream(stream, {
          fromRevision: START,
          maxCount: 10,
        })) {
          actual.push({
            id: item.event!.id,
            revision: String(item.event!.revision),
            data: item.event!.data,
          });
        }

        assert.equal(
          actual.length,
          3,
          JSON.stringify({ kind, i, o, r, actual }),
        );
        const winner = (actual[1].data as { label: unknown }).label;

        assert.ok(winner === 'original' || winner === 'retry');
        const expected = winner === 'original' ? orig : retry;

        assert.deepEqual(
          actual,
          [seed, ...expected].map((e, n) => ({
            id: e.id,
            revision: String(n),
            data: e.data,
          })),
        );
        const key = `${kind} order=${order[0]} winner=${winner} original=${o} retry=${r} completionFirst=${completion[0]}`;

        bump(key);
        console.log('ROUND', JSON.stringify({ i, key }));
      }
    }

    console.log(
      'RACE_RESULTS',
      JSON.stringify({ backend: name, roundsPerKind: 30, counts }),
    );
  } finally {
    await Promise.all(Object.values(workers).map((w) => w.terminate()));
    await backend.dispose();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
