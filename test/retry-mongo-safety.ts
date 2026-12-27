import 'reflect-metadata';
import { strict as assert } from 'node:assert';
import { randomUUID } from 'node:crypto';
import {
  jsonEvent,
  NO_STREAM,
  START,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { setupMongoDBBackend } from './mongodb/mongodb-backend';

(async () => {
  const backend = await setupMongoDBBackend();
  const client = backend.getClient();

  try {
    for (const mode of ['retention', 'soft-recreate', 'tombstone'] as const) {
      const stream = `retry-safety-${mode}-${randomUUID()}`;
      const event = () =>
        jsonEvent({ id: randomUUID(), type: 'safety', data: {} });
      const seed = event(),
        a = event(),
        b = event(),
        later = event();

      await client.appendToStream(stream, seed, { streamState: NO_STREAM });
      await client.appendToStream(stream, [a, b], { streamState: 0n });

      if (mode === 'retention') {
        await client.setStreamMetadata(stream, { maxCount: 2 });
      }

      if (mode === 'soft-recreate') {
        await client.deleteStream(stream);
        await client.appendToStream(stream, later, { streamState: NO_STREAM });
      }

      if (mode === 'tombstone') {
        await client.tombstoneStream(stream);
      }

      let error: unknown;

      try {
        await client.appendToStream(stream, [a, b], { streamState: 0n });
      } catch (e) {
        error = e;
      }

      if (mode === 'tombstone') {
        assert.equal((error as Error)?.constructor.name, 'StreamDeletedError');
      } else {
        assert.ok(
          error instanceof WrongExpectedVersionError,
          `${mode}: ${String(error)}`,
        );
      }

      if (mode !== 'tombstone') {
        const ids: string[] = [];

        for await (const item of client.readStream(stream, {
          fromRevision: START,
          maxCount: 10,
        })) {
          ids.push(item.event!.id);
        }

        assert.deepEqual(ids, mode === 'retention' ? [a.id, b.id] : [later.id]);
      }

      console.log(`PASS ${mode}`);
    }
  } finally {
    await backend.dispose();
  }
})().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
