import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { jsonEvent, NO_STREAM, START } from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';

// Only run against the fixture this script creates, never an externally configured server.
delete process.env.KURRENTDB_TEST_CONNECTION_STRING;
delete process.env.KURRENTDB_TEST_IMAGE;
const norm = (v: unknown): unknown =>
  JSON.parse(
    JSON.stringify(v, (_k, x: unknown) =>
      typeof x === 'bigint' ? x.toString() : x,
    ),
  ) as unknown;

(async () => {
  const backend = await setupKurrentDbBackend();
  const client = backend.getClient();
  const ev = (n: number) =>
    jsonEvent({ id: randomUUID(), type: 'lifecycle-probe', data: { n } });

  const op = async (label: string, f: () => Promise<unknown>) => {
    try {
      const r = await f();

      console.log(
        JSON.stringify({ label, result: 'ok', value: norm(r ?? null) }),
      );

      return r;
    } catch (e: unknown) {
      console.log(
        JSON.stringify({
          label,
          result: 'error',
          type: (e as { constructor?: { name?: unknown } })?.constructor?.name,
          message: (e as { message?: unknown })?.message,
          code: (e as { code?: unknown })?.code,
        }),
      );

      return undefined;
    }
  };

  const read = async (stream: string) => {
    const a: unknown[] = [];

    try {
      for await (const x of client.readStream(stream, {
        fromRevision: START,
        maxCount: 30,
      })) {
        a.push(
          norm({
            id: x.event?.id,
            revision: x.event?.revision,
            position: x.event?.position,
            data: x.event?.data,
          }),
        );
      }

      console.log(JSON.stringify({ label: 'read', stream, events: a }));
    } catch (e: unknown) {
      console.log(
        JSON.stringify({
          label: 'read',
          stream,
          error: (e as { constructor?: { name?: unknown } })?.constructor?.name,
          message: (e as { message?: unknown })?.message,
        }),
      );
    }
  };

  try {
    for (const mode of [
      'soft',
      'soft-recreate',
      'tombstone',
      'positions',
      'nostream',
    ] as const) {
      const s = `lifecycle-${mode}-${randomUUID()}`,
        seed = ev(0),
        a = ev(1),
        b = ev(2),
        later = ev(3);

      console.log(
        JSON.stringify({
          mode,
          stream: s,
          ids: { seed: seed.id, a: a.id, b: b.id, later: later.id },
        }),
      );

      if (mode === 'nostream') {
        await op('empty-no-stream', () =>
          client.appendToStream(s, [], { streamState: NO_STREAM }),
        );
        await read(s);
        await op('no-stream-create', () =>
          client.appendToStream(s, [a, b], { streamState: NO_STREAM }),
        );
        await op('no-stream-retry', () =>
          client.appendToStream(s, [a, b], { streamState: NO_STREAM }),
        );
        await op('no-stream-prefix', () =>
          client.appendToStream(s, [a], { streamState: NO_STREAM }),
        );
        await op('empty-exact', () =>
          client.appendToStream(s, [], { streamState: 1n }),
        );
        await read(s);
        continue;
      }

      await op('seed', () =>
        client.appendToStream(s, seed, { streamState: NO_STREAM }),
      );
      await op('first', () =>
        client.appendToStream(s, [a, b], { streamState: 0n }),
      );

      if (mode === 'soft' || mode === 'soft-recreate') {
        await op('soft-delete', () =>
          client.deleteStream(s, { expectedRevision: 2n }),
        );
      }

      if (mode === 'tombstone') {
        await op('tombstone', () =>
          client.tombstoneStream(s, { expectedRevision: 2n }),
        );
      }

      if (mode === 'soft-recreate') {
        await op('recreate', () =>
          client.appendToStream(s, later, { streamState: NO_STREAM }),
        );
      }

      if (mode === 'positions') {
        await op('later', () =>
          client.appendToStream(s, later, { streamState: 2n }),
        );
      }

      await read(s);
      await op('retry-exact', () =>
        client.appendToStream(s, [a, b], { streamState: 0n }),
      );

      if (mode === 'positions') {
        await op('retry-prefix', () =>
          client.appendToStream(s, [a], { streamState: 0n }),
        );
      }

      await read(s);
    }
  } finally {
    await backend.dispose();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
