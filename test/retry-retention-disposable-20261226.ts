import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { strict as assert } from 'node:assert';
import {
  jsonEvent,
  NO_STREAM,
  START,
  FORWARDS,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { setupKurrentDbBackend } from './contracts/kurrentdb-backend';
delete process.env.KURRENTDB_TEST_CONNECTION_STRING;
delete process.env.KURRENTDB_TEST_IMAGE;
type Normalized<T> = T extends bigint
  ? string
  : T extends object
    ? { [K in keyof T]: Normalized<T[K]> }
    : T;
const norm = <T>(x: T): Normalized<T> =>
  JSON.parse(
    JSON.stringify(x, (_k, v: unknown) =>
      typeof v === 'bigint' ? v.toString() : v,
    ),
  ) as Normalized<T>;

(async () => {
  const backend = await setupKurrentDbBackend();
  let c = backend.getClient();
  const ev = (n: number) =>
    jsonEvent({ id: randomUUID(), type: 'retry-retention-probe', data: { n } });

  const read = async (s: string, all = false) => {
    const it = all
      ? c.readAll({
          fromPosition: START,
          direction: FORWARDS,
          maxCount: 500,
          filter: streamNameFilter({ prefixes: [s] }),
        })
      : c.readStream(s, { fromRevision: START, maxCount: 20 });
    const a: {
      id: string;
      revision: string;
      position: unknown;
      data: unknown;
    }[] = [];

    for await (const x of it) {
      if (x.event && x.event.streamId === s) {
        a.push(
          norm({
            id: x.event.id,
            revision: x.event.revision,
            position: x.event.position,
            data: x.event.data,
          }),
        );
      }
    }

    return a;
  };

  try {
    const cases: {
      name: string;
      s: string;
      seed: ReturnType<typeof ev>;
      a: ReturnType<typeof ev>;
      b: ReturnType<typeof ev>;
      later: ReturnType<typeof ev>;
      r0: Normalized<Awaited<ReturnType<typeof c.appendToStream>>>;
      r1: Normalized<Awaited<ReturnType<typeof c.appendToStream>>>;
    }[] = [];

    for (const name of [
      'hidden-all',
      'hidden-cold',
      'hidden-prefix',
      'visible',
      'position-prefix',
      'position-later',
    ]) {
      const s = `ret-${name}-${randomUUID()}`,
        seed = ev(0),
        a = ev(1),
        b = ev(2),
        later = ev(3);
      const r0 = await c.appendToStream(s, seed, { streamState: NO_STREAM });
      const r1 = await c.appendToStream(s, [a, b], { streamState: 0n });

      if (name === 'position-later') {
        await c.appendToStream(s, later, { streamState: 2n });
      }

      if (name.startsWith('hidden') || name === 'visible') {
        await c.setStreamMetadata(s, {
          maxCount: ['hidden-all', 'hidden-cold'].includes(name) ? 1 : 2,
        });
      }

      cases.push({ name, s, seed, a, b, later, r0: norm(r0), r1: norm(r1) });
    }

    async function attempt(t: (typeof cases)[number], phase: string) {
      const before = await read(t.s),
        all = await read(t.s, true);
      let result: {
        ok?: Normalized<Awaited<ReturnType<typeof c.appendToStream>>>;
        error?: string;
        message?: string;
      };

      try {
        result = {
          ok: norm(
            await c.appendToStream(
              t.s,
              t.name === 'position-prefix' ? [t.a] : [t.a, t.b],
              { streamState: 0n },
            ),
          ),
        };
      } catch (e: unknown) {
        const error = e as Error;

        result = { error: error.constructor.name, message: error.message };
      }

      const after = await read(t.s),
        allAfter = await read(t.s, true);

      assert.deepEqual(after, before);
      assert.deepEqual(allAfter, all);
      const expectError =
        phase === 'after-restart' &&
        ['hidden-all', 'hidden-cold'].includes(t.name);

      if (expectError) {
        assert.equal(result.error, 'WrongExpectedVersionError');
      } else {
        assert.equal(result.ok?.success, true);
        assert.equal(
          result.ok?.nextExpectedRevision,
          t.name === 'position-prefix' ? '1' : '2',
        );
        const expectedPosition =
          t.name === 'position-prefix'
            ? before.find((x) => x.id === t.a.id)?.position
            : t.r1.position;

        assert.deepEqual(result.ok?.position, expectedPosition);
      }

      if (
        phase !== 'before-scavenge' &&
        ['hidden-all', 'hidden-cold'].includes(t.name)
      ) {
        assert.deepEqual(
          all.map((x) => x.id),
          [t.b.id],
        );
      }

      console.log(
        JSON.stringify({
          name: t.name,
          phase,
          first: t.r1,
          before,
          all,
          result,
        }),
      );
    }

    for (const t of cases) {
      if (t.name !== 'hidden-cold') {
        await attempt(t, 'before-scavenge');
      }
    }

    console.log('SCAVENGE', JSON.stringify(await backend.startScavenge()));
    const deadline = Date.now() + 20000;
    let removed = false;

    while (Date.now() < deadline) {
      const t = cases[0];
      const all = await read(t.s, true);

      if (!all.some((x) => x.id === t.a.id)) {
        removed = true;
        break;
      }

      await new Promise((r) => setTimeout(r, 200));
    }

    console.log('SCAVENGE_REMOVAL_VERIFIED', removed);

    for (const t of cases) {
      await attempt(t, 'after-scavenge');
    }

    await backend.restart();
    c = backend.getClient();

    for (const t of cases) {
      await attempt(t, 'after-restart');
    }

    if (!removed) {
      throw new Error(
        'scavenge removal not observed; post-scavenge results are not proof of physical removal',
      );
    }
  } finally {
    await backend.dispose();
  }
})().catch((e) => {
  console.error(e);
  process.exitCode = 1;
});
