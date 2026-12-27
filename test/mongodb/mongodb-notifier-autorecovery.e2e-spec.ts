import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import {
  AllStreamResolvedEvent,
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';

async function within<T>(
  promise: Promise<T>,
  phase: string,
  ms = 20_000,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`TIMEOUT: ${phase}`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

type Recorded = {
  id: string;
  revision: bigint;
  position: { commit: bigint; prepare: bigint };
};

function record(result: {
  event?: {
    id: string;
    revision: bigint;
    position?: { commit: bigint; prepare: bigint };
  };
}): Recorded {
  const event = result.event;

  if (!event?.position) {
    throw new Error('event or position missing');
  }

  return {
    id: event.id,
    revision: BigInt(event.revision),
    position: {
      commit: BigInt(event.position.commit),
      prepare: BigInt(event.position.prepare),
    },
  };
}

describe('standalone MongoDB notifier automatic recovery', () => {
  jest.setTimeout(180_000);

  it('keeps existing and new subscriptions exact across one terminal notifier error without restarting', async () => {
    const root = join(__dirname, '../..');
    const build = spawnSync(
      process.execPath,
      ['node_modules/@nestjs/cli/bin/nest.js', 'build'],
      { cwd: root, encoding: 'utf8', timeout: 60_000 },
    );

    if (build.status !== 0) {
      throw new Error(`Build failed: ${build.stderr}`);
    }

    const fixture = await startMongoElectionFixture();
    const clients: KurrentDBClient[] = [];
    const subscriptions: ReturnType<KurrentDBClient['subscribeToAll']>[] = [];
    let child: ReturnType<typeof spawn> | undefined;
    let closed:
      | Promise<{ code: number | null; signal: NodeJS.Signals | null }>
      | undefined;
    let output = '';
    let failed = false;
    let failure: unknown;
    const errors: unknown[] = [];

    try {
      const port = await getFreePort();
      const internalPort = await getFreePort();
      const stream = 'notifier-autorecovery';
      const events = [0, 1, 2, 3].map((n) =>
        jsonEvent({ type: 'autorecovery', data: { n } }),
      );
      const filter = streamNameFilter({ prefixes: [stream] });

      child = spawn(
        process.execPath,
        [
          '--require',
          join(root, 'test/mongodb/notifier-autorecovery-injection.cjs'),
          'dist/main.js',
        ],
        {
          cwd: root,
          env: {
            ...process.env,
            EVENT_STORE_BACKEND: 'mongodb',
            MONGODB_URI: fixture.uri,
            MONGODB_DATABASE: 'notifier_autorecovery',
            MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
            MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
            GRPC_URL: `127.0.0.1:${port}`,
            INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
          },
          stdio: ['ignore', 'pipe', 'pipe'],
        },
      );
      child.stdout!.on('data', (data: Buffer) => {
        output += data.toString();
      });
      child.stderr!.on('data', (data: Buffer) => {
        output += data.toString();
      });
      closed = new Promise((resolve, reject) => {
        child!.once('error', reject);
        child!.once('close', (code, signal) => resolve({ code, signal }));
      });

      async function waitLog(marker: string, ms = 30_000) {
        const deadline = Date.now() + ms;

        while (!output.includes(marker)) {
          if (
            child!.exitCode !== null ||
            child!.signalCode !== null ||
            Date.now() > deadline
          ) {
            throw new Error(
              `waiting for ${marker}; adapter output:\n${output}`,
            );
          }

          await delay(25);
        }
      }

      await waitLog('Probe proxy listening');
      await waitLog('TEST_NOTIFIER_ARMED');
      const pid = child.pid;

      expect(pid).toBeDefined();

      function client() {
        const value = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;

        clients.push(value);

        return value;
      }

      const writer = client();

      async function append(i: number) {
        await within(
          writer.appendToStream(stream, events[i], {
            streamState: i === 0 ? NO_STREAM : BigInt(i - 1),
            deadline: 20_000,
          }),
          `append ${i}`,
        );
      }

      await append(0);

      function subscribe() {
        const sub = client().subscribeToAll({ fromPosition: START, filter });

        subscriptions.push(sub);
        sub.on('error', () => undefined);

        return sub;
      }

      const old = subscribe();
      const caughtUp = once(old, 'caughtUp');
      const oldIterator = old[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const initial = await within(oldIterator.next(), 'old initial event');

      if (!initial.value) {
        throw new Error('old subscription ended');
      }

      const oldEvents = [record(initial.value)];

      expect(oldEvents[0].id).toBe(events[0].id);
      await within(caughtUp, 'old caught up');
      // A pending next proves that the original live subscription remains usable.
      const pendingOld = oldIterator.next();

      // Attach rejection handler immediately even if failure happens before awaiting.
      void pendingOld.catch(() => undefined);
      expect(child.kill('SIGUSR2')).toBe(true);
      await waitLog('TEST_NOTIFIER_FAILURE_ARMED');
      // A real matching change settles the owned driver next() before it fails.
      await append(1);
      await waitLog('TEST_NOTIFIER_FAILURE_INJECTED_AFTER_CHANGE');
      await waitLog('TEST_NOTIFIER_FIRST_CLOSED');
      await waitLog(
        'TEST_NOTIFIER_REOPEN_GATED index=2 firstClosed=true',
        15_000,
      );
      const fresh = subscribe();
      const freshCaughtUp = once(fresh, 'caughtUp');
      const freshIterator = fresh[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const freshFirst = await within(
        freshIterator.next(),
        'new initial event',
      );

      if (!freshFirst.value) {
        throw new Error('new subscription ended');
      }

      const freshEvents: Recorded[] = [record(freshFirst.value)];

      await within(freshCaughtUp, 'new subscription caught up while gated');
      const pendingFresh = freshIterator.next();

      void pendingFresh.catch(() => undefined);
      await append(2);
      expect(child.pid).toBe(pid);
      expect(child.exitCode).toBeNull();
      expect(child.kill('SIGUSR1')).toBe(true);
      await waitLog('TEST_RECOVERY_RELEASED');
      await append(3);

      async function collect(
        iterator: AsyncIterator<AllStreamResolvedEvent, void>,
        first: Promise<IteratorResult<AllStreamResolvedEvent, void>>,
        target: Recorded[],
        count: number,
      ) {
        let pending = first;

        while (target.length < count) {
          const item = await within(pending, 'subscription delivery', 20_000);

          if (!item.value) {
            throw new Error('subscription ended unexpectedly');
          }

          target.push(record(item.value));

          if (target.length < count) {
            pending = iterator.next();
          }
        }
      }

      await Promise.all([
        collect(oldIterator, pendingOld, oldEvents, events.length),
        collect(freshIterator, pendingFresh, freshEvents, events.length),
      ]);
      const readback: Recorded[] = [];

      await within(
        (async () => {
          for await (const item of client().readStream(stream, {
            deadline: 20_000,
          })) {
            readback.push(record(item));
          }
        })(),
        'independent SDK readback',
      );
      expect(readback.map((item) => item.id)).toEqual(
        events.map((event) => event.id),
      );
      expect(readback.map((item) => item.revision)).toEqual([0n, 1n, 2n, 3n]);
      expect(oldEvents).toEqual(readback);
      expect(freshEvents).toEqual(readback);
      // Observe a quiet interval for extra deliveries, including delayed duplicates.
      const extraOld = oldIterator.next();
      const extraFresh = freshIterator.next();
      const extras = Promise.race([
        extraOld.then(() => 'old'),
        extraFresh.then(() => 'fresh'),
        delay(500).then(() => 'quiet'),
      ]);

      expect(await within(extras, 'duplicate observation')).toBe('quiet');
      expect(
        output.match(/TEST_NOTIFIER_FAILURE_INJECTED_AFTER_CHANGE/g),
      ).toHaveLength(1);
      expect(output.match(/TEST_NOTIFIER_FIRST_CLOSED/g)).toHaveLength(1);
      expect(output.match(/TEST_NOTIFIER_REOPEN_GATED/g)).toHaveLength(1);
      expect(child.pid).toBe(pid);
      expect(child.exitCode).toBeNull();
      child.kill('SIGTERM');
      expect(await within(closed, 'adapter shutdown', 45_000)).toEqual({
        code: 0,
        signal: null,
      });
    } catch (error) {
      console.error('adapter output:', output);
      failed = true;
      failure = error;
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) {
        try {
          child.kill('SIGKILL');
          await within(closed!, 'forced child cleanup', 5000);
        } catch (error) {
          errors.push(error);
        }
      }

      for (const sub of subscriptions) {
        await within(
          Promise.resolve().then(() => sub.unsubscribe()),
          'unsubscribe',
          5000,
        ).catch((error: unknown) => errors.push(error));
      }

      for (const item of clients) {
        await within(
          Promise.resolve().then(() => item.dispose()),
          'dispose client',
          5000,
        ).catch((error: unknown) => errors.push(error));
      }

      await within(
        Promise.resolve().then(() => fixture.stop()),
        'fixture cleanup',
        30_000,
      ).catch((error: unknown) => errors.push(error));
    }

    if (failed && errors.length) {
      throw new AggregateError([failure, ...errors], 'Test and cleanup failed');
    }

    if (failed) {
      throw failure;
    }

    if (errors.length) {
      throw new AggregateError(errors, 'Test cleanup failed');
    }
  });
});
