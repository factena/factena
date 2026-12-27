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

function verifyCleanup(errors: unknown[]): void {
  if (errors.length) {
    throw new AggregateError(errors, 'Test cleanup failed');
  }
}

describe('terminal notifier checkpoint recovery in standalone adapter', () => {
  jest.setTimeout(180_000);

  it('terminates the old subscription and resumes exact acknowledged events after restart', async () => {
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
    const port = await getFreePort();
    const internalPort = await getFreePort();
    const stream = 'terminal-checkpoint';
    const filter = streamNameFilter({ prefixes: [stream] });
    const events = [0, 1, 2].map((n) =>
      jsonEvent({ type: 'checkpoint', data: { n } }),
    );
    const clients: KurrentDBClient[] = [];
    const subscriptions: ReturnType<KurrentDBClient['subscribeToAll']>[] = [];
    let child: ReturnType<typeof spawn> | undefined;
    let closed:
      | Promise<{ code: number | null; signal: NodeJS.Signals | null }>
      | undefined;
    let output = '';

    async function start(inject: boolean) {
      output = '';
      child = spawn(
        process.execPath,
        [
          ...(inject
            ? [
                '--require',
                join(root, 'test/mongodb/notifier-failure-injection.cjs'),
              ]
            : []),
          'dist/main.js',
        ],
        {
          cwd: root,
          env: {
            ...process.env,
            EVENT_STORE_BACKEND: 'mongodb',
            MONGODB_URI: fixture.uri,
            MONGODB_DATABASE: 'terminal_checkpoint',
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
      const deadline = Date.now() + 30_000;

      while (!output.includes('Probe proxy listening')) {
        if (
          child.exitCode !== null ||
          child.signalCode !== null ||
          Date.now() > deadline
        ) {
          throw new Error(`startup failed: ${output}`);
        }

        await delay(50);
      }
    }

    async function stop() {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGTERM');
        const result = await within(closed!, 'adapter process exit', 45_000);

        expect(result).toEqual({ code: 0, signal: null });
      }
    }

    function client() {
      const instance = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;

      clients.push(instance);

      return instance;
    }

    try {
      await start(true);
      const writer = client();

      await within(
        writer.appendToStream(stream, events[0], {
          streamState: NO_STREAM,
          deadline: 20_000,
        }),
        'initial ACK',
      );
      const old = writer.subscribeToAll({ fromPosition: START, filter });

      subscriptions.push(old);
      old.on('error', () => undefined);
      const caughtUp = once(old, 'caughtUp');
      const iter = old[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const first = await within(iter.next(), 'initial event');

      expect(first.value?.event?.id).toBe(events[0].id);
      const checkpoint = first.value?.event?.position;

      if (!checkpoint) {
        throw new Error('initial event has no checkpoint');
      }

      await within(caughtUp, 'initial caughtUp');
      const terminal = iter.next().then(
        (result) => ({ kind: 'result', done: result.done }),
        (error: unknown) => ({
          kind: 'error',
          name: error instanceof Error ? error.name : typeof error,
        }),
      );

      expect(child!.kill('SIGUSR2')).toBe(true);
      const termination = await within(
        terminal,
        'SDK subscription terminal settlement',
        12_000,
      );

      expect(output).toContain('TEST_INJECT_TERMINAL_NOTIFIER_FAILURE');
      // Initial failure plus all three bounded replacement attempts.
      expect(output.match(/TEST_INJECT_NOTIFIER_FAILURE_COUNT \d+/g)).toEqual([
        'TEST_INJECT_NOTIFIER_FAILURE_COUNT 1',
        'TEST_INJECT_NOTIFIER_FAILURE_COUNT 2',
        'TEST_INJECT_NOTIFIER_FAILURE_COUNT 3',
        'TEST_INJECT_NOTIFIER_FAILURE_COUNT 4',
      ]);
      expect(termination.kind).toBe('error');
      console.info('terminal settlement', termination);

      for (let i = 1; i < events.length; i++) {
        await within(
          writer.appendToStream(stream, events[i], {
            streamState: BigInt(i - 1),
            deadline: 20_000,
          }),
          `post-checkpoint ACK ${i}`,
        );
      }

      await stop();
      await start(false);
      const resumedClient = client();
      const resumed = resumedClient.subscribeToAll({
        fromPosition: checkpoint,
        filter,
      });

      subscriptions.push(resumed);
      resumed.on('error', () => undefined);
      const iterator = resumed[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const delivered: {
        id: string;
        revision: bigint;
        position: { commit: bigint; prepare: bigint };
      }[] = [];
      let replayedCheckpoint = false;

      while (delivered.length < 2) {
        const result = await within(iterator.next(), 'resumed event');

        if (!result.value?.event?.position) {
          throw new Error('resumed event or position missing');
        }

        if (result.value.event.id === events[0].id) {
          expect(replayedCheckpoint).toBe(false);
          expect(result.value.event.position).toEqual(checkpoint);
          replayedCheckpoint = true;
        } else {
          const event = result.value.event;

          delivered.push({
            id: event.id,
            revision: BigInt(event.revision),
            position: {
              commit: BigInt(event.position.commit),
              prepare: BigInt(event.position.prepare),
            },
          });
        }
      }

      const independent = client();
      const readback: typeof delivered = [];

      await within(
        (async () => {
          for await (const { event } of independent.readStream(stream, {
            deadline: 20_000,
          })) {
            if (!event?.position) {
              throw new Error('readback event or position missing');
            }

            readback.push({
              id: event.id,
              revision: BigInt(event.revision),
              position: {
                commit: BigInt(event.position.commit),
                prepare: BigInt(event.position.prepare),
              },
            });
          }
        })(),
        'independent official readback',
        25_000,
      );
      expect(readback.map((event) => event.id)).toEqual(
        events.map((event) => event.id),
      );
      expect(readback.map((event) => event.revision)).toEqual([0n, 1n, 2n]);
      expect(checkpoint).toEqual(readback[0].position);

      if (process.env.CHECKPOINT_NEGATIVE_CONTROL === 'omit-middle') {
        delivered.shift();
      }

      expect(
        delivered.map(({ id, revision, position }) => ({
          id,
          revision,
          position,
        })),
      ).toEqual(readback.slice(1));
      await stop();
    } catch (error) {
      console.error('adapter output:', output);
      throw error;
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
        await within(closed!, 'forced child cleanup', 5000);
      }

      const cleanupErrors: unknown[] = [];

      for (const subscription of subscriptions) {
        await within(
          subscription.unsubscribe(),
          'subscription cleanup',
          5000,
        ).catch((error: unknown) => cleanupErrors.push(error));
      }

      for (const item of clients) {
        await within(item.dispose(), 'client cleanup', 5000).catch(
          (error: unknown) => cleanupErrors.push(error),
        );
      }

      await within(fixture.stop(), 'fixture cleanup', 30_000).catch(
        (error: unknown) => cleanupErrors.push(error),
      );
      verifyCleanup(cleanupErrors);
    }
  });
});
