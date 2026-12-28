import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  AllStreamResolvedEvent,
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { MongoClient } from 'mongodb';
import { once } from 'node:events';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';
import { reconcileElectionAppend } from './election-append-reconciliation';

async function bounded<T>(
  p: Promise<T>,
  label: string,
  ms = 30000,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout>;

  try {
    return await Promise.race([
      p,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer!);
  }
}

describe('live $all during an election write', () => {
  jest.setTimeout(180000);

  it('preserves and delivers the acknowledged sequence', async () => {
    const previous = { ...process.env };
    const rs = await startMongoElectionFixture();
    let app: INestMicroservice | undefined;
    let client: KurrentDBClient | undefined;
    let sub: ReturnType<KurrentDBClient['subscribeToAll']> | undefined;
    const paused = new Set<number>();

    let release = () => {};

    let restoreSpy = () => {};

    let testFailed = false;
    let testError: unknown;
    const cleanupErrors: unknown[] = [];

    try {
      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: rs.uri,
        MONGODB_DATABASE: 'live_election_write',
        MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
        MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
      });
      const module = await Test.createTestingModule({
        imports: [AppModule],
      }).compile();
      const backend = module.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
      const port = await getFreePort();

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          package: [
            'event_store.client.streams',
            'event_store.client.server_features',
          ],
          protoPath: [
            join(__dirname, '../../proto/Grpc/streams.proto'),
            join(__dirname, '../../proto/Grpc/serverfeatures.proto'),
          ],
          loader: { includeDirs: [join(__dirname, '../../proto/Grpc')] },
          url: `127.0.0.1:${port}`,
        },
      });
      await app.listen();
      client = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
      const events = [0, 1, 2].map((n) =>
        jsonEvent({ type: 'live-election', data: { n } }),
      );

      await client.appendToStream('live-election', events[0], {
        streamState: NO_STREAM,
        deadline: 20000,
      });
      sub = client.subscribeToAll({
        fromPosition: START,
        filter: streamNameFilter({ prefixes: ['live-election'] }),
      });
      const errors: unknown[] = [];

      sub.on('error', (e) => errors.push(e));
      const caughtUp = once(sub, 'caughtUp');
      const iterator = sub[Symbol.asyncIterator]() as AsyncIterator<
        AllStreamResolvedEvent,
        void
      >;
      const first = await bounded(iterator.next(), 'seed');

      expect(first.value?.event?.id).toBe(events[0].id);
      await bounded(caughtUp, 'caught up');
      const old = await rs.primary();
      let entered!: () => void;
      const entry = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const original = backend.append.bind(backend) as typeof backend.append;
      let settled!: () => void;
      const backendSettled = new Promise<void>((resolve) => {
        settled = resolve;
      });
      const spy = jest
        .spyOn(backend, 'append')
        .mockImplementation(async (...args) => {
          entered();
          await gate;

          try {
            return await original(...args);
          } finally {
            settled();
          }
        });

      restoreSpy = () => spy.mockRestore();
      const secondary = [0, 1, 2].find((index) => index !== old)!;
      const survivor = [0, 1, 2].find(
        (index) => index !== old && index !== secondary,
      )!;

      // With the secondary and old primary frozen, the survivor cannot win
      // the two votes required by this three-member replica set.
      paused.add(secondary);
      await rs.pause(secondary);
      paused.add(old);
      await rs.pause(old);
      const pending = client
        .appendToStream('live-election', events[1], {
          streamState: 0n,
          deadline: 90000,
        })
        .then(
          (result) => ({ ok: true as const, result }),
          (error: unknown) => ({ ok: false as const, error }),
        );

      await bounded(entry, 'adapter append entered');
      // Only the survivor is reachable; the other two cannot vote or serve.
      const addresses = rs.uri
        .slice('mongodb://'.length)
        .split('/')[0]
        .split(',');
      const probe = new MongoClient(
        `mongodb://${addresses[survivor]}/?directConnection=true&serverSelectionTimeoutMS=2000`,
      );

      try {
        const hello = await probe.db('admin').command({ hello: 1 });

        expect(hello.isWritablePrimary).toBe(false);
      } finally {
        await probe.close();
      }

      await rs.unpause(secondary);
      paused.delete(secondary);
      release();
      expect(await rs.primary(old)).not.toBe(old);
      const outcome = await bounded(pending, 'election append outcome', 95000);

      spy.mockRestore();
      await rs.unpause(old);
      paused.delete(old);
      // Do not retry while the original adapter call is still executing.
      await bounded(backendSettled, 'original backend settlement', 60000);
      let retries = 0;

      const reader = async () => {
        const found: { id: string; revision: bigint }[] = [];

        for await (const { event } of client!.readStream('live-election')) {
          if (event) {
            found.push({ id: event.id, revision: BigInt(event.revision) });
          }
        }

        return found;
      };

      await bounded(
        reconcileElectionAppend({
          outcome: Promise.resolve(
            outcome.ok
              ? { acknowledged: true }
              : { acknowledged: false, error: outcome.error },
          ),
          waitForPrimary: () => rs.primary(),
          read: reader,
          retry: () => {
            retries++;

            return client!.appendToStream('live-election', events[1], {
              streamState: 0n,
              deadline: 30000,
            });
          },
          expectedPrefix: [{ id: events[0].id, revision: 0n }],
          target: { id: events[1].id, revision: 1n },
        }),
        'reconciliation',
        60000,
      );
      console.info(
        `Election outcome=${outcome.ok ? 'ACK' : (outcome.error as Error).constructor.name}; conditional retries=${retries}`,
      );
      await client.appendToStream('live-election', events[2], {
        streamState: 1n,
        deadline: 30000,
      });
      const delivered = [first.value!.event!];

      for (let i = 0; i < 2; i++) {
        delivered.push(
          (await bounded(iterator.next(), 'live event', 45000)).value!.event!,
        );
      }

      const expected = events.map((e, i) => ({
        id: e.id,
        revision: BigInt(i),
      }));
      const observed = delivered.map((e) => ({
        id: e.id,
        revision: e.revision,
      }));
      const checked =
        process.env.ELECTION_NEGATIVE_CONTROL === 'omit-middle'
          ? observed.filter((_, i) => i !== 1)
          : observed;

      expect(checked).toEqual(expected);
      const readback: typeof observed = [];
      const readPositions: bigint[] = [];

      for await (const { event } of client.readStream('live-election')) {
        if (event) {
          expect(event.position).toBeDefined();
          readback.push({ id: event.id, revision: BigInt(event.revision) });
          readPositions.push(BigInt(event.position!.commit));
        }
      }

      const deliveredPositions = delivered.map((event) => {
        expect(event.position).toBeDefined();

        return BigInt(event.position.commit);
      });

      expect(readback).toEqual(expected);
      expect(deliveredPositions).toEqual(readPositions);
      expect(deliveredPositions[0]).toBeLessThan(deliveredPositions[1]);
      expect(deliveredPositions[1]).toBeLessThan(deliveredPositions[2]);
      expect(errors).toEqual([]);
      console.info(
        'Active subscription and independent stream readback matched three IDs/revisions/positions',
      );
    } catch (error) {
      testFailed = true;
      testError = error;
    } finally {
      const cleanup = async (label: string, action: () => Promise<void>) => {
        try {
          await action();
        } catch (error) {
          cleanupErrors.push(
            new Error(`Cleanup failed: ${label}`, { cause: error }),
          );
        }
      };

      release();
      await cleanup('restore spy', () => {
        restoreSpy();

        return Promise.resolve();
      });

      for (const index of paused) {
        await cleanup(`unpause ${index}`, () => rs.unpause(index));
      }

      await cleanup('subscription', async () => {
        await sub?.unsubscribe();
      });
      await cleanup('client', async () => {
        await client?.dispose();
      });
      await cleanup('app', async () => {
        await app?.close();
      });
      await cleanup('replica set', () => rs.stop());
      process.env = previous;
    }

    if (cleanupErrors.length) {
      throw new AggregateError(
        testFailed ? [testError, ...cleanupErrors] : cleanupErrors,
        'Election test or cleanup failed',
      );
    }

    if (testFailed) {
      throw testError;
    }
  });
});
