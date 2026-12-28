import { INestMicroservice } from '@nestjs/common';
import { Transport } from '@nestjs/microservices';
import { Test } from '@nestjs/testing';
import {
  AllStreamResolvedEvent,
  DeadlineExceededError,
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import {
  BSON,
  MongoClient,
  CommandStartedEvent,
  CommandFailedEvent,
} from 'mongodb';
import { once } from 'node:events';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { ServerFeaturesController } from '../../src/server-features/server-features.controller';
import { StreamsController } from '../../src/streams/streams.controller';
import { getFreePort } from '../util/get-free-port';
import { startMongoElectionFixture } from './mongodb-election-fixture';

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

describe('live $all after a real post-commit server error and election', () => {
  jest.setTimeout(360000);

  it('reconciles an SDK deadline and delivers the committed sequence', async () => {
    const previous = { ...process.env };
    const rs = await startMongoElectionFixture({ enableTestCommands: true });
    let app: INestMicroservice | undefined;
    let client: KurrentDBClient | undefined;
    let sub: ReturnType<KurrentDBClient['subscribeToAll']> | undefined;
    let admin: MongoClient | undefined;
    let majority: MongoClient | undefined;
    let paused: number | undefined;

    let release = () => {};

    let spy: jest.SpyInstance | undefined;
    let sessionSpy: jest.SpyInstance | undefined;
    let testError: unknown;
    const cleanupErrors: unknown[] = [];

    try {
      for (const key of Object.keys(process.env)) {
        if (key.startsWith('EXPERIMENTAL_') || key.startsWith('MONGODB_')) {
          delete process.env[key];
        }
      }

      delete process.env.POSTGRES_URL;
      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: `${rs.uri}&monitorCommands=true`,
        MONGODB_DATABASE: 'live_election_write',
        MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
        MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
      });
      const module = await Test.createTestingModule({
        imports: [AppModule],
      }).compile();
      const backend = module.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
      // Advertise the real Append endpoint but not BatchAppend, so the
      // unmodified official SDK selects its deadline-bound Append RPC.
      const features = module.get(ServerFeaturesController);
      const featureSource = new ServerFeaturesController();

      jest
        .spyOn(features, 'getSupportedMethods')
        .mockImplementation((...args) => {
          const result = featureSource.getSupportedMethods(...args);

          return {
            ...result,
            methods: result.methods.filter(
              (m) => m.methodName !== 'batchappend',
            ),
          };
        });
      const streams = module.get(StreamsController);
      const appendRpc = jest.spyOn(streams, 'append');
      const batchAppendRpc = jest.spyOn(streams, 'batchAppend');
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
      appendRpc.mockClear();
      batchAppendRpc.mockClear();
      const old = await rs.primary();
      const addresses = rs.uri
        .slice('mongodb://'.length)
        .split('/')[0]
        .split(',');

      admin = new MongoClient(
        `mongodb://${addresses[old]}/?directConnection=true&socketTimeoutMS=30000`,
      );
      await admin.connect();
      const adb = admin.db('admin');
      const build: { version?: unknown } = await adb.command({ buildInfo: 1 });

      expect(build.version).toMatch(/^7\./);
      // Enable driver command monitoring on the actual adapter-owned client.
      const mongo = backend['infrastructure'].getClient();

      sessionSpy = jest.spyOn(mongo, 'startSession');
      const starts: CommandStartedEvent[] = [];
      const failures: CommandFailedEvent[] = [];

      mongo.on('commandStarted', (e) => {
        if (
          e.commandName === 'commitTransaction' ||
          e.commandName === 'insert'
        ) {
          starts.push(e);
        }
      });
      mongo.on('commandFailed', (e) => {
        if (e.commandName === 'commitTransaction') {
          failures.push(e);
        }
      });
      const fp: { count?: unknown } = await adb.command({
        configureFailPoint:
          'participantReturnNetworkErrorForCommitAfterExecutingCommitLogic',
        mode: { times: 1 },
      });

      if (typeof fp.count !== 'number') {
        throw new Error('MongoDB did not report the failpoint entry count');
      }

      let realSettled!: () => void;
      const originalSettled = new Promise<void>((resolve) => {
        realSettled = resolve;
      });
      let gateEntered!: () => void;
      const atGate = new Promise<void>((resolve) => {
        gateEntered = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const original = backend.append.bind(backend) as typeof backend.append;
      let originalOutcome:
        | { ok: true; value: unknown }
        | { ok: false; error: unknown }
        | undefined;

      // Artificially hold the real adapter's response after its operation settles.
      // The resulting SDK deadline is not attributed to the MongoDB failpoint.
      spy = jest
        .spyOn(backend, 'append')
        .mockImplementation(async (...args) => {
          try {
            const value = await original(...args);

            originalOutcome = { ok: true, value };

            return value;
          } catch (error) {
            originalOutcome = { ok: false, error };
            throw error;
          } finally {
            realSettled();
            gateEntered();
            await gate;
          }
        });
      let sdkSettled = false;
      const pending = client
        .appendToStream('live-election', events[1], {
          streamState: 0n,
          deadline: 20000,
        })
        .then(
          (result) => {
            sdkSettled = true;

            return { ok: true as const, result };
          },
          (error: unknown) => {
            sdkSettled = true;

            return { ok: false as const, error };
          },
        );

      await adb.command({
        waitForFailPoint:
          'participantReturnNetworkErrorForCommitAfterExecutingCommitLogic',
        timesEntered: fp.count + 1,
        maxTimeMS: 20000,
      });
      await bounded(originalSettled, 'real backend settled', 60000);
      await bounded(atGate, 'response gate');
      expect(sdkSettled).toBe(false);
      expect(originalOutcome).toMatchObject({
        ok: true,
        value: { success: { currentRevision: 1 } },
      });
      console.info(
        'Original backend outcome before response gate:',
        originalOutcome,
      );
      expect(appendRpc).toHaveBeenCalledTimes(1);
      expect(batchAppendRpc).not.toHaveBeenCalled();
      expect(spy).toHaveBeenCalledTimes(1);
      const backendResponse = spy.mock.results[0].value as Promise<unknown>;
      const backendSettlement = backendResponse.then(
        () => 'resolved',
        () => 'rejected',
      );

      expect(starts.length).toBeGreaterThan(0);
      const insert = starts.find((e) => {
        const command = e.command as { insert?: unknown; documents?: unknown };

        return (
          command.insert === 'stream_events' &&
          Array.isArray(command.documents) &&
          command.documents.some(
            (doc: unknown) =>
              typeof doc === 'object' &&
              doc !== null &&
              'eventId' in doc &&
              doc.eventId === events[1].id,
          )
        );
      });

      expect(insert).toBeDefined();
      const identity = (e: CommandStartedEvent) =>
        BSON.EJSON.stringify({
          lsid: e.command.lsid as unknown,
          txnNumber: e.command.txnNumber as unknown,
        });

      expect(insert!.command.lsid).toBeDefined();
      expect(insert!.command.txnNumber).toBeDefined();
      expect(
        sessionSpy.mock.results.some((result) => {
          const session = result.value as { id?: unknown } | undefined;

          return (
            BSON.EJSON.stringify(session?.id) ===
            BSON.EJSON.stringify(insert!.command.lsid as unknown)
          );
        }),
      ).toBe(true);
      const target = starts.find(
        (e) =>
          e.commandName === 'commitTransaction' &&
          e.address === addresses[old] &&
          identity(e) === identity(insert!),
      );

      expect(target).toBeDefined();
      expect(target!.command.lsid).toBeDefined();
      expect(target!.command.txnNumber).toBeDefined();
      expect(target!.command.writeConcern).toMatchObject({
        w: 'majority',
        j: true,
      });
      const failedCommit = failures.find(
        (e) => e.requestId === target!.requestId,
      );

      expect(failedCommit).toBeDefined();
      expect(failedCommit!.failure).toMatchObject({
        code: 6,
        codeName: 'HostUnreachable',
        errorResponse: {
          errmsg: 'returning network error because failpoint is on',
        },
      });
      console.info(
        'Post-commit failure:',
        JSON.stringify({
          version: build.version,
          address: target!.address,
          lsid: target!.command.lsid as unknown,
          txnNumber: target!.command.txnNumber as unknown,
          writeConcern: target!.command.writeConcern as unknown,
          failure: failures.find((e) => e.requestId === target!.requestId)
            ?.failure,
        }),
      );
      // This separate majority read establishes durability before pausing primary.
      majority = new MongoClient(rs.uri, {
        readConcern: { level: 'majority' },
      });
      const preElection = await bounded(
        majority
          .db('live_election_write')
          .collection<{ eventId: string; revision: number }>('stream_events')
          .find({ streamName: 'live-election' })
          .sort({ revision: 1 })
          .toArray(),
        'majority pre-election',
      );

      expect(preElection.map((row) => row.eventId)).toEqual(
        events.slice(0, 2).map((e) => e.id),
      );
      const outcome = await bounded(pending, 'official SDK deadline', 30000);

      expect(outcome.ok).toBe(false);

      if (!outcome.ok) {
        expect(outcome.error).toBeInstanceOf(DeadlineExceededError);
      }

      console.info(
        'Official SDK outcome (response intentionally held):',
        outcome.ok ? 'ACK' : String(outcome.error),
      );
      paused = old;
      await rs.pause(old);
      expect(await rs.primary(old)).not.toBe(old);
      await rs.unpause(old);
      paused = undefined;
      release();
      const backendOutcome = await bounded(
        backendSettlement,
        'gated backend promise settled',
        30000,
      );

      console.info('Gated backend promise:', backendOutcome);
      spy.mockRestore();
      spy = undefined;

      const reader = async () => {
        const found: { id: string; revision: bigint }[] = [];

        for await (const { event } of client!.readStream('live-election')) {
          if (event) {
            found.push({ id: event.id, revision: BigInt(event.revision) });
          }
        }

        return found;
      };

      // Exact readback resolves the SDK caller's unknown outcome without retry.
      expect(await bounded(reader(), 'reconciliation read')).toEqual([
        { id: events[0].id, revision: 0n },
        { id: events[1].id, revision: 1n },
      ]);
      console.info('Reconciled exact committed event; no retry');
      const majorityRows = await majority
        .db('live_election_write')
        .collection<{ eventId: string; revision: number }>('stream_events')
        .find({ streamName: 'live-election' })
        .sort({ revision: 1 })
        .toArray();

      expect(
        majorityRows.map((row) => ({
          id: row.eventId,
          revision: BigInt(row.revision),
        })),
      ).toEqual(
        events.slice(0, 2).map((event, revision) => ({
          id: event.id,
          revision: BigInt(revision),
        })),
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
      expect(
        delivered.map((event) => ({ type: event.type, data: event.data })),
      ).toEqual(events.map((event, n) => ({ type: event.type, data: { n } })));
      const readFull: Array<{
        id: string;
        type: string;
        data: (typeof delivered)[number]['data'];
        revision: bigint;
        position: (typeof delivered)[number]['position'] | undefined;
      }> = [];

      for await (const { event } of client.readStream('live-election')) {
        if (event) {
          readFull.push({
            id: event.id,
            type: event.type,
            data: event.data,
            revision: BigInt(event.revision),
            position: event.position,
          });
        }
      }

      expect(
        delivered.map((event) => ({
          id: event.id,
          type: event.type,
          data: event.data,
          revision: BigInt(event.revision),
          position: event.position,
        })),
      ).toEqual(readFull);
      expect(deliveredPositions[0]).toBeLessThan(deliveredPositions[1]);
      expect(deliveredPositions[1]).toBeLessThan(deliveredPositions[2]);
      const quiet = await Promise.race([
        iterator.next().then((result) => ({ kind: 'event' as const, result })),
        new Promise<{ kind: 'quiet' }>((resolve) =>
          setTimeout(() => resolve({ kind: 'quiet' }), 3000),
        ),
      ]);

      expect(quiet.kind).toBe('quiet');
      expect(errors).toEqual([]);
      console.info(
        'Active subscription and independent stream readback matched three IDs/revisions/positions',
      );
    } catch (error) {
      testError = error;
    } finally {
      const cleanup = async (
        label: string,
        action: () => void | Promise<unknown>,
      ) => {
        try {
          await bounded(
            Promise.resolve().then(action),
            `cleanup ${label}`,
            15000,
          );
        } catch (error) {
          cleanupErrors.push(
            new Error(`cleanup ${label} failed`, { cause: error }),
          );
        }
      };

      await cleanup('release', () => release());
      await cleanup('restore spies', () => {
        spy?.mockRestore();
        sessionSpy?.mockRestore();
      });
      await cleanup('unpause', async () => {
        if (paused !== undefined) {
          await rs.unpause(paused);
        }
      });
      await cleanup('failpoint off', async () => {
        if (admin) {
          await admin.db('admin').command({
            configureFailPoint:
              'participantReturnNetworkErrorForCommitAfterExecutingCommitLogic',
            mode: 'off',
          });
        }
      });
      await cleanup('admin close', async () => {
        await admin?.close();
      });
      await cleanup('majority close', async () => {
        await majority?.close();
      });
      await cleanup('unsubscribe', async () => {
        await sub?.unsubscribe();
      });
      await cleanup('client dispose', async () => {
        await client?.dispose();
      });
      await cleanup('app close', async () => {
        await app?.close();
      });
      await cleanup('fixture stop', () => rs.stop());
      await cleanup('restore environment', () => {
        process.env = previous;
      });
    }

    if (testError !== undefined || cleanupErrors.length) {
      const failures =
        testError === undefined ? cleanupErrors : [testError, ...cleanupErrors];

      throw new AggregateError(failures, failures.map(String).join('\n'));
    }
  });
});
