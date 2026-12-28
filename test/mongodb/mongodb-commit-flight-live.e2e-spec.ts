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
import { BSON, ClientSession, CommandStartedEvent, MongoClient } from 'mongodb';
const { EJSON } = BSON;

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

function majorityEvent(row: Record<string, unknown>) {
  if (typeof row.eventId !== 'string' || typeof row.revision !== 'number') {
    throw new Error('Invalid majority stream event');
  }

  return { id: row.eventId, revision: BigInt(row.revision) };
}

function commandDocument(command: unknown): Record<string, unknown> {
  if (typeof command !== 'object' || command === null) {
    throw new Error('Current operation has no command document');
  }

  return command as Record<string, unknown>;
}

describe('live $all during a pre-commit election', () => {
  jest.setTimeout(240000);

  it('reconciles an SDK deadline during a held commit and election', async () => {
    const previous = { ...process.env };
    const rs = await startMongoElectionFixture({ enableTestCommands: true });
    let app: INestMicroservice | undefined;
    let client: KurrentDBClient | undefined;
    let sub: ReturnType<KurrentDBClient['subscribeToAll']> | undefined;
    let admin: MongoClient | undefined;
    let majority: MongoClient | undefined;
    let paused: number | undefined;
    let spy: jest.SpyInstance | undefined;
    let sessionSpy: jest.SpyInstance | undefined;

    let releaseResponse = () => {};

    let failure: unknown;
    let failed = false;
    const cleanupErrors: unknown[] = [];

    try {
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
      // MongoDB's hangBeforeCommitingTxn is inside commitTransaction after the
      // transaction-open check but before commit logic. It is not a lost-reply
      // or post-commit failpoint. Pausing the old member forces an election
      // while this exact server operation is held.
      const fp = await adb.command({
        configureFailPoint: 'hangBeforeCommitingTxn',
        mode: 'alwaysOn',
      });
      const count: unknown = fp.count;

      if (typeof count !== 'number') {
        throw new Error('MongoDB did not report the failpoint entry count');
      }

      let settled!: () => void;
      let realBackendSettled = false;
      const backendSettled = new Promise<void>((resolve) => {
        settled = resolve;
      });
      const responseGate = new Promise<void>((resolve) => {
        releaseResponse = resolve;
      });
      const original = backend.append.bind(backend) as typeof backend.append;
      const mongo = backend['infrastructure'].getClient();
      const commits: CommandStartedEvent[] = [];
      const inserts: CommandStartedEvent[] = [];

      mongo.on('commandStarted', (event) => {
        if (event.commandName === 'commitTransaction') {
          commits.push(event);
        }

        if (
          event.commandName === 'insert' &&
          event.command.insert === 'stream_events'
        ) {
          inserts.push(event);
        }
      });
      let targetSession: ClientSession | undefined;

      spy = jest
        .spyOn(backend, 'append')
        .mockImplementation(async (...args) => {
          const startSession = mongo.startSession.bind(
            mongo,
          ) as typeof mongo.startSession;

          sessionSpy = jest
            .spyOn(mongo, 'startSession')
            .mockImplementation((...sessionArgs) => {
              const session = startSession(...sessionArgs);

              if (targetSession) {
                throw new Error('target append created multiple sessions');
              }

              targetSession = session;
              sessionSpy!.mockRestore();

              return session;
            });

          try {
            return await original(...args);
          } finally {
            realBackendSettled = true;
            settled();
            // Fixture fault: suppress an early response caused by driver retry.
            // This does not hold or simulate the MongoDB commit itself.
            await responseGate;
          }
        });
      let sdkSettled = false;
      const pending = client
        .appendToStream('live-election', events[1], {
          streamState: 0n,
          deadline: 35000,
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
        waitForFailPoint: 'hangBeforeCommitingTxn',
        timesEntered: count + 1,
        maxTimeMS: 20000,
      });
      const ops = await adb
        .aggregate<Record<string, unknown>>([
          { $currentOp: { allUsers: true, localOps: true } },
          { $match: { 'command.commitTransaction': 1 } },
        ])
        .toArray();

      expect(ops).toHaveLength(1);
      const serverCommand = commandDocument(ops[0].command);

      expect(targetSession).toBeDefined();
      const targetCommits = commits.filter(
        (event) =>
          EJSON.stringify(event.command.lsid) ===
          EJSON.stringify(targetSession!.id),
      );

      expect(targetCommits).toHaveLength(1);
      const targetInserts = inserts.filter((event) => {
        const documents: unknown = event.command.documents;

        return (
          Array.isArray(documents) &&
          documents.some((item: unknown) => {
            if (typeof item !== 'object' || item === null) {
              return false;
            }

            const document = item as Record<string, unknown>;

            return (
              document.streamName === 'live-election' &&
              document.eventId === events[1].id &&
              document.revision === 1
            );
          })
        );
      });

      expect(targetInserts).toHaveLength(1);
      expect(EJSON.stringify(targetInserts[0].command.lsid)).toBe(
        EJSON.stringify(targetCommits[0].command.lsid),
      );
      expect(EJSON.stringify(targetInserts[0].command.txnNumber)).toBe(
        EJSON.stringify(targetCommits[0].command.txnNumber),
      );
      expect(targetCommits[0].address).toBe(addresses[old]);
      expect(serverCommand.lsid).toBeDefined();
      expect(serverCommand.txnNumber).toBeDefined();
      expect(EJSON.stringify(serverCommand.lsid)).toBe(
        EJSON.stringify(targetCommits[0].command.lsid),
      );
      expect(EJSON.stringify(serverCommand.txnNumber)).toBe(
        EJSON.stringify(targetCommits[0].command.txnNumber),
      );
      expect((await adb.command({ hello: 1 })).isWritablePrimary).toBe(true);
      expect(await rs.primary()).toBe(old);
      expect(sdkSettled).toBe(false);
      expect(appendRpc).toHaveBeenCalledTimes(1);
      expect(batchAppendRpc).not.toHaveBeenCalled();
      console.info(
        'Held server commit:',
        JSON.stringify({
          lsid: serverCommand.lsid,
          txnNumber: serverCommand.txnNumber,
          msg: ops[0].msg,
        }),
      );
      paused = old;
      await rs.pause(old);
      expect(await rs.primary(old)).not.toBe(old);
      const outcome = await bounded(
        pending,
        'official SDK deadline while old primary paused',
        40000,
      );

      expect(outcome.ok).toBe(false);

      if (!outcome.ok) {
        expect(outcome.error).toBeInstanceOf(DeadlineExceededError);
      }

      console.info(
        `SDK deadline while target commit held and old primary paused; backend already settled=${realBackendSettled}:`,
        outcome.ok ? 'ACK' : String(outcome.error),
      );
      await rs.unpause(old);
      paused = undefined;
      await adb.command({
        configureFailPoint: 'hangBeforeCommitingTxn',
        mode: 'off',
      });
      releaseResponse();
      await bounded(backendSettled, 'original backend settlement', 60000);
      spy.mockRestore();
      // Do not retry: if the target is absent, its outcome remains unknown.
      expect(await rs.primary()).not.toBe(old);
      majority = new MongoClient(rs.uri, {
        readConcern: { level: 'majority' },
      });
      const majorityRows = await majority
        .db('live_election_write')
        .collection<Record<string, unknown>>('stream_events')
        .find({ streamName: 'live-election' })
        .sort({ revision: 1 })
        .toArray();

      expect(majorityRows.map(majorityEvent)).toEqual(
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
      const received =
        process.env.ELECTION_NEGATIVE_CONTROL === 'omit-middle'
          ? delivered.filter((_, i) => i !== 1)
          : process.env.ELECTION_NEGATIVE_CONTROL === 'duplicate-middle'
            ? [delivered[0], delivered[1], delivered[1], delivered[2]]
            : delivered;
      const observed = received.map((e) => ({
        id: e.id,
        revision: e.revision,
      }));

      expect(observed).toEqual(expected);
      const readback: typeof observed = [];
      const readPositions: { commit: bigint; prepare: bigint }[] = [];

      for await (const { event } of client.readStream('live-election')) {
        if (event) {
          expect(event.position).toBeDefined();
          readback.push({ id: event.id, revision: BigInt(event.revision) });
          readPositions.push({
            commit: BigInt(event.position!.commit),
            prepare: BigInt(event.position!.prepare),
          });
        }
      }

      const deliveredPositions = received.map((event) => {
        expect(event.position).toBeDefined();

        return {
          commit: BigInt(event.position.commit),
          prepare: BigInt(event.position.prepare),
        };
      });

      expect(readback).toEqual(expected);
      expect(deliveredPositions).toEqual(readPositions);
      expect(deliveredPositions[0].commit).toBeLessThan(
        deliveredPositions[1].commit,
      );
      expect(deliveredPositions[1].commit).toBeLessThan(
        deliveredPositions[2].commit,
      );
      const quiet = await Promise.race([
        iterator.next().then((value) => ({ kind: 'event' as const, value })),
        new Promise<{ kind: 'quiet' }>((resolve) =>
          setTimeout(() => resolve({ kind: 'quiet' }), 2000),
        ),
      ]);

      expect(quiet).toEqual({ kind: 'quiet' });
      expect(errors).toEqual([]);
      console.info(
        'Active subscription and independent stream readback matched three IDs/revisions/positions',
      );
    } catch (error) {
      failed = true;
      failure = error;
    } finally {
      const cleanup = async (label: string, action: () => unknown) => {
        try {
          await bounded(
            Promise.resolve().then(action),
            `cleanup ${label}`,
            15000,
          );
        } catch (error) {
          cleanupErrors.push(error);
        }
      };

      await cleanup('release response gate', () => releaseResponse());
      await cleanup('restore spies', () => {
        sessionSpy?.mockRestore();
        spy?.mockRestore();
      });

      if (paused !== undefined) {
        await cleanup('unpause', () => rs.unpause(paused!));
      }

      if (admin) {
        await cleanup('disable failpoint', () =>
          admin!.db('admin').command({
            configureFailPoint: 'hangBeforeCommitingTxn',
            mode: 'off',
          }),
        );
        await cleanup('admin close', () => admin!.close());
      }

      await cleanup('majority close', () => majority?.close());
      await cleanup('unsubscribe', () => sub?.unsubscribe());
      await cleanup('SDK dispose', () => client?.dispose());
      await cleanup('app close', () => app?.close());
      await cleanup('fixture stop', () => rs.stop());
      process.env = previous;
    }

    if (cleanupErrors.length) {
      throw new AggregateError(
        failed ? [failure, ...cleanupErrors] : cleanupErrors,
        'test or cleanup failed',
      );
    }

    if (failed) {
      if (failure instanceof Error) {
        throw failure;
      }

      throw new AggregateError([failure], 'test failed with a non-Error value');
    }
  });
});
