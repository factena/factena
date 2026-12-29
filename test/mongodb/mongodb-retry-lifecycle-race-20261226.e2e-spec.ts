import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
} from '@kurrent/kurrentdb-client';
import {
  BSON,
  ClientSession,
  MongoClient,
  MongoServerError,
  CommandStartedEvent,
  CommandFailedEvent,
  CommandSucceededEvent,
} from 'mongodb';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';

describe('real two-adapter retry lifecycle races', () => {
  jest.setTimeout(90000);
  let container: StartedTestContainer;
  const apps: INestMicroservice[] = [];
  const clients: KurrentDBClient[] = [];
  const mongos: MongoClient[] = [];
  let observer: MongoClient;
  const previous = { ...process.env };

  beforeAll(async () => {
    container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    const init = await container.exec([
      'mongosh',
      '--quiet',
      '--eval',
      "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
    ]);

    if (init.exitCode) {
      throw new Error(init.output);
    }

    const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_URI = uri;
    process.env.MONGODB_DATABASE = 'retry_lifecycle_race_disposable';
    observer = new MongoClient(uri);
    await observer.connect();

    for (let i = 0; i < 2; i++) {
      const fixture = await Test.createTestingModule({
        imports: [AppModule],
      }).compile();
      const backend = fixture.get<MongoEventStoreService>(EVENT_STORE_BACKEND);
      const mongo = backend['infrastructure'].getClient();

      Object.assign(mongo.options, { monitorCommands: true });
      mongos.push(mongo);
      const port = await getFreePort();
      const app = fixture.createNestMicroservice({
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

      apps.push(app);
      await app.listen();
      clients.push(
        KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`,
      );
    }
  });
  afterAll(async () => {
    const cleanup = Promise.allSettled([
      ...clients.map((client) => client.dispose()),
      ...apps.map((app) => app.close()),
      ...(observer ? [observer.close()] : []),
    ]);
    let timer: NodeJS.Timeout | undefined;

    try {
      const results = await Promise.race([
        cleanup,
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new Error('adapter cleanup timed out')),
            10000,
          );
        }),
      ]);

      for (const result of results) {
        if (result.status === 'rejected') {
          throw result.reason;
        }
      }
    } finally {
      if (timer) {
        clearTimeout(timer);
      }

      await container?.stop({ timeout: 10000 });
      process.env = previous;
    }
  });

  function serverGate(source: MongoClient) {
    let op:
      | { requestId: number; lsid: unknown; txnNumber: unknown }
      | undefined;
    let replied = false;

    const started = (e: CommandStartedEvent) => {
      if (
        !op &&
        ((e.commandName === 'findAndModify' &&
          e.command.findAndModify === 'counters') ||
          (e.commandName === 'update' && e.command.update === 'counters'))
      ) {
        op = {
          requestId: e.requestId,
          lsid: e.command.lsid,
          txnNumber: e.command.txnNumber,
        };
      }
    };

    const success = (e: Pick<CommandSucceededEvent, 'requestId'>) => {
      if (e.requestId === op?.requestId) {
        replied = true;
      }
    };

    const failure = (e: CommandFailedEvent) => {
      if (e.failure instanceof MongoServerError) {
        success(e);
      }
    };

    source.on('commandStarted', started);
    source.on('commandSucceeded', success);
    source.on('commandFailed', failure);

    return {
      async wait() {
        const until = Date.now() + 10000;

        while (Date.now() < until) {
          if (op && replied) {
            return 'server reply';
          }

          if (op) {
            const operations = await observer
              .db('admin')
              .aggregate<{ command?: { lsid?: unknown; txnNumber?: unknown } }>(
                [
                  { $currentOp: { allUsers: true, localOps: true } },
                  {
                    $match: {
                      $or: [
                        { 'command.findAndModify': 'counters' },
                        { 'command.update': 'counters' },
                      ],
                    },
                  },
                ],
              )
              .toArray();

            if (
              operations.some(
                (x) =>
                  BSON.EJSON.stringify(x.command?.lsid) ===
                    BSON.EJSON.stringify(op?.lsid) &&
                  BSON.EJSON.stringify(x.command?.txnNumber) ===
                    BSON.EJSON.stringify(op?.txnNumber),
              )
            ) {
              return 'currentOp';
            }
          }

          await new Promise((r) => setTimeout(r, 10));
        }

        throw new Error('competing counter command did not reach server');
      },
      close() {
        source.off('commandStarted', started);
        source.off('commandSucceeded', success);
        source.off('commandFailed', failure);
      },
    };
  }

  for (const kind of ['soft', 'tombstone'] as const) {
    for (const first of ['delete', 'retry'] as const) {
      it(`${kind}: ${first} transaction reaches commit first`, async () => {
        const stream = `retry-lifecycle-${kind}-${first}-${randomUUID()}`;
        const seed = jsonEvent({ type: 'seed', data: { n: 0 } });
        const event = jsonEvent({ type: 'once', data: { n: 1 } });

        await clients[0].appendToStream(stream, seed, {
          streamState: NO_STREAM,
        });
        const original = await clients[0].appendToStream(stream, event, {
          streamState: 0n,
        });
        let release!: () => void, entered!: () => void;
        const gate = new Promise<void>((r) => (release = r)),
          atCommit = new Promise<void>((r) => (entered = r));
        const descriptor = Object.getOwnPropertyDescriptor(
          ClientSession.prototype,
          'commitTransaction',
        );
        const originalCommit = descriptor?.value as (
          this: ClientSession,
        ) => Promise<void>;
        let held = false;
        const spy = jest
          .spyOn(ClientSession.prototype, 'commitTransaction')
          .mockImplementation(async function (this: ClientSession) {
            const source = (this as unknown as { client: MongoClient }).client;

            if (!held && source === mongos[0]) {
              held = true;
              entered();
              await gate;
            }

            await originalCommit.call(this);
          });
        const server = serverGate(mongos[1]);
        const transactions: string[] = [];
        const transactionErrors: number[] = [];

        const countStarted = (e: CommandStartedEvent) => {
          if (e.command.startTransaction) {
            transactions.push(BSON.EJSON.stringify(e.command.txnNumber));
          }
        };

        const countFailed = (e: CommandFailedEvent) => {
          if (
            e.failure instanceof MongoServerError &&
            typeof e.failure.code === 'number'
          ) {
            transactionErrors.push(e.failure.code);
          }
        };

        mongos[1].on('commandStarted', countStarted);
        mongos[1].on('commandFailed', countFailed);
        const retry = (index: number) =>
          clients[index].appendToStream(stream, event, {
            streamState: 0n,
            deadline: 15000,
          });
        const remove = (index: number) =>
          kind === 'soft'
            ? clients[index].deleteStream(stream, { deadline: 15000 })
            : clients[index].tombstoneStream(stream, { deadline: 15000 });

        type Outcome = {
          value: Awaited<ReturnType<typeof retry>>;
          error?: Error;
        };
        let p1: Promise<Outcome> | undefined, p2: Promise<Outcome> | undefined;

        try {
          p1 = (first === 'delete' ? remove(0) : retry(0)).then(
            (value) => ({ value: value as Outcome['value'] }),
            (error: Error) => ({ error }) as Outcome,
          );
          await Promise.race([
            atCommit,
            new Promise((_, reject) => {
              const t = setTimeout(
                () => reject(new Error('first commit gate timeout')),
                10000,
              );

              t.unref();
            }),
          ]);
          p2 = (first === 'delete' ? retry(1) : remove(1)).then(
            (value) => ({ value: value as Outcome['value'] }),
            (error: Error) => ({ error }) as Outcome,
          );
          const evidence = await server.wait();

          release();
          await p1;

          const [a, b] = await Promise.all([p1, p2]);

          console.log(
            'RACE_EVIDENCE',
            kind,
            first,
            evidence,
            'first',
            a.error?.constructor?.name ?? 'ok',
            'second',
            b.error?.constructor?.name ?? 'ok',
            'transactions',
            transactions,
            'server errors',
            transactionErrors,
          );

          expect(new Set(transactions).size).toBeGreaterThan(1);
          expect(transactionErrors).toContain(112);

          expect(a.error).toBeUndefined();

          const assertRaceOutcomes = () => {
            if (first === 'delete') {
              expect(b.error?.constructor?.name).toBe(
                kind === 'soft'
                  ? 'WrongExpectedVersionError'
                  : 'StreamDeletedError',
              );
            } else {
              const result = first === 'retry' ? a : b;

              expect(result.error).toBeUndefined();
              expect(result.value.nextExpectedRevision).toEqual(
                original.nextExpectedRevision,
              );
              expect(result.value.position).toEqual(original.position);
            }
          };

          assertRaceOutcomes();

          const after: { value?: unknown; error?: Error } = await retry(1).then(
            (value) => ({ value }),
            (error: Error) => ({ error }),
          );

          expect(after.error?.constructor?.name).toBe(
            kind === 'soft'
              ? 'WrongExpectedVersionError'
              : 'StreamDeletedError',
          );
          const db = observer.db('retry_lifecycle_race_disposable');
          const state = await db
            .collection<{
              _id: string;
              deleted?: boolean;
              tombstoned?: boolean;
            }>('streams')
            .findOne({ _id: stream });
          const rows = await db
            .collection<{
              eventId: string;
              position: number;
              streamName: string;
              revision: number;
            }>('stream_events')
            .find({ streamName: stream })
            .sort({ revision: 1 })
            .toArray();

          expect(state?.[kind === 'soft' ? 'deleted' : 'tombstoned']).toBe(
            true,
          );
          expect(rows.slice(0, 2).map((x) => x.eventId)).toEqual([
            seed.id,
            event.id,
          ]);
          expect(rows.length).toBe(kind === 'soft' ? 2 : 3);
          expect(Number(rows[1].position)).toBe(
            Number(original.position?.commit),
          );

          const assertDeletedStreamRead = async () => {
            if (kind === 'soft') {
              const read: any[] = [];

              try {
                for await (const item of clients[0].readStream(stream, {
                  fromRevision: START,
                  maxCount: 10,
                })) {
                  read.push(item);
                }
              } catch (e: unknown) {
                const error = e as Error;

                expect(error.constructor.name).toBe('StreamNotFoundError');
              }

              expect(read).toHaveLength(0);
            } else {
              let name = '';

              try {
                for await (const _ of clients[0].readStream(stream, {
                  fromRevision: START,
                  maxCount: 10,
                })) {
                  // Consume the stream until the expected error.
                }
              } catch (e: unknown) {
                name = (e as Error).constructor.name;
              }

              expect(name).toBe('StreamDeletedError');
            }
          };

          await assertDeletedStreamRead();
        } finally {
          release();
          server.close();
          mongos[1].off('commandStarted', countStarted);
          mongos[1].off('commandFailed', countFailed);
          spy.mockRestore();
          await Promise.allSettled(
            [p1, p2].filter((p): p is Promise<Outcome> => p !== undefined),
          );
        }
      });
    }
  }
});
