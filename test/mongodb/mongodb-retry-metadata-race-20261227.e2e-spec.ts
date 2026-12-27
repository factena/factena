import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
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

describe('real two-adapter numeric retry versus metadata races', () => {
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
    process.env.MONGODB_DATABASE = 'retry_metadata_race_disposable';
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

  for (const first of ['metadata', 'retry'] as const) {
    it(`${first} commits first; no false retry acknowledgement`, async () => {
      const stream = `retry-metadata-${first}-${randomUUID()}`;
      const seed = jsonEvent({ type: 'seed', data: { n: 0 } });
      const event = jsonEvent({ type: 'once', data: { n: 1 } });
      const different = jsonEvent({ type: 'other', data: { n: 1 } });

      await clients[0].appendToStream(stream, seed, { streamState: NO_STREAM });
      const original = await clients[0].appendToStream(stream, event, {
        streamState: 0n,
      });
      let release!: () => void, entered!: () => void;
      const gate = new Promise<void>((r) => {
        release = r;
      });
      const atCommit = new Promise<void>((r) => {
        entered = r;
      });
      const originalCommit = Object.getOwnPropertyDescriptor(
        ClientSession.prototype,
        'commitTransaction',
      )?.value as (this: ClientSession) => Promise<void>;
      let held = false;
      const spy = jest
        .spyOn(ClientSession.prototype, 'commitTransaction')
        .mockImplementation(async function (this: ClientSession) {
          if (
            !held &&
            (this as unknown as { client: MongoClient }).client === mongos[0]
          ) {
            held = true;
            entered();
            await gate;
          }

          await originalCommit.call(this);
        });
      const server = serverGate(mongos[1]);
      const transactions: string[] = [];
      const errors: number[] = [];

      const onStarted = (e: CommandStartedEvent) => {
        if (e.command.startTransaction) {
          transactions.push(BSON.EJSON.stringify(e.command.txnNumber));
        }
      };

      const onFailed = (e: CommandFailedEvent) => {
        if (
          e.failure instanceof MongoServerError &&
          typeof e.failure.code === 'number'
        ) {
          errors.push(e.failure.code);
        }
      };

      mongos[1].on('commandStarted', onStarted);
      mongos[1].on('commandFailed', onFailed);
      const retry = (i: number) =>
        clients[i].appendToStream(stream, event, {
          streamState: 0n,
          deadline: 15000,
        });
      const metadata = (i: number) =>
        clients[i].setStreamMetadata(
          stream,
          { maxCount: 1 },
          { deadline: 15000 },
        );

      type Outcome = { value?: unknown; error?: Error };
      const settle = (p: Promise<unknown>): Promise<Outcome> =>
        p.then(
          (value) => ({ value }),
          (error: Error) => ({ error }),
        );
      let p1: Promise<Outcome> | undefined, p2: Promise<Outcome> | undefined;

      try {
        p1 = settle(first === 'metadata' ? metadata(0) : retry(0));
        await Promise.race([
          atCommit,
          new Promise<never>((_, reject) => {
            const t = setTimeout(
              () => reject(new Error('commit gate timeout')),
              10000,
            );

            t.unref();
          }),
        ]);
        p2 = settle(first === 'metadata' ? retry(1) : metadata(1));
        const evidence = await server.wait();

        release();
        const [a, b] = await Promise.all([p1, p2]);

        console.log(
          'METADATA_RACE',
          first,
          evidence,
          'transactions',
          transactions,
          'errors',
          errors,
          'outcomes',
          a.error?.constructor.name ?? 'ok',
          b.error?.constructor.name ?? 'ok',
        );
        expect(new Set(transactions).size).toBeGreaterThan(1);
        expect(errors).toContain(112);
        expect(a.error).toBeUndefined();

        if (first === 'metadata') {
          expect(b.error?.constructor.name).toBe('WrongExpectedVersionError');
        } else {
          const result = a.value as Awaited<ReturnType<typeof retry>>;

          expect(result.nextExpectedRevision).toEqual(
            original.nextExpectedRevision,
          );
          expect(result.position).toEqual(original.position);
          expect(b.error).toBeUndefined();
        }

        const after = await settle(retry(1));

        expect(after.error?.constructor.name).toBe('WrongExpectedVersionError');
        const falseRetry = await settle(
          clients[1].appendToStream(stream, different, {
            streamState: 0n,
            deadline: 15000,
          }),
        );

        expect(falseRetry.error?.constructor.name).toBe(
          'WrongExpectedVersionError',
        );
        const db = observer.db('retry_metadata_race_disposable');
        const rows = await db
          .collection<{
            streamName: string;
            eventId: string;
            revision: number;
            position: number;
          }>('stream_events')
          .find({ streamName: stream })
          .sort({ revision: 1 })
          .toArray();

        expect(rows.map((x) => x.eventId)).toEqual([seed.id, event.id]);
        expect(rows.map((x) => Number(x.revision))).toEqual([0, 1]);
        expect(Number(rows[1].position)).toBe(
          Number(original.position?.commit),
        );
        const policy = await db
          .collection<{ _id: string; maxCount: number }>('retention')
          .findOne({ _id: stream });

        expect(policy).not.toBeNull();
        expect(policy?.maxCount).toBe(1);
      } finally {
        release();
        server.close();
        spy.mockRestore();
        mongos[1].off('commandStarted', onStarted);
        mongos[1].off('commandFailed', onFailed);
        await Promise.allSettled(
          [p1, p2].filter((p): p is Promise<Outcome> => p !== undefined),
        );
      }
    });
  }
});
