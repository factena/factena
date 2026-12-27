import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { CommandStartedEvent, Document, MongoClient } from 'mongodb';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { getFreePort } from '../util/get-free-port';

describe('numeric retry over 100k real events', () => {
  jest.setTimeout(360000);
  let container: StartedTestContainer | undefined;
  let app: INestMicroservice | undefined;
  let sdk: KurrentDBClient | undefined;
  let observer: MongoClient | undefined;
  let mongo: MongoClient;
  const previous = { ...process.env };
  const database = 'retry_100k_disposable';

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
    process.env.MONGODB_DATABASE = database;
    observer = await new MongoClient(uri).connect();
    const fixture = await Test.createTestingModule({
      imports: [AppModule],
    }).compile();

    mongo = fixture
      .get<MongoEventStoreService>(EVENT_STORE_BACKEND)
      ['infrastructure'].getClient();
    Object.assign(mongo.options, { monitorCommands: true });
    const port = await getFreePort();

    app = fixture.createNestMicroservice({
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
    sdk = KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`;
  });

  afterAll(async () => {
    try {
      await Promise.allSettled([
        sdk?.dispose(),
        app?.close(),
        observer?.close(),
      ]);
    } finally {
      await container?.stop({ timeout: 10000 });
      process.env = previous;
    }
  });

  it('replays the original identity and position without history-sized query work', async () => {
    const stream = `scale-${randomUUID()}`;
    const start = performance.now();

    await sdk!.appendToStream(stream, jsonEvent({ type: 'seed', data: {} }), {
      streamState: NO_STREAM,
    });
    const event = jsonEvent({ type: 'target', data: { value: 1 } });
    const original = await sdk!.appendToStream(stream, event, {
      streamState: 0n,
    });

    for (let batch = 0; batch < 200; batch++) {
      const events = Array.from({ length: 500 }, (_, i) =>
        jsonEvent({ type: 'filler', data: { batch, i } }),
      );

      await sdk!.appendToStream(stream, events, {
        streamState: BigInt(1 + batch * 500),
      });
    }

    const loadMs = performance.now() - start;
    const db = observer!.db(database);
    const before = await db
      .collection('stream_events')
      .countDocuments({ streamName: stream });

    expect(before).toBe(100002);
    const finds: Document[] = [];
    const otherReads: string[] = [];

    const onCommand = (e: CommandStartedEvent) => {
      if (e.databaseName !== database) {
        return;
      }

      if (e.commandName === 'find') {
        finds.push(e.command);
      }

      if (
        ['aggregate', 'getMore', 'count', 'distinct'].includes(e.commandName)
      ) {
        otherReads.push(e.commandName);
      }
    };

    mongo.on('commandStarted', onCommand);
    let retry:
      | Awaited<ReturnType<KurrentDBClient['appendToStream']>>
      | undefined;
    let retryError: unknown;
    const retryStart = performance.now();

    try {
      retry = await sdk!.appendToStream(stream, event, { streamState: 0n });
    } catch (error) {
      retryError = error;
    }

    const retryMs = performance.now() - retryStart;

    mongo.off('commandStarted', onCommand);
    const work: Array<{
      collection: string;
      keys: number;
      docs: number;
      returned: number;
    }> = [];

    for (const command of finds) {
      const source: Record<string, unknown> = command;

      if (typeof source.find !== 'string') {
        throw new Error('find command missing collection name');
      }

      const query: Document = {
        find: source.find,
        filter: source.filter ?? {},
      };

      for (const key of ['sort', 'hint', 'projection', 'limit', 'skip']) {
        if (source[key] !== undefined) {
          query[key] = source[key];
        }
      }

      const explanation = await db.command({
        explain: query,
        verbosity: 'executionStats',
      });
      const stats: unknown = explanation.executionStats;

      if (
        typeof stats !== 'object' ||
        stats === null ||
        !('totalKeysExamined' in stats) ||
        typeof stats.totalKeysExamined !== 'number' ||
        !('totalDocsExamined' in stats) ||
        typeof stats.totalDocsExamined !== 'number' ||
        !('nReturned' in stats) ||
        typeof stats.nReturned !== 'number'
      ) {
        throw new Error('explain missing execution statistics');
      }

      work.push({
        collection: source.find,
        keys: stats.totalKeysExamined,
        docs: stats.totalDocsExamined,
        returned: stats.nReturned,
      });
    }

    const wrong = jsonEvent({ type: 'target', data: { value: 1 } });

    await expect(
      sdk!.appendToStream(stream, wrong, { streamState: 0n }),
    ).rejects.toBeInstanceOf(WrongExpectedVersionError);
    const after = await db
      .collection('stream_events')
      .countDocuments({ streamName: stream });
    const rows = await db
      .collection('stream_events')
      .find({ streamName: stream, revision: 1 })
      .toArray();

    console.log(
      JSON.stringify(
        {
          loadMs,
          retryMs,
          before,
          after,
          original,
          retry,
          retryError:
            retryError instanceof Error ? retryError.message : retryError,
          work,
        },
        (_, value: unknown) =>
          typeof value === 'bigint' ? value.toString() : value,
      ),
    );
    expect(after).toBe(before);
    expect(rows).toHaveLength(1);
    expect(rows[0].eventId).toBe(event.id);
    expect(retryError).toBeUndefined();
    expect(retry?.position).toEqual(original.position);
    expect(retry?.nextExpectedRevision).toEqual(original.nextExpectedRevision);
    expect(otherReads).toEqual([]); // Do not silently omit an unmeasured scan.
    expect(work.length).toBeGreaterThan(0);
    expect(
      work.reduce((sum, item) => sum + item.keys + item.docs, 0),
    ).toBeLessThanOrEqual(50);
  });
});
