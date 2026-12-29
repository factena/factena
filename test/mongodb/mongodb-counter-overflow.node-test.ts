import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { GenericContainer, Wait } from 'testcontainers';
import { Document, Long, MongoClient } from 'mongodb';
import { status } from '@grpc/grpc-js';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';

void test(
  'real Mongo counter boundaries abort without state changes',
  { timeout: 90000 },
  async (t) => {
    const previous = { ...process.env };
    const container = await new GenericContainer('mongo:7')
      .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
      .withExposedPorts(27017)
      .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
      .start();
    let client: MongoClient | undefined;
    let service: MongoEventStoreService | undefined;

    try {
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      process.env.MONGODB_URI = uri;
      process.env.MONGODB_DATABASE = 'counter_overflow_disposable';
      client = await new MongoClient(uri).connect();
      service = new MongoEventStoreService();
      const db = client.db(process.env.MONGODB_DATABASE);
      const max = Number.MAX_SAFE_INTEGER;
      const stream = 'boundary';
      const event = {
        id: { string: 'event-1' },
        metadata: { type: 'test' },
        data: Buffer.from('data'),
      };
      const options = {
        streamIdentifier: { streamName: Buffer.from(stream) },
        noStream: {},
      };

      await db
        .collection('stream_events')
        .createIndex({ streamName: 1, generation: 1, revision: 1 });
      await service.append([{ options }, { proposedMessage: event }] as never);
      const next = { ...event, id: { string: 'event-2' } };

      await service.append([
        {
          options: { streamIdentifier: options.streamIdentifier, revision: 0 },
        },
        { proposedMessage: next },
      ] as never);
      await t.test('recognized initial replay aborts at maximum', async () => {
        const initialStream = 'initial-boundary';
        const initialOptions = {
          streamIdentifier: { streamName: Buffer.from(initialStream) },
          noStream: {},
        };

        await service!.append([
          { options: initialOptions },
          { proposedMessage: event },
        ] as never);
        await db
          .collection('counters')
          .updateOne({ _id: 'global' } as Document, {
            $set: { value: Long.fromString(String(max - 1)) },
          });
        assert.ok(
          (
            await service!.append([
              { options: initialOptions },
              { proposedMessage: event },
            ] as never)
          ).success,
        );
        await assert.rejects(
          service!.append([
            { options: initialOptions },
            { proposedMessage: event },
          ] as never),
          { code: status.OUT_OF_RANGE },
        );
        const counter = await db
          .collection<{ _id: string; value: Long; lifecycleEpoch: Long }>(
            'counters',
          )
          .findOne({ _id: 'global' } as Document, { promoteLongs: false });

        assert.equal(counter!.value.toString(), String(max));
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: initialStream }),
          1,
        );
      });
      await t.test(
        'recognized numeric replay and mismatch abort at maximum',
        async () => {
          for (const candidate of [
            next,
            { ...next, id: { string: 'different' } },
          ]) {
            await assert.rejects(
              service!.append([
                {
                  options: {
                    streamIdentifier: options.streamIdentifier,
                    revision: 0,
                  },
                },
                { proposedMessage: candidate },
              ] as never),
              { code: status.OUT_OF_RANGE },
            );
            const counter = await db
              .collection<{ _id: string; value: Long; lifecycleEpoch: Long }>(
                'counters',
              )
              .findOne({ _id: 'global' } as Document, { promoteLongs: false });

            assert.equal(counter!.value.toString(), String(max));
          }

          assert.equal(
            await db
              .collection('stream_events')
              .countDocuments({ streamName: stream }),
            2,
          );
        },
      );
      await t.test(
        'delete fence overflow aborts without deleting stream',
        async () => {
          await db
            .collection('counters')
            .updateOne({ _id: 'global' } as Document, {
              $set: { lifecycleEpoch: Long.fromString(String(max - 1)) },
            });
          await service!.delete({
            options: {
              streamIdentifier: { streamName: Buffer.from('initial-boundary') },
              any: {},
            },
          });
          await assert.rejects(
            service!.delete({
              options: { streamIdentifier: options.streamIdentifier, any: {} },
            }),
            { code: status.OUT_OF_RANGE },
          );
          const counter = await db
            .collection<{ _id: string; value: Long; lifecycleEpoch: Long }>(
              'counters',
            )
            .findOne({ _id: 'global' } as Document, { promoteLongs: false });

          assert.equal(counter!.lifecycleEpoch.toString(), String(max));
          assert.equal(
            (await db
              .collection('streams')
              .findOne({ _id: stream } as Document))!.deleted,
            false,
          );
        },
      );
    } finally {
      try {
        await service?.onModuleDestroy();
        await client?.close();
      } finally {
        await container.stop({ timeout: 10000 });
        process.env = previous;
      }
    }
  },
);
