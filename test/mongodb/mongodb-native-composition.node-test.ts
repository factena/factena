import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { MongoClient } from 'mongodb';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';
import { MongoNativeWrite } from '../../src/mongodb/mongodb-native-write';

void test('native composition rejects incompatible dependencies before lifecycle side effects', async () => {
  const old = { ...process.env };

  process.env.MONGODB_EXPERIMENTAL_GROUP_COMMIT = 'false';
  process.env.MONGODB_UNSAFE_ENABLE_SCAVENGE = 'false';
  const infra = new MongoInfrastructureService(
    'mongodb://localhost:27017',
    'test',
  );
  const other = new MongoInfrastructureService(
    'mongodb://localhost:27017',
    'test',
  );
  const native = new MongoNativeWrite(infra.getClient(), 'test');
  const construct = (value: unknown, service: unknown) =>
    Reflect.construct(MongoEventStoreService, [
      value,
      service,
    ]) as MongoEventStoreService;

  try {
    assert.throws(
      () => construct(Object.freeze({ ...native }), infra),
      /Invalid or incompatible/,
    );
    assert.throws(
      () => construct(native, undefined),
      /Invalid or incompatible/,
    );
    assert.throws(() => construct(undefined, infra), /Invalid or incompatible/);
    assert.throws(() => construct(native, other), /Invalid or incompatible/);
    assert.throws(
      () => construct(new MongoNativeWrite(infra.getClient(), 'other'), infra),
      /Invalid or incompatible/,
    );
    assert.throws(
      () =>
        construct(native, Object.create(MongoInfrastructureService.prototype)),
      /Invalid or incompatible/,
    );

    for (const flag of [
      'MONGODB_EXPERIMENTAL_GROUP_COMMIT',
      'MONGODB_UNSAFE_ENABLE_SCAVENGE',
    ]) {
      process.env[flag] = 'true';
      assert.throws(() => construct(native, infra), /Invalid or incompatible/);
      process.env[flag] = 'false';
    }

    const backend = new MongoEventStoreService(native, infra);
    const alternate = new MongoClient('mongodb://localhost:27017');

    infra.getClient = () => alternate;
    assert.throws(() => backend.onModuleInit(), /Invalid or incompatible/);
    await assert.rejects(
      () =>
        backend.append([
          {
            options: {
              streamIdentifier: { streamName: Buffer.from('stream') },
              any: {},
            },
          },
        ] as never),
      /Invalid or incompatible/,
    );
    Reflect.deleteProperty(infra, 'getClient');

    infra.getDatabaseName = () => 'other';
    await assert.rejects(
      () =>
        backend.append([
          {
            options: {
              streamIdentifier: { streamName: Buffer.from('stream') },
              any: {},
            },
          },
        ] as never),
      /Invalid or incompatible/,
    );
    Reflect.deleteProperty(infra, 'getDatabaseName');
    await backend.onModuleDestroy();
    await backend.whenDrainConfirmed();
    await alternate.close();
    const ordinary = new MongoEventStoreService();

    await ordinary.onModuleDestroy();
  } finally {
    process.env = old;
    await Promise.all([infra.close(), other.close()]);
  }
});
