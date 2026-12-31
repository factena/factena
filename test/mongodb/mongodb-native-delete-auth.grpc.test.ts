import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { createDeleteAuthTls } from './mongodb-native-delete-tls-helper';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient, Binary } from 'mongodb';
import { toBuffer } from '../../src/mongodb/mongodb-values';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoNativeWrite } from '../../src/mongodb/mongodb-native-write';
import * as authorization from '../../src/mongodb/mongodb-write-authorization';
import { MongoSecurityState } from '../../src/mongodb/mongodb-security-state';
import { AppModule } from '../../src/app.module';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { assertLegacySettingsAuthorized } from './mongodb-legacy-settings-auth-helper';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { mongoTestWriteAuthEnabled } from '../../src/mongodb/mongodb-test-write-auth';
import { getFreePort } from '../util/get-free-port';

function grpcCode(error: unknown): number | undefined {
  const e = error as { code?: number; getError?: () => { code?: number } };

  return e.getError?.()?.code ?? e.code;
}

void test(
  'native delete ACL permits exact-revision lifecycle mutations over verified TLS',
  { timeout: 120000 },
  async (t) => {
    const envKeys = [
      'EVENT_STORE_BACKEND',
      'MONGODB_URI',
      'MONGODB_DATABASE',
      'NODE_ENV',
      'EXPERIMENTAL_USER_MANAGEMENT',
      'EXPERIMENTAL_READ_AUTH',
      'MONGODB_TEST_USER_MANAGEMENT',
      'MONGODB_TEST_WRITE_AUTH',
      'MONGODB_TEST_WRITE_FENCE',
      'EXPERIMENTAL_WRITE_AUTH',
      'MONGODB_EXPERIMENTAL_GROUP_COMMIT',
      'MONGODB_UNSAFE_ENABLE_SCAVENGE',
    ] as const;
    const old = new Map(envKeys.map((key) => [key, process.env[key]]));
    const dir = mkdtempSync(
      join(process.env.TMPDIR ?? '/tmp', 'mongo-delete-auth-'),
    );
    const ca = join(dir, 'cert.pem');
    const key = join(dir, 'key.pem');
    const caKey = join(dir, 'ca-key.pem');
    const serverCert = join(dir, 'server.pem');
    const csr = join(dir, 'server.csr');
    let container: Awaited<ReturnType<GenericContainer['start']>> | undefined;
    let mongo: MongoClient | undefined;
    let infrastructure: MongoInfrastructureService | undefined;
    let backend: MongoEventStoreService | undefined;
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    let sdk: KurrentDBClient | undefined;
    let independent: MongoClient | undefined;
    let testError: unknown;
    let testFailed = false;

    try {
      createDeleteAuthTls(ca, caKey, key, csr, serverCert);
      container = await new GenericContainer(
        'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4',
      )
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

      assert.equal(init.exitCode, 0);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true&monitorCommands=true&serverSelectionTimeoutMS=5000`;

      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: uri,
        MONGODB_DATABASE: 'delete_auth',
        NODE_ENV: 'test',
        EXPERIMENTAL_USER_MANAGEMENT: 'false',
        EXPERIMENTAL_READ_AUTH: 'false',
        MONGODB_TEST_USER_MANAGEMENT: 'false',
        MONGODB_TEST_WRITE_AUTH: 'false',
        MONGODB_TEST_WRITE_FENCE: 'false',
        EXPERIMENTAL_WRITE_AUTH: 'false',
        MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
        MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
      });
      assert.equal(mongoTestWriteAuthEnabled(), false);
      assert.throws(
        () =>
          validatePublicSecurityConfiguration({
            SECURITY_MODE: 'mongodb-secure',
          }),
        /Invalid SECURITY_MODE/,
      );
      infrastructure = new MongoInfrastructureService(uri, 'delete_auth');
      mongo = infrastructure.getClient();
      await mongo.connect();
      const db = mongo.db('delete_auth');
      const salt = Buffer.alloc(16, 9);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertMany([
          {
            _id: 'admin',
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups: ['$admins'],
          },
          {
            _id: 'writer',
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups: ['writers'],
          },
          {
            _id: 'deleter',
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups: ['deleters'],
          },
          {
            _id: 'disabled',
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: true,
            groups: ['deleters'],
          },
        ]);
      backend = new MongoEventStoreService(
        new MongoNativeWrite(mongo, 'delete_auth'),
        infrastructure,
      );
      const module = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(EVENT_STORE_BACKEND)
        .useValue(backend)
        .overrideProvider(PRINCIPAL_SERVICE)
        .useValue(new MongoPrincipalService(mongo, 'delete_auth'))
        .compile();

      const port = await getFreePort();

      // The paths are generated inside this fixture's private temporary directory.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const serverKey = readFileSync(key);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const certificate = readFileSync(serverCert);

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: [
            'event_store.client.streams',
            'event_store.client.server_features',
            'event_store.client.users',
          ],
          protoPath: [
            'proto/Grpc/streams.proto',
            'proto/Grpc/serverfeatures.proto',
            'proto/Grpc/users.proto',
          ],
          loader: { includeDirs: ['proto/Grpc'] },
          credentials: grpc.ServerCredentials.createSsl(
            null,
            [{ private_key: serverKey, cert_chain: certificate }],
            false,
          ),
        },
      });
      await app.listen();
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );
      independent = new MongoClient(uri);
      await independent.connect();

      {
        const raw = independent.db('delete_auth');
        const admin = { username: 'admin', password: 'secret' };
        const writer = { username: 'writer', password: 'secret' };
        const deleter = { username: 'deleter', password: 'secret' };
        const invalid = [
          { username: 'deleter', password: 'wrong' },
          { username: 'missing', password: 'secret' },
          { username: 'disabled', password: 'secret' },
        ];
        const client = sdk;

        await t.test(
          'write ACL distinguishes writer from deleter',
          async () => {
            const stream = `write-control-${randomUUID()}`;

            await client.appendToStream(
              stream,
              jsonEvent({ type: 'seed', data: {} }),
              { credentials: admin, deadline: 5000 },
            );
            await client.setStreamMetadata(
              stream,
              { acl: { writeRoles: ['writers'], deleteRoles: ['deleters'] } },
              { credentials: admin, deadline: 5000 },
            );
            await client.appendToStream(
              stream,
              jsonEvent({ type: 'writer-allowed', data: {} }),
              { credentials: writer, deadline: 5000 },
            );
            const forbidden = randomUUID();

            await assert.rejects(
              () =>
                client.appendToStream(
                  stream,
                  jsonEvent({
                    id: forbidden,
                    type: 'deleter-denied',
                    data: {},
                  }),
                  { credentials: deleter, deadline: 5000 },
                ),
              (error: unknown) =>
                (error as { type?: string }).type === 'access-denied' &&
                grpcCode(error) === grpc.status.PERMISSION_DENIED,
            );
            assert.equal(
              await raw
                .collection('stream_events')
                .countDocuments({ streamName: stream, eventId: forbidden }),
              0,
            );
          },
        );

        await client.appendToStream(
          '$settings',
          jsonEvent({ type: '$settings', data: {} }),
          { credentials: admin, deadline: 5000 },
        );
        await client.setStreamMetadata(
          'metadata-target',
          { acl: { deleteRoles: ['deleters'] } },
          { credentials: admin, deadline: 5000 },
        );

        await t.test(
          'legacy test-auth permits authorized settings lifecycle authorization',
          () => assertLegacySettingsAuthorized(mongo!, db),
        );

        for (const operation of ['tombstone', 'delete'] as const) {
          for (const target of [
            '$settings',
            '$$metadata-target',
            '$system-target',
          ] as const) {
            await t.test(
              `${operation}: reject lifecycle of ${target}`,
              async () => {
                const snapshot = async () => ({
                  streams: await raw
                    .collection('streams')
                    .find({
                      _id: { $in: ['$settings', '$$metadata-target', target] },
                    } as never)
                    .sort({ _id: 1 })
                    .toArray(),
                  events: await raw
                    .collection('stream_events')
                    .find({
                      streamName: {
                        $in: ['$settings', '$$metadata-target', target],
                      },
                    })
                    .sort({ _id: 1 })
                    .toArray(),
                  counters: await raw
                    .collection('counters')
                    .find()
                    .sort({ _id: 1 })
                    .toArray(),
                });
                const before = await snapshot();

                assert.ok(
                  before.streams.some(
                    (stream) => String(stream._id) === '$settings',
                  ),
                );
                const options = { credentials: admin, deadline: 5000 };

                await assert.rejects(
                  () =>
                    operation === 'delete'
                      ? client.deleteStream(target, options)
                      : client.tombstoneStream(target, options),
                  (error: unknown) =>
                    grpcCode(error) ===
                    (target.startsWith('$$')
                      ? grpc.status.UNIMPLEMENTED
                      : grpc.status.PERMISSION_DENIED),
                );
                assert.deepEqual(await snapshot(), before);
                const id = randomUUID();

                await client.appendToStream(
                  `after-denial-${id}`,
                  jsonEvent({ id, type: 'after-denial', data: {} }),
                  options,
                );
                assert.equal(
                  await raw
                    .collection('stream_events')
                    .countDocuments({ eventId: id }),
                  1,
                );
              },
            );
          }
        }

        for (const operation of ['delete', 'tombstone'] as const) {
          for (const mode of [
            'unchanged',
            'acl-revoked',
            'membership-revoked',
          ] as const) {
            await t.test(
              `${operation}: ${mode} while authorization is paused`,
              async () => {
                const stream = `race-${randomUUID()}`;

                await client.appendToStream(
                  stream,
                  jsonEvent({ type: 'seed', data: {} }),
                  { credentials: admin, deadline: 5000 },
                );
                await client.setStreamMetadata(
                  stream,
                  { acl: { deleteRoles: ['deleters'] } },
                  { credentials: admin, deadline: 5000 },
                );
                const original = authorization.authorizeMongoAppend;
                let release!: () => void;
                let reached!: () => void;
                const gate = new Promise<void>((resolve) => {
                  release = resolve;
                });
                const entered = new Promise<void>((resolve) => {
                  reached = resolve;
                });
                let attempts = 0;

                Object.defineProperty(authorization, 'authorizeMongoAppend', {
                  configurable: true,
                  writable: true,
                  value: async (...args: Parameters<typeof original>) => {
                    const target = args[3] === stream && args[5] === 'delete';

                    if (target) {
                      attempts++;
                    }

                    await original(...args);

                    if (target && attempts === 1) {
                      reached();
                      await gate;
                    }
                  },
                });
                const options = {
                  credentials: deleter,
                  expectedRevision: 0n,
                  deadline: 15000,
                };
                const outcome = (
                  operation === 'delete'
                    ? client.deleteStream(stream, options)
                    : client.tombstoneStream(stream, options)
                ).then(
                  () => ({ ok: true as const }),
                  (error: unknown) => ({ ok: false as const, error }),
                );

                try {
                  await Promise.race([
                    entered,
                    new Promise<never>((_, reject) => {
                      const timer = setTimeout(
                        () =>
                          reject(
                            new Error('delete authorization gate not reached'),
                          ),
                        8000,
                      );

                      timer.unref();
                    }),
                  ]);

                  if (mode === 'acl-revoked') {
                    await client.setStreamMetadata(
                      stream,
                      { acl: { deleteRoles: ['other'] } },
                      { credentials: admin, deadline: 5000 },
                    );
                  } else if (mode === 'membership-revoked') {
                    process.env.MONGODB_TEST_WRITE_FENCE = 'true';
                    await new MongoSecurityState(
                      mongo!,
                      'delete_auth',
                    ).setGroups('deleter', ['other']);
                    process.env.MONGODB_TEST_WRITE_FENCE = 'false';
                  }

                  const snapshot = async () => ({
                    streams: await raw
                      .collection('streams')
                      .find({ _id: { $in: [stream, `$$${stream}`] } } as never)
                      .sort({ _id: 1 })
                      .toArray(),
                    events: await raw
                      .collection('stream_events')
                      .find({ streamName: { $in: [stream, `$$${stream}`] } })
                      .sort({ _id: 1 })
                      .toArray(),
                    counters: await raw
                      .collection('counters')
                      .find()
                      .sort({ _id: 1 })
                      .toArray(),
                  });
                  const beforeRelease = await snapshot();

                  release();
                  const result = await outcome;

                  if (mode === 'unchanged') {
                    assert.equal(result.ok, true);
                  } else {
                    assert.equal(result.ok, false);

                    if (!result.ok) {
                      assert.equal(
                        grpcCode(result.error),
                        grpc.status.PERMISSION_DENIED,
                      );
                    }

                    assert.ok(
                      attempts >= 2,
                      'retry must reauthenticate and reauthorize',
                    );
                    assert.deepEqual(await snapshot(), beforeRelease);
                    const state = await raw
                      .collection('streams')
                      .findOne({ _id: stream } as never);

                    assert.notEqual(state?.deleted, true);
                    assert.notEqual(state?.tombstoned, true);
                    assert.equal(
                      await raw.collection('stream_events').countDocuments({
                        streamName: stream,
                        'metadata.type': '$streamDeleted',
                      }),
                      0,
                    );
                  }
                } finally {
                  release();
                  await outcome;
                  Object.defineProperty(authorization, 'authorizeMongoAppend', {
                    configurable: true,
                    writable: true,
                    value: original,
                  });

                  if (mode === 'membership-revoked') {
                    process.env.MONGODB_TEST_WRITE_FENCE = 'true';
                    await new MongoSecurityState(
                      mongo!,
                      'delete_auth',
                    ).setGroups('deleter', ['deleters']);
                    process.env.MONGODB_TEST_WRITE_FENCE = 'false';
                  }
                }
              },
            );
          }
        }

        for (const operation of ['delete', 'tombstone'] as const) {
          for (const scenario of [
            'allowed',
            'writer-denied',
            'invalid-password',
            'unknown-user',
            'disabled-user',
            'wrong-revision',
          ] as const) {
            await t.test(`${operation}: ${scenario}`, async () => {
              const stream = `lifecycle-${randomUUID()}`;
              const id = randomUUID();

              await client.appendToStream(
                stream,
                jsonEvent({ id, type: 'seed', data: { id } }),
                { credentials: admin, deadline: 5000 },
              );
              await client.setStreamMetadata(
                stream,
                { acl: { writeRoles: ['writers'], deleteRoles: ['deleters'] } },
                { credentials: admin, deadline: 5000 },
              );
              const metadata = await raw.collection('stream_events').findOne({
                streamName: `$$${stream}`,
                'metadata.type': '$metadata',
              });

              assert.ok(metadata, 'ACL metadata must exist before mutation');
              const body = JSON.parse(
                toBuffer(metadata.data as Binary | Buffer).toString(),
              ) as { $acl: { $w: string[]; $d: string[] } };

              assert.deepEqual(body.$acl.$w, ['writers']);
              assert.deepEqual(body.$acl.$d, ['deleters']);
              const before = await raw
                .collection('streams')
                .findOne({ _id: stream } as never);
              const snapshot = async () => ({
                streams: await raw
                  .collection('streams')
                  .find({ _id: { $in: [stream, `$$${stream}`] } } as never)
                  .sort({ _id: 1 })
                  .toArray(),
                events: await raw
                  .collection('stream_events')
                  .find({ streamName: { $in: [stream, `$$${stream}`] } })
                  .sort({ _id: 1 })
                  .toArray(),
                counters: await raw
                  .collection('counters')
                  .find()
                  .sort({ _id: 1 })
                  .toArray(),
              });
              const beforeSnapshot = await snapshot();

              assert.ok(before);
              assert.equal(
                beforeSnapshot.events.filter(
                  (event) => event.streamName === stream,
                ).length,
                1,
              );
              const credential =
                scenario === 'writer-denied'
                  ? writer
                  : scenario === 'invalid-password'
                    ? invalid[0]
                    : scenario === 'unknown-user'
                      ? invalid[1]
                      : scenario === 'disabled-user'
                        ? invalid[2]
                        : deleter;
              const options = {
                credentials: credential,
                expectedRevision: scenario === 'wrong-revision' ? 1n : 0n,
                deadline: 5000,
              };
              const invoke = () =>
                operation === 'delete'
                  ? client.deleteStream(stream, options)
                  : client.tombstoneStream(stream, options);

              if (scenario === 'allowed') {
                await invoke();
                const state = await raw
                  .collection('streams')
                  .findOne({ _id: stream } as never);

                assert.ok(state);
                assert.equal(
                  operation === 'delete' ? state.deleted : state.tombstoned,
                  true,
                );
                assert.equal(
                  await raw.collection('stream_events').countDocuments({
                    streamName: stream,
                    'metadata.type': '$streamDeleted',
                  }),
                  operation === 'tombstone' ? 1 : 0,
                );
                // Native reads remain unavailable; inspect persisted state and SDK
                // append behavior instead of interpreting a read failure as deletion.
                const replacement = randomUUID();

                if (operation === 'delete') {
                  await client.appendToStream(
                    stream,
                    jsonEvent({ id: replacement, type: 'recreated', data: {} }),
                    { credentials: admin, deadline: 5000 },
                  );
                  const recreated = await raw
                    .collection('streams')
                    .findOne({ _id: stream } as never);

                  assert.equal(recreated?.deleted, false);
                  assert.equal(
                    await raw.collection('stream_events').countDocuments({
                      streamName: stream,
                      eventId: replacement,
                    }),
                    1,
                  );
                } else {
                  await assert.rejects(
                    () =>
                      client.appendToStream(
                        stream,
                        jsonEvent({
                          id: replacement,
                          type: 'after-tombstone',
                          data: {},
                        }),
                        { credentials: admin, deadline: 5000 },
                      ),
                    (error: unknown) =>
                      (error as { type?: string }).type === 'stream-deleted',
                  );
                  assert.equal(
                    await raw
                      .collection('stream_events')
                      .countDocuments({ eventId: replacement }),
                    0,
                  );
                }
              } else {
                await assert.rejects(invoke, (error: unknown) => {
                  const e = error as { type?: string };

                  if (scenario === 'writer-denied') {
                    return (
                      e.type === 'access-denied' &&
                      grpcCode(error) === grpc.status.PERMISSION_DENIED
                    );
                  }

                  if (scenario === 'wrong-revision') {
                    return e.type === 'wrong-expected-version';
                  }

                  return grpcCode(error) === grpc.status.UNAUTHENTICATED;
                });
                assert.deepEqual(await snapshot(), beforeSnapshot);
              }
            });
          }
        }
      }
    } catch (error) {
      testFailed = true;
      testError = error;
    }

    {
      const errors: unknown[] = [];

      const cleanup = async (
        label: string,
        action: () => void | Promise<unknown>,
      ) => {
        try {
          await action();
        } catch (error) {
          errors.push(new Error(`Cleanup failed: ${label}`, { cause: error }));
        }
      };

      await cleanup('independent Mongo client', () => independent?.close());
      await cleanup('SDK', () => sdk?.dispose());
      await cleanup('application', () => app?.close());
      await cleanup('backend shutdown', () => backend?.onModuleDestroy());
      await cleanup('backend drain', () => backend?.whenDrainConfirmed());
      await cleanup('infrastructure', () => infrastructure?.close());
      await cleanup('container', () => container?.stop());
      await cleanup('environment', () => {
        for (const [key, value] of old) {
          if (value === undefined) {
            delete process.env[key];
          } else {
            process.env[key] = value;
          }
        }
      });
      await cleanup('temporary credentials', () =>
        rmSync(dir, { recursive: true, force: true }),
      );

      if (testFailed && errors.length) {
        throw new AggregateError(
          [testError, ...errors],
          'Test and cleanup failed',
        );
      }

      if (testFailed) {
        throw testError;
      }

      if (errors.length) {
        throw new AggregateError(errors, 'Cleanup failed');
      }
    }
  },
);
