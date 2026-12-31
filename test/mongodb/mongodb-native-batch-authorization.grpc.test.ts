import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  AccessDeniedError,
  KurrentDBClient,
  jsonEvent,
} from '@kurrent/kurrentdb-client';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoNativeWrite } from '../../src/mongodb/mongodb-native-write';
import { AppModule } from '../../src/app.module';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { getFreePort } from '../util/get-free-port';

void test(
  'native default-credential SDK negotiates authorized BatchAppend',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    const dir = mkdtempSync(
      join(process.env.TMPDIR ?? '/tmp', 'mongo-disable-'),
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

    try {
      execFileSync(
        'openssl',
        [
          'req',
          '-x509',
          '-newkey',
          'rsa:2048',
          '-nodes',
          '-days',
          '1',
          '-subj',
          '/CN=localhost',
          '-addext',
          'subjectAltName=DNS:localhost,IP:127.0.0.1',
          '-keyout',
          caKey,
          '-out',
          ca,
        ],
        { stdio: 'ignore' },
      );
      // The Rust SDK rejects a CA certificate used directly as a server cert.
      execFileSync(
        'openssl',
        [
          'req',
          '-new',
          '-newkey',
          'rsa:2048',
          '-nodes',
          '-subj',
          '/CN=localhost',
          '-addext',
          'subjectAltName=DNS:localhost',
          '-keyout',
          key,
          '-out',
          csr,
        ],
        { stdio: 'ignore' },
      );
      execFileSync(
        'openssl',
        [
          'x509',
          '-req',
          '-in',
          csr,
          '-CA',
          ca,
          '-CAkey',
          caKey,
          '-CAcreateserial',
          '-days',
          '1',
          '-copy_extensions',
          'copy',
          '-out',
          serverCert,
        ],
        { stdio: 'ignore' },
      );
      container = await new GenericContainer(
        'mongo@sha256:8bb4442761a63a8dda452744082cdac9644b429807eb977b42324a63cef59ca4',
      )
        .withCommand([
          'mongod',
          '--replSet',
          'rs0',
          '--bind_ip_all',
          '--setParameter',
          'enableTestCommands=1',
        ])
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
        MONGODB_DATABASE: 'acl_race',
        NODE_ENV: 'test',
        EXPERIMENTAL_USER_MANAGEMENT: 'false',
        EXPERIMENTAL_READ_AUTH: 'false',
        MONGODB_TEST_USER_MANAGEMENT: 'false',
        MONGODB_TEST_WRITE_AUTH: 'false',
        EXPERIMENTAL_WRITE_AUTH: 'false',
      });
      assert.throws(
        () =>
          validatePublicSecurityConfiguration({
            SECURITY_MODE: 'mongodb-secure',
          }),
        /Invalid SECURITY_MODE/,
      );
      infrastructure = new MongoInfrastructureService(uri, 'acl_race');
      mongo = infrastructure.getClient();
      await mongo.connect();
      const db = mongo.db('acl_race');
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
        ]);
      let batchCalls = 0;

      class ObservedBackend extends MongoEventStoreService {
        override async batchAppend(
          ...args: Parameters<MongoEventStoreService['batchAppend']>
        ) {
          batchCalls++;

          return super.batchAppend(...args);
        }
      }

      backend = new ObservedBackend(
        new MongoNativeWrite(mongo, 'acl_race'),
        infrastructure,
      );
      const module = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(EVENT_STORE_BACKEND)
        .useValue(backend)
        .overrideProvider(PRINCIPAL_SERVICE)
        .useValue(new MongoPrincipalService(mongo, 'acl_race'))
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
        `kurrentdb://writer:secret@localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );
      const id = 'a4d48a72-d254-4e31-b336-cf046401a025';

      await sdk.appendToStream(
        'authorized',
        jsonEvent({ id, type: 'test', data: { ok: true } }),
        { deadline: 5000 },
      );
      assert.ok(batchCalls > 0, 'official SDK must use real BatchAppend RPC');
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'authorized', eventId: id }),
        1,
      );
      const admin = KurrentDBClient.connectionString(
        `kurrentdb://admin:secret@localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );

      try {
        await admin.setStreamMetadata(
          'denied',
          { acl: { writeRoles: ['other'] } },
          { deadline: 5000 },
        );
        const deniedId = randomUUID();

        await assert.rejects(
          () =>
            sdk!.appendToStream(
              'denied',
              jsonEvent({ id: deniedId, type: 'test', data: {} }),
              { deadline: 5000 },
            ),
          AccessDeniedError,
        );
        assert.equal(
          await db
            .collection('stream_events')
            .countDocuments({ streamName: 'denied', eventId: deniedId }),
          0,
        );

        const def = protoLoader.loadSync('proto/Grpc/streams.proto', {
          includeDirs: ['proto/Grpc'],
        });
        const schema = def[
          'event_store.client.streams.Streams'
        ] as grpc.ServiceDefinition;
        const Raw = grpc.makeGenericClientConstructor(schema, 'Streams');
        // The CA path is created within this fixture's private directory.
        // oxlint-disable-next-line security/detect-non-literal-fs-filename
        const caCertificate = readFileSync(ca);
        const rawClient = new Raw(
          `localhost:${port}`,
          grpc.credentials.createSsl(caCertificate),
        );

        type Response = {
          correlationId?: { string?: string };
          success?: object;
          error?: { code?: number };
        };

        const send = async (
          credentials: string | undefined,
          names: string[],
        ) => {
          const metadata = new grpc.Metadata();

          if (credentials) {
            metadata.set(
              'authorization',
              `Basic ${Buffer.from(credentials).toString('base64')}`,
            );
          }

          const ids = names.map(() => randomUUID());
          const eventIds = names.map(() => randomUUID());
          const result = await new Promise<{
            responses: Response[];
            code: number;
          }>((resolve) => {
            const responses: Response[] = [];
            const call = rawClient.makeBidiStreamRequest(
              '/event_store.client.streams.Streams/BatchAppend',
              schema.BatchAppend.requestSerialize,
              schema.BatchAppend.responseDeserialize,
              metadata,
              { deadline: Date.now() + 20000 },
            );

            call.on('data', (response: Response) => responses.push(response));
            call.on('error', () => {});
            call.on('status', (status: grpc.StatusObject) =>
              resolve({ responses, code: status.code }),
            );
            names.forEach((name, i) =>
              call.write({
                correlationId: { string: ids[i] },
                options: {
                  streamIdentifier: { streamName: Buffer.from(name) },
                  any: {},
                },
                proposedMessages: [
                  {
                    id: { string: eventIds[i] },
                    metadata: {
                      type: 'batch',
                      'content-type': 'application/json',
                    },
                    data: Buffer.from('{}'),
                  },
                ],
                isFinal: true,
              }),
            );
            call.end();
          });

          return { ...result, ids, eventIds };
        };

        try {
          const forbidden = '$native-batch-forbidden';
          const invalid = await send('writer:wrong', [forbidden]);

          assert.equal(
            await db.collection('stream_events').countDocuments({
              streamName: forbidden,
              eventId: invalid.eventIds[0],
            }),
            0,
          );
          assert.equal(invalid.code, grpc.status.UNAUTHENTICATED);
          assert.equal(invalid.responses.length, 0);

          const prohibited = await send('writer:secret', [forbidden]);

          assert.equal(
            await db.collection('stream_events').countDocuments({
              streamName: forbidden,
              eventId: prohibited.eventIds[0],
            }),
            0,
          );
          assert.equal(prohibited.code, grpc.status.OK);
          assert.equal(prohibited.responses.length, 1);
          assert.equal(
            prohibited.responses[0].correlationId?.string,
            prohibited.ids[0],
          );
          assert.equal(
            prohibited.responses[0].error?.code,
            grpc.status.PERMISSION_DENIED,
          );

          const mixed = await send('writer:secret', ['denied', 'authorized']);

          assert.equal(mixed.code, grpc.status.OK);
          assert.equal(mixed.responses.length, 2);

          for (const [i, correlation] of mixed.ids.entries()) {
            const response = mixed.responses.find(
              (r) => r.correlationId?.string === correlation,
            );

            assert.ok(response);

            if (i === 1) {
              assert.ok(response.success);
            } else {
              assert.equal(response.error?.code, grpc.status.PERMISSION_DENIED);
            }

            assert.equal(
              await db
                .collection('stream_events')
                .countDocuments({ eventId: mixed.eventIds[i] }),
              i === 1 ? 1 : 0,
            );
          }

          async function verifyAclRaces(mongo: MongoClient) {
            for (const mode of ['unchanged', 'retained', 'revoked'] as const) {
              await admin.setStreamMetadata(
                'race',
                { acl: { writeRoles: ['writers'] } },
                { deadline: 5000 },
              );
              const started = new Map<
                number,
                { session: string; txn: string }
              >();
              const failed: { session: string; txn: string; code?: number }[] =
                [];
              const authReads: { session: string; txn: string }[] = [];

              const onStart = (
                event: import('mongodb').CommandStartedEvent,
              ) => {
                if (
                  event.commandName === 'find' &&
                  event.command.find === 'adapter_auth_users' &&
                  event.command.lsid &&
                  event.command.txnNumber !== undefined
                ) {
                  authReads.push({
                    session: JSON.stringify(event.command.lsid),
                    txn: String(event.command.txnNumber as unknown),
                  });
                }

                if (
                  event.commandName === 'findAndModify' &&
                  event.command.lsid &&
                  event.command.txnNumber !== undefined
                ) {
                  started.set(event.requestId, {
                    session: JSON.stringify(event.command.lsid),
                    txn: String(event.command.txnNumber as unknown),
                  });
                }
              };

              const onFail = (event: import('mongodb').CommandFailedEvent) => {
                const command = started.get(event.requestId);

                if (command) {
                  failed.push({
                    ...command,
                    code: (event.failure as { code?: number }).code,
                  });
                }
              };

              mongo.on('commandStarted', onStart);
              mongo.on('commandFailed', onFail);
              let pending: ReturnType<typeof send> | undefined;

              try {
                // Block exactly one server-side counter command after authorization.
                // The finite block releases even if the test fails; waitForFailPoint
                // confirms the server received it before the separate ACL update.
                const configured = (await db.admin().command({
                  configureFailPoint: 'failCommand',
                  mode: { times: 1 },
                  data: {
                    failCommands: ['findAndModify'],
                    blockConnection: true,
                    blockTimeMS: 6000,
                  },
                })) as { count: number };

                pending = send('writer:secret', ['race']);
                await db.admin().command({
                  waitForFailPoint: 'failCommand',
                  timesEntered: configured.count + 1,
                  maxTimeMS: 5000,
                });
                assert.equal(
                  started.size,
                  1,
                  'writer reached counter after successful authorization',
                );
                const paused = [...started.values()][0];

                if (mode !== 'unchanged') {
                  await admin.setStreamMetadata(
                    'race',
                    {
                      acl: {
                        writeRoles:
                          mode === 'revoked' ? ['other'] : ['writers'],
                      },
                    },
                    { deadline: 5000 },
                  );
                }

                const result = await pending;

                assert.equal(result.code, grpc.status.OK);
                assert.equal(result.responses.length, 1);
                assert.equal(
                  result.responses[0].correlationId?.string,
                  result.ids[0],
                );

                if (mode === 'revoked') {
                  assert.equal(
                    result.responses[0].error?.code,
                    grpc.status.PERMISSION_DENIED,
                  );
                } else {
                  assert.ok(result.responses[0].success);
                }

                if (mode !== 'unchanged') {
                  assert.ok(
                    failed.some(
                      (f) =>
                        f.session === paused.session &&
                        f.txn === paused.txn &&
                        f.code === 112,
                    ),
                    JSON.stringify(failed),
                  );
                  assert.ok(
                    authReads.some(
                      (r) =>
                        r.session === paused.session && r.txn !== paused.txn,
                    ),
                    'retry reauthenticates in a new transaction',
                  );
                }

                assert.equal(
                  await db
                    .collection('stream_events')
                    .countDocuments({ eventId: result.eventIds[0] }),
                  mode === 'revoked' ? 0 : 1,
                );
              } finally {
                await db
                  .admin()
                  .command({ configureFailPoint: 'failCommand', mode: 'off' });
                await pending;
                mongo.off('commandStarted', onStart);
                mongo.off('commandFailed', onFail);
              }
            }
          }

          await verifyAclRaces(mongo);

          for (const credentials of [undefined, 'writer:wrong']) {
            const rejected = await send(credentials, ['authorized']);

            assert.equal(rejected.code, grpc.status.UNAUTHENTICATED);
            assert.equal(rejected.responses.length, 0);
            assert.equal(
              await db
                .collection('stream_events')
                .countDocuments({ eventId: rejected.eventIds[0] }),
              0,
            );
          }
        } finally {
          rawClient.close();
        }
      } finally {
        await admin.dispose();
      }
    } finally {
      await sdk?.dispose();
      await app?.close();

      if (backend) {
        await backend.onModuleDestroy();
        await backend.whenDrainConfirmed();
      }

      await infrastructure?.close();
      await container?.stop();
      process.env = old;
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
