import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import { GenericContainer, Wait } from 'testcontainers';
import { Binary, MongoClient } from 'mongodb';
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
import * as authorization from '../../src/mongodb/mongodb-write-authorization';
import { toBuffer } from '../../src/mongodb/mongodb-values';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { getFreePort } from '../util/get-free-port';

void test(
  'native TLS Mongo write ACL revocation fences a paused append',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    const dir = mkdtempSync(
      join(process.env.TMPDIR ?? '/tmp', 'mongo-disable-'),
    );
    const ca = join(dir, 'cert.pem');
    const key = join(dir, 'key.pem');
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
          'subjectAltName=DNS:localhost',
          '-keyout',
          key,
          '-out',
          ca,
        ],
        { stdio: 'ignore' },
      );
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
        MONGODB_DATABASE: 'acl_race',
        NODE_ENV: 'test',
        EXPERIMENTAL_USER_MANAGEMENT: 'false',
        MONGODB_TEST_USER_MANAGEMENT: 'true',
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
      backend = new MongoEventStoreService(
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
      const certificate = readFileSync(ca);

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
      // This is an isolated test-flag reference, not a supported public mode.
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );
      const admin = { username: 'admin', password: 'secret' };
      const writer = { username: 'writer', password: 'secret' };
      const client = sdk;

      await client.appendToStream(
        'race',
        jsonEvent({ type: 'seed', data: {} }),
        { credentials: admin, deadline: 5000 },
      );
      await client.setStreamMetadata(
        'race',
        { acl: { writeRoles: ['writers'] } },
        { credentials: admin, deadline: 5000 },
      );
      const write = (id: string) =>
        client.appendToStream(
          'race',
          jsonEvent({ id, type: 'race', data: { id } }),
          { credentials: writer, deadline: 15000 },
        );
      const count = (id: string) =>
        db
          .collection('stream_events')
          .countDocuments({ streamName: 'race', eventId: id });

      const run = async (mode: 'unchanged' | 'retained' | 'revoked') => {
        let release!: () => void;
        let reached!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const entered = new Promise<void>((resolve) => {
          reached = resolve;
        });
        // One writer request is in flight; this process-local gate makes no
        // claim about cross-process fencing or replica-set failover.
        const originalAuthorize = authorization.authorizeMongoAppend;
        let attempts = 0;
        let decisions = 0;
        let pausedSession = '';
        let pausedTxn = '';
        const commands = new Map<
          number,
          { session: string; txn: string; name: string }
        >();
        const failures: {
          session: string;
          txn: string;
          name: string;
          code?: number;
        }[] = [];

        const started = (event: import('mongodb').CommandStartedEvent) => {
          if (event.command.lsid && event.command.txnNumber !== undefined) {
            commands.set(event.requestId, {
              session: JSON.stringify(event.command.lsid),
              txn: String(event.command.txnNumber as unknown),
              name: event.commandName,
            });
          }
        };

        const failed = (event: import('mongodb').CommandFailedEvent) => {
          const command = commands.get(event.requestId);

          if (command) {
            failures.push({
              ...command,
              code: (event.failure as { code?: number }).code,
            });
          }
        };

        mongo!.on('commandStarted', started);
        mongo!.on('commandFailed', failed);
        Object.defineProperty(authorization, 'authorizeMongoAppend', {
          configurable: true,
          writable: true,
          value: async (...args: Parameters<typeof originalAuthorize>) => {
            const target =
              args[3] === 'race' && args[4]?.get('authorization').length;

            if (target) {
              attempts++;
            }

            await originalAuthorize(...args);

            if (target) {
              decisions++;

              if (decisions === 1) {
                pausedSession = JSON.stringify(args[2].id);
                pausedTxn = args[2].serverSession.txnNumber.toString();
                reached();
                await gate;
              }
            }
          },
        });
        const id = randomUUID();
        const outcome = write(id).then(
          () => ({ ok: true as const }),
          (error: unknown) => ({ ok: false as const, error }),
        );

        try {
          await Promise.race([
            entered,
            new Promise<never>((_, reject) => {
              const timer = setTimeout(
                () => reject(new Error('ACL snapshot gate not reached')),
                8000,
              );

              timer.unref();
            }),
          ]);
          assert.equal(attempts, 1);
          assert.equal(decisions, 1);
          assert.ok(
            [...commands.values()].some(
              (c) => c.session === pausedSession && c.txn === pausedTxn,
            ),
            'authorization belongs to a server-observed transaction',
          );
          assert.ok(
            ![...commands.values()].some(
              (c) =>
                c.session === pausedSession &&
                c.txn === pausedTxn &&
                c.name === 'findAndModify',
            ),
            'writer is paused before the counter mutation',
          );

          if (mode !== 'unchanged') {
            // setStreamMetadata takes the canonical parent; it writes $$race.
            const revoker = KurrentDBClient.connectionString(
              `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
            );

            try {
              await revoker
                .setStreamMetadata(
                  'race',
                  {
                    acl: {
                      writeRoles: mode === 'revoked' ? ['other'] : ['writers'],
                    },
                  },
                  { credentials: admin, deadline: 10000 },
                )
                .catch((error: unknown) => {
                  throw new Error('revocation append failed', { cause: error });
                });
              const row = await db
                .collection<{ data: Binary | Buffer }>('stream_events')
                .findOne(
                  { streamName: '$$race' },
                  { sort: { revision: -1 }, promoteBuffers: true },
                );

              assert.ok(
                row,
                'revocation metadata event committed on canonical parent',
              );
              assert.deepEqual(
                (
                  JSON.parse(toBuffer(row.data).toString()) as {
                    $acl: { $w: string[] };
                  }
                ).$acl.$w,
                mode === 'revoked' ? ['other'] : ['writers'],
              );
            } finally {
              await revoker.dispose();
            }
          }

          release();
          const result = await outcome;

          if (mode !== 'unchanged') {
            assert.ok(
              failures.some(
                (f) =>
                  f.session === pausedSession &&
                  f.txn === pausedTxn &&
                  f.name === 'findAndModify' &&
                  f.code === 112,
              ),
              `expected counter write conflict on paused transaction: ${JSON.stringify(failures)}`,
            );
            assert.ok(
              attempts >= 2,
              'complete authorization reruns after conflict',
            );
          }

          if (mode === 'revoked') {
            assert.equal(result.ok, false, 'revoked writer must be denied');

            if (!result.ok) {
              assert.ok(
                result.error instanceof AccessDeniedError,
                'SDK maps PERMISSION_DENIED to AccessDeniedError',
              );
            }

            assert.equal(decisions, 1, 'retried authorization denied');
            assert.equal(await count(id), 0);
          } else {
            assert.equal(result.ok, true, 'authorized ACL permits append');

            if (mode === 'retained') {
              assert.ok(decisions >= 2, 'retained ACL is reauthorized');
            }

            assert.equal(await count(id), 1);
          }
        } finally {
          release();
          Object.defineProperty(authorization, 'authorizeMongoAppend', {
            configurable: true,
            writable: true,
            value: originalAuthorize,
          });
          mongo!.off('commandStarted', started);
          mongo!.off('commandFailed', failed);
          await outcome;
        }
      };

      await run('unchanged');
      await run('retained');
      await run('revoked');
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
