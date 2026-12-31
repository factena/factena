import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import { GenericContainer, Wait } from 'testcontainers';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  AccessDeniedError,
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  WrongExpectedVersionError,
} from '@kurrent/kurrentdb-client';
import { AppModule } from '../../src/app.module';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';
import { MongoNativeWrite } from '../../src/mongodb/mongodb-native-write';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { getFreePort } from '../util/get-free-port';

void test(
  'native composition borrows real infrastructure and enforces write identity over TLS',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    const dir = mkdtempSync(
      join(process.env.TMPDIR ?? '/tmp', 'mongo-composition-'),
    );
    const ca = join(dir, 'cert.pem');
    const key = join(dir, 'key.pem');
    let container: Awaited<ReturnType<GenericContainer['start']>> | undefined;
    let infrastructure: MongoInfrastructureService | undefined;
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    let sdk: KurrentDBClient | undefined;
    let backend: MongoEventStoreService | undefined;
    let failure: unknown;
    let failed = false;

    try {
      // An unconfirmed drain must not trigger reaper teardown of active work.
      process.env.TESTCONTAINERS_RYUK_DISABLED = 'true';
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
        .withStartupTimeout(60000)
        .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
        .start();
      const init = await container.exec([
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      assert.equal(init.exitCode, 0);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true&serverSelectionTimeoutMS=5000`;
      const database = 'native_composition';

      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: uri,
        MONGODB_DATABASE: database,
        NODE_ENV: 'test',
        EXPERIMENTAL_USER_MANAGEMENT: 'false',
        EXPERIMENTAL_READ_AUTH: 'false',
        MONGODB_TEST_USER_MANAGEMENT: 'true',
        MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
        MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
      });
      assert.throws(
        () =>
          validatePublicSecurityConfiguration({
            SECURITY_MODE: 'mongodb-secure',
          }),
        /Invalid SECURITY_MODE/,
      );
      infrastructure = new MongoInfrastructureService(uri, database);
      const mongo = infrastructure.getClient();

      await mongo.connect();
      assert.equal(
        (await mongo.db('admin').command({ hello: 1 })).isWritablePrimary,
        true,
      );
      const db = mongo.db(database);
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
            _id: 'outsider',
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups: ['others'],
          },
        ]);

      backend = new MongoEventStoreService(
        new MongoNativeWrite(mongo, database),
        infrastructure,
      );
      const module = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(EVENT_STORE_BACKEND)
        .useValue(backend)
        .overrideProvider(PRINCIPAL_SERVICE)
        .useValue(new MongoPrincipalService(mongo, database))
        .compile();
      const port = await getFreePort();
      // Both files were created in this fixture's private temporary directory.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const privateKey = readFileSync(key);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const certChain = readFileSync(ca);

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
            [{ private_key: privateKey, cert_chain: certChain }],
            false,
          ),
        },
      });
      await app.listen();
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );
      const admin = { username: 'admin', password: 'secret' };
      const writer = { username: 'writer', password: 'secret' };
      const outsider = { username: 'outsider', password: 'secret' };

      await sdk.appendToStream(
        'composition',
        jsonEvent({ type: 'seed', data: {} }),
        { credentials: admin, deadline: 5000 },
      );
      await sdk.setStreamMetadata(
        'composition',
        { acl: { writeRoles: ['writers'] } },
        { credentials: admin, deadline: 5000 },
      );
      const id = randomUUID();
      const allowed = jsonEvent({ id, type: 'allowed', data: { id } });

      // Exact-revision retries must not create duplicates.
      await sdk.appendToStream('composition', allowed, {
        credentials: writer,
        streamState: 0n,
        deadline: 5000,
      });
      // Metadata makes numeric retries deliberately unrecognizable.
      await assert.rejects(
        () =>
          sdk!.appendToStream('composition', allowed, {
            credentials: writer,
            streamState: 0n,
            deadline: 5000,
          }),
        WrongExpectedVersionError,
      );
      const retryStream = 'composition-retry';

      await sdk.appendToStream(
        retryStream,
        jsonEvent({ type: 'seed', data: {} }),
        {
          credentials: admin,
          deadline: 5000,
        },
      );
      const retryId = randomUUID();
      const retryEvent = jsonEvent({ id: retryId, type: 'retry', data: {} });

      for (let attempt = 0; attempt < 2; attempt++) {
        await sdk.appendToStream(retryStream, retryEvent, {
          credentials: admin,
          streamState: 0n,
          deadline: 5000,
        });
      }

      assert.equal(
        await db.collection('stream_events').countDocuments({
          streamName: retryStream,
          eventId: retryId,
        }),
        1,
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'composition', eventId: id }),
        1,
      );
      const deniedId = randomUUID();

      await assert.rejects(
        () =>
          sdk!.appendToStream(
            'composition',
            jsonEvent({ id: deniedId, type: 'denied', data: {} }),
            { credentials: outsider, deadline: 5000 },
          ),
        AccessDeniedError,
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'composition', eventId: deniedId }),
        0,
      );
      const absentId = randomUUID();

      await assert.rejects(() =>
        sdk!.appendToStream(
          'uncredentialed',
          jsonEvent({ id: absentId, type: 'denied', data: {} }),
          { streamState: NO_STREAM, deadline: 5000 },
        ),
      );
      assert.equal(
        await db
          .collection('stream_events')
          .countDocuments({ streamName: 'uncredentialed', eventId: absentId }),
        0,
      );
      await sdk.dispose();
      sdk = undefined;
      await app.close();
      app = undefined;
      await backend.onModuleDestroy();
      await backend.whenDrainConfirmed();
      assert.equal(
        (await mongo.db('admin').command({ ping: 1 })).ok,
        1,
        'adapter shutdown must not close caller-owned infrastructure client',
      );
    } catch (error) {
      failed = true;
      failure = error;
    } finally {
      const errors: unknown[] = [];

      const bounded = async (label: string, work: () => unknown) => {
        let timer: ReturnType<typeof setTimeout> | undefined;

        try {
          await Promise.race([
            Promise.resolve().then(work),
            new Promise<never>((_, reject) => {
              timer = setTimeout(
                () => reject(new Error(`${label} timed out`)),
                15000,
              );
            }),
          ]);

          return true;
        } catch (error) {
          errors.push(error);

          return false;
        } finally {
          if (timer) {
            clearTimeout(timer);
          }
        }
      };

      await bounded('SDK disposal', () => sdk?.dispose());
      const appClosed = await bounded('application close', () => app?.close());

      if (backend) {
        await bounded('backend shutdown', () => backend!.onModuleDestroy());
      }

      const drained =
        !backend ||
        (await bounded('borrowed drain', () => backend!.whenDrainConfirmed()));

      if (appClosed && drained) {
        const infrastructureClosed = await bounded('infrastructure close', () =>
          infrastructure?.close(),
        );

        if (infrastructureClosed) {
          await bounded('container stop', () =>
            container?.stop({ timeout: 10000 }),
          );
        }
      } else {
        errors.push(
          new Error(
            'Retained infrastructure and container: shutdown not confirmed',
          ),
        );
      }

      process.env = old;
      rmSync(dir, { recursive: true, force: true });

      if (errors.length) {
        if (failed) {
          errors.unshift(failure);
        }

        failed = true;
        failure = new AggregateError(errors, 'fixture cleanup failed');
      }
    }

    if (failed) {
      throw failure;
    }
  },
);
