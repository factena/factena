import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { AppModule } from '../../src/app.module';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { UsersPackage } from './users-grpc-types';
import { getFreePort } from '../util/get-free-port';

void test(
  'TLS gRPC disable fences a paused authenticated Mongo append',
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
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    let sdk: KurrentDBClient | undefined;
    let users: grpc.Client | undefined;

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
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: uri,
        MONGODB_DATABASE: 'disable_race',
        NODE_ENV: 'test',
        MONGODB_TEST_WRITE_FENCE: 'true',
        MONGODB_TEST_WRITE_AUTH: 'true',
        EXPERIMENTAL_WRITE_AUTH: 'true',
        EXPERIMENTAL_READ_AUTH: 'true',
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
      mongo = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
      await mongo.connect();
      const db = mongo.db('disable_race');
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
      const module = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(PRINCIPAL_SERVICE)
        .useValue(new MongoPrincipalService(mongo, 'disable_race'))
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
      process.env.EXPERIMENTAL_USER_MANAGEMENT = 'true';
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(ca)}`,
      );
      const root = grpc.loadPackageDefinition(
        loadSync('proto/Grpc/users.proto', { includeDirs: ['proto/Grpc'] }),
      ) as unknown as UsersPackage;
      const rpc = new root.event_store.client.users.Users(
        `localhost:${port}`,
        grpc.credentials.createSsl(certificate),
      );

      users = rpc;
      const admin = new grpc.Metadata();

      admin.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      const disable = (metadata: grpc.Metadata) =>
        new Promise<grpc.status>((resolve) => {
          const call = rpc.disable(
            { options: { loginName: 'writer' } },
            metadata,
            (error) => {
              clearTimeout(timer);
              resolve(error?.code ?? grpc.status.OK);
            },
          );
          const timer = setTimeout(() => call.cancel(), 5000);
        });

      assert.equal(
        await disable(new grpc.Metadata()),
        grpc.status.PERMISSION_DENIED,
      );
      const credentials = { username: 'admin', password: 'secret' };

      await sdk.appendToStream('race', jsonEvent({ type: 'seed', data: {} }), {
        credentials,
        deadline: 5000,
      });
      await sdk.setStreamMetadata(
        'race',
        { acl: { writeRoles: ['writers'] } },
        { credentials, deadline: 5000 },
      );
      const writerCredentials = { username: 'writer', password: 'secret' };
      const client = sdk;
      const write = (id: string) =>
        client.appendToStream(
          'race',
          jsonEvent({ id, type: 'race', data: { id } }),
          { credentials: writerCredentials, deadline: 10000 },
        );
      const count = (id: string) =>
        db
          .collection('stream_events')
          .countDocuments({ streamName: 'race', eventId: id });
      const positiveId = randomUUID();

      await write(positiveId);
      assert.equal(await count(positiveId), 1);
      const original = Object.getOwnPropertyDescriptor(
        MongoPrincipalService.prototype,
        'authenticateWithSession',
      )?.value as MongoPrincipalService['authenticateWithSession'];

      const run = async (revoke: boolean) => {
        let release!: () => void;
        let reached!: () => void;
        const gate = new Promise<void>((resolve) => {
          release = resolve;
        });
        const entered = new Promise<void>((resolve) => {
          reached = resolve;
        });
        let reads = 0;

        MongoPrincipalService.prototype.authenticateWithSession =
          async function (...args) {
            const principal = await Reflect.apply(original, this, args);

            if (principal.login === 'writer' && ++reads === 1) {
              reached();
              await gate;
            }

            return principal;
          };

        const id = randomUUID();
        const pending = write(id);
        // Attach rejection handler immediately, including when a gate times out.
        const outcome = pending.then(
          () => ({ ok: true as const }),
          (error: unknown) => ({ ok: false as const, error }),
        );

        try {
          await Promise.race([
            entered,
            new Promise<never>((_, reject) => {
              const timer = setTimeout(
                () => reject(new Error('writer snapshot not reached')),
                8000,
              );

              timer.unref();
            }),
          ]);

          if (revoke) {
            assert.equal(await disable(admin), grpc.status.OK);
            assert.equal(
              (
                await db
                  .collection<{ _id: string; disabled: boolean }>(
                    'adapter_auth_users',
                  )
                  .findOne({ _id: 'writer' })
              )?.disabled,
              true,
            );
          }

          release();
          const result = await outcome;

          if (revoke) {
            assert.equal(result.ok, false, 'revoked writer must be denied');

            if (!result.ok) {
              assert.equal(
                (result.error as { code?: number }).code,
                grpc.status.UNAUTHENTICATED,
              );
            }

            assert.equal(await count(id), 0);
          } else {
            assert.equal(result.ok, true, 'unrevoked writer must succeed');
            assert.equal(await count(id), 1);
          }
        } finally {
          release();
          MongoPrincipalService.prototype.authenticateWithSession = original;
          await outcome;
        }
      };

      await run(false);
      await run(true);
    } finally {
      users?.close();
      await sdk?.dispose();
      await app?.close();
      await mongo?.close();
      await container?.stop();
      process.env = old;
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
