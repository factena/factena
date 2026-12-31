import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { MongoClient } from 'mongodb';
import { GenericContainer, Wait } from 'testcontainers';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  MongoNativeUsersController,
  MONGO_NATIVE_IDENTITY,
} from '../../src/mongodb/mongodb-native-users.controller';
import { createMongoNativeIdentity } from '../../src/mongodb/mongodb-native-identity';
import { UsersPackage } from './users-grpc-types';
import { getFreePort } from '../util/get-free-port';

// Singleton test composition only: no public bootstrap or experimental flags.
void test(
  'native Users bounds over verified TLS and disposable Mongo',
  { timeout: 120000 },
  async () => {
    const dir = mkdtempSync(join(process.env.TMPDIR!, 'native-users-'));
    let container: Awaited<ReturnType<GenericContainer['start']>> | undefined;
    let mongo: MongoClient | undefined;
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    let client: grpc.Client | undefined;

    try {
      const key = join(dir, 'key.pem');
      const cert = join(dir, 'cert.pem');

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
          cert,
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

      assert.equal(init.exitCode, 0, init.output);
      mongo = new MongoClient(
        `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        {
          serverSelectionTimeoutMS: 3000,
          monitorCommands: true,
        },
      );
      await mongo.connect();
      const salt = Buffer.alloc(16, 7);
      const users = mongo
        .db('native_identity')
        .collection('adapter_auth_users');

      await users.insertOne({
        _id: 'admin' as never,
        password_salt: salt,
        password_hash: scryptSync('secret', salt, 64),
        disabled: false,
        groups: ['$admins'],
        full_name: 'Admin',
        updated_at: new Date(),
      });
      const identity = createMongoNativeIdentity({
        client: mongo,
        database: 'native_identity',
      });
      const module = await Test.createTestingModule({
        controllers: [MongoNativeUsersController],
        providers: [{ provide: MONGO_NATIVE_IDENTITY, useValue: identity }],
      }).compile();
      const port = await getFreePort();
      // These paths are created in the private fixture directory above.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const certificate = readFileSync(cert);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const privateKey = readFileSync(key);

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: 'event_store.client.users',
          protoPath: 'proto/Grpc/users.proto',
          loader: { includeDirs: ['.', 'proto/Grpc'] },
          credentials: grpc.ServerCredentials.createSsl(null, [
            { private_key: privateKey, cert_chain: certificate },
          ]),
        },
      });
      await app.listen();
      const root = grpc.loadPackageDefinition(
        loadSync('proto/Grpc/users.proto', {
          includeDirs: ['.', 'proto/Grpc'],
        }),
      ) as unknown as UsersPackage;
      const rpc = new root.event_store.client.users.Users(
        `localhost:${port}`,
        grpc.credentials.createSsl(certificate),
      );

      client = rpc;
      const metadata = new grpc.Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      process.env.MONGODB_NATIVE_USERS_DETAILS_LIMIT = '3';
      let acquired = 0;

      mongo.on('commandSucceeded', (event) => {
        if (event.commandName === 'find' || event.commandName === 'getMore') {
          const cursor = (
            event.reply as {
              cursor?: { firstBatch?: unknown[]; nextBatch?: unknown[] };
            }
          ).cursor;

          acquired +=
            cursor?.firstBatch?.length ?? cursor?.nextBatch?.length ?? 0;
        }
      });
      await users.insertMany(
        Array.from({ length: 2000 }, (_, i) => ({
          _id: `user-${String(i).padStart(4, '0')}` as never,
          full_name: 'User',
          groups: [],
          disabled: false,
          updated_at: new Date(),
        })),
      );
      const rows: unknown[] = [];
      const code = await new Promise<number>((resolve) => {
        const stream = rpc.details({ options: { loginName: '' } }, metadata);

        stream.on('data', (row) => rows.push(row));
        stream.on('error', (err: grpc.ServiceError) => resolve(err.code));
        stream.on('end', () => resolve(grpc.status.OK));
      });

      assert.equal(code, grpc.status.RESOURCE_EXHAUSTED);
      assert.equal(rows.length, 0);
      assert.ok(
        acquired <= 6,
        `authentication plus bounded acquisition: ${acquired}`,
      );
      await users.deleteMany({ _id: { $ne: 'admin' as never } });
      await users.insertOne({
        _id: 'small' as never,
        full_name: 'Small',
        groups: [],
        disabled: false,
        updated_at: new Date(),
      });
      const small: unknown[] = [];
      const smallCode = await new Promise<number>((resolve) => {
        const stream = rpc.details({ options: { loginName: '' } }, metadata);

        stream.on('data', (row) => small.push(row));
        stream.on('error', (err: grpc.ServiceError) => resolve(err.code));
        stream.on('end', () => resolve(grpc.status.OK));
      });

      assert.equal(smallCode, grpc.status.OK);
      assert.equal(small.length, 2);
      await users.updateOne(
        { _id: 'small' as never },
        { $set: { full_name: 'x'.repeat(1024 * 1024) } },
      );
      const tooLarge: unknown[] = [];
      const tooLargeCode = await new Promise<number>((resolve) => {
        const stream = rpc.details({ options: { loginName: '' } }, metadata);

        stream.on('data', (row) => tooLarge.push(row));
        stream.on('error', (err: grpc.ServiceError) => resolve(err.code));
        stream.on('end', () => resolve(grpc.status.OK));
      });

      assert.equal(tooLargeCode, grpc.status.RESOURCE_EXHAUSTED);
      assert.equal(tooLarge.length, 0);
      const call = (password: string) =>
        new Promise<number>((resolve) =>
          rpc.create(
            {
              options: {
                loginName: 'é',
                fullName: 'Boundary',
                password,
                groups: [],
              },
            },
            metadata,
            (err) => resolve(err?.code ?? 0),
          ),
        );

      assert.equal(await call('x'.repeat(4094)), grpc.status.INVALID_ARGUMENT);
      assert.equal(await users.findOne({ _id: 'é' as never }), null);
      assert.equal(await call('x'.repeat(4093)), grpc.status.OK);
      const before = await users.findOne({ _id: 'é' as never });
      const unary = (
        method: 'resetPassword' | 'changePassword',
        options: object,
      ) =>
        new Promise<number>((resolve) =>
          rpc[method]({ options }, metadata, (err) => resolve(err?.code ?? 0)),
        );

      assert.equal(
        await unary('resetPassword', {
          loginName: 'é',
          newPassword: 'x'.repeat(4094),
        }),
        grpc.status.INVALID_ARGUMENT,
      );
      assert.equal(
        await unary('changePassword', {
          loginName: 'é',
          currentPassword: 'x'.repeat(4093),
          newPassword: 'x'.repeat(4094),
        }),
        grpc.status.INVALID_ARGUMENT,
      );
      assert.deepEqual(await users.findOne({ _id: 'é' as never }), before);
      const longLogin = 'é'.repeat(2047);

      assert.equal(
        await new Promise<number>((resolve) =>
          rpc.create(
            {
              options: {
                loginName: longLogin,
                fullName: 'Long',
                password: 'é',
                groups: [],
              },
            },
            metadata,
            (err) => resolve(err?.code ?? 0),
          ),
        ),
        grpc.status.INVALID_ARGUMENT,
      );
      assert.equal(
        await unary('resetPassword', {
          loginName: longLogin,
          newPassword: 'é',
        }),
        grpc.status.INVALID_ARGUMENT,
      );
      assert.equal(
        await unary('changePassword', {
          loginName: longLogin,
          currentPassword: 'x',
          newPassword: 'é',
        }),
        grpc.status.INVALID_ARGUMENT,
      );
      assert.equal(await users.findOne({ _id: longLogin as never }), null);
      await assert.rejects(
        identity.users.create(metadata, {
          loginName: 'é',
          fullName: 'Bad',
          password: 'x'.repeat(4094),
          groups: [],
        }),
      );
      await assert.rejects(
        identity.users.resetPassword(metadata, 'é', 'x'.repeat(4094)),
      );
      await assert.rejects(
        identity.users.changePassword(
          metadata,
          'é',
          'x'.repeat(4093),
          'x'.repeat(4094),
        ),
      );
      assert.deepEqual(await users.findOne({ _id: 'é' as never }), before);
      assert.equal(
        await unary('resetPassword', {
          loginName: 'é',
          newPassword: 'x'.repeat(4093),
        }),
        grpc.status.OK,
      );
      assert.equal(
        await unary('changePassword', {
          loginName: 'é',
          currentPassword: 'x'.repeat(4093),
          newPassword: 'é'.repeat(2046) + 'x',
        }),
        grpc.status.OK,
      );
    } finally {
      delete process.env.MONGODB_NATIVE_USERS_DETAILS_LIMIT;
      client?.close();
      await app?.close();
      await mongo?.close();
      await container?.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
