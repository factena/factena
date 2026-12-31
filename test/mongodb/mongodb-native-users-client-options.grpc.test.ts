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
  'native Users honor primary transactions and canonical credentials',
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
          readPreference: 'secondary',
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
      const call = (
        method: 'create' | 'changePassword',
        options: object,
        auth = metadata,
      ) =>
        new Promise<number>((resolve) =>
          rpc[method]({ options }, auth, (err) => resolve(err?.code ?? 0)),
        );
      const opts = {
        loginName: 'alice',
        fullName: 'Alice',
        password: 'pass:word',
        groups: ['team'],
      };
      const beforeInvalid = await users
        .find({}, { readPreference: 'primary' })
        .toArray();

      for (const loginName of ['a:b', '', 'a\0b', '\ud800']) {
        await assert.rejects(
          identity.users.create(metadata, { ...opts, loginName }),
          (err: { getError(): unknown }) => {
            assert.equal(
              (err.getError() as { code: number }).code,
              grpc.status.INVALID_ARGUMENT,
            );

            return true;
          },
        );
        await assert.rejects(
          identity.users.resetPassword(metadata, loginName, 'password'),
          (err: { getError(): unknown }) => {
            assert.equal(
              (err.getError() as { code: number }).code,
              grpc.status.INVALID_ARGUMENT,
            );

            return true;
          },
        );
        await assert.rejects(
          identity.users.changePassword(metadata, loginName, 'old', 'new'),
          (err: { getError(): unknown }) => {
            assert.equal(
              (err.getError() as { code: number }).code,
              grpc.status.INVALID_ARGUMENT,
            );

            return true;
          },
        );
      }

      assert.deepEqual(
        await users.find({}, { readPreference: 'primary' }).toArray(),
        beforeInvalid,
      );
      await assert.rejects(
        identity.users.create(metadata, { ...opts, password: '\ud800' }),
        (err: { getError(): unknown }) =>
          (err.getError() as { code: grpc.status }).code ===
          grpc.status.INVALID_ARGUMENT,
      );
      assert.equal(await call('create', opts), grpc.status.OK);
      const rows: unknown[] = [];
      const detailsCode = await new Promise<number>((resolve) => {
        const stream = rpc.details(
          { options: { loginName: 'alice' } },
          metadata,
        );

        stream.on('data', (row) => rows.push(row));
        stream.on('error', (err: grpc.ServiceError) => resolve(err.code));
        stream.on('end', () => resolve(grpc.status.OK));
      });

      assert.equal(detailsCode, grpc.status.OK);
      assert.equal(rows.length, 1);
      const record = await users.findOne(
        { _id: 'alice' as never },
        { readPreference: 'primary' },
      );

      assert.equal(record?.full_name, 'Alice');
      assert.deepEqual(record?.groups, ['team']);
      const initialAlice = new grpc.Metadata();

      initialAlice.set(
        'authorization',
        `Basic ${Buffer.from('alice:pass:word').toString('base64')}`,
      );
      assert.equal(
        (await identity.principal.authenticate(initialAlice)).login,
        'alice',
      );
      assert.equal(
        await call('create', { ...opts, loginName: 'forbidden' }, initialAlice),
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(
        await call('changePassword', {
          loginName: 'alice',
          currentPassword: 'pass:word',
          newPassword: 'new:password',
        }),
        grpc.status.OK,
      );
      const alice = new grpc.Metadata();

      alice.set(
        'authorization',
        `Basic ${Buffer.from('alice:new:password').toString('base64')}`,
      );
      assert.equal(
        (await identity.principal.authenticate(alice)).login,
        'alice',
      );
      assert.equal(
        await call(
          'create',
          { ...opts, loginName: 'unauthorized' },
          new grpc.Metadata(),
        ),
        grpc.status.UNAUTHENTICATED,
      );
      assert.equal(
        await users.countDocuments({}, { readPreference: 'primary' }),
        2,
      );
    } finally {
      client?.close();
      await app?.close();
      await mongo?.close();
      await container?.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
