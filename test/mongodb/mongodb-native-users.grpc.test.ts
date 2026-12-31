import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { BSON, MongoClient, MongoServerError } from 'mongodb';
import { GenericContainer, Wait } from 'testcontainers';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  MongoNativeUsersController,
  MONGO_NATIVE_IDENTITY,
} from '../../src/mongodb/mongodb-native-users.controller';
import { createMongoNativeIdentity } from '../../src/mongodb/mongodb-native-identity';
import {
  asBuffer,
  MongoPrincipalService,
} from '../../src/mongodb/mongodb-principal.service';
import { UserMethod, UsersPackage } from './users-grpc-types';
import { getFreePort } from '../util/get-free-port';
import { principalScryptPool } from '../../src/security/scrypt-pool';
import { verifyCredentialSubtypes } from './native-users-subtypes.helper';
import { verifyUsersRpc } from './native-users-rpc.helper';
import { verifyCommitOutcomes } from './native-users-commit.helper';

// Singleton test composition only: no public bootstrap or experimental flags.
void test(
  'native Users RPC creates through verified TLS',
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
    let otherClient: grpc.Client | undefined;
    let releaseGate: (() => void) | undefined;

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
      let writeConflicts = 0;

      mongo.on('commandFailed', (event) => {
        if (
          event.commandName === 'update' &&
          'code' in event.failure &&
          event.failure.code === 112
        ) {
          writeConflicts++;
        }
      });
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
      const code = await new Promise<number>((resolve) =>
        rpc.create(
          {
            options: {
              loginName: 'new-user',
              fullName: 'New User',
              password: 'new-password',
              groups: [],
            },
          },
          metadata,
          (error) => resolve(error?.code ?? grpc.status.OK),
        ),
      );

      assert.equal(code, grpc.status.OK);
      assert.equal(
        (await users.findOne({ _id: 'new-user' as never }))?.disabled,
        false,
      );
      const call = (
        method: UserMethod,
        options: object,
        auth = metadata,
        peer = rpc,
      ) =>
        new Promise<number>((resolve) =>
          peer[method]({ options }, auth, (err) => resolve(err?.code ?? 0)),
        );

      const credentials = (login: string, password: string) => {
        const md = new grpc.Metadata();

        md.set(
          'authorization',
          `Basic ${Buffer.from(`${login}:${password}`).toString('base64')}`,
        );

        return md;
      };

      await verifyCredentialSubtypes(
        mongo,
        `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        users,
        metadata,
        credentials,
        call,
      );

      const originalRun = principalScryptPool.run.bind(
        principalScryptPool,
      ) as typeof principalScryptPool.run;

      await verifyUsersRpc(
        mongo,
        users,
        rpc,
        metadata,
        credentials,
        call,
        originalRun,
      );

      assert.equal(
        await call('create', {
          loginName: 'actor',
          fullName: 'Actor',
          password: 'actor-pass',
          groups: ['$admins'],
        }),
        0,
      );
      assert.equal(
        await call('create', {
          loginName: 'target',
          fullName: 'Target',
          password: 'target-pass',
          groups: [],
        }),
        0,
      );
      assert.equal(
        await call('create', {
          loginName: 'plain',
          fullName: 'Plain',
          password: 'plain-pass',
          groups: [],
        }),
        0,
      );
      assert.equal(
        await call(
          'changePassword',
          {
            loginName: 'target',
            currentPassword: 'target-pass',
            newPassword: 'target-new',
          },
          credentials('plain', 'plain-pass'),
        ),
        0,
      );
      const targetAfterChange = await users.findOne({ _id: 'target' as never });

      const readSalt = asBuffer(targetAfterChange?.password_salt);
      const readHash = asBuffer(targetAfterChange?.password_hash);

      assert.ok(readSalt);
      assert.ok(readHash);
      assert.deepEqual(readHash, scryptSync('target-new', readSalt, 64));
      const peer = new root.event_store.client.users.Users(
        `localhost:${port}`,
        grpc.credentials.createSsl(certificate),
      );

      otherClient = peer;
      const actor = credentials('actor', 'actor-pass');
      let failedAuthReads = 0;
      let failedSession = '';
      const transactionReads = new Map<number, string>();

      mongo.on('commandStarted', (event) => {
        const command = event.command as {
          find?: string;
          startTransaction?: boolean;
          lsid?: unknown;
          txnNumber?: unknown;
          filter?: { _id?: string };
        };

        if (
          event.commandName === 'find' &&
          command.find === 'adapter_auth_users' &&
          command.startTransaction === true &&
          command.txnNumber !== undefined &&
          command.filter?._id === 'actor'
        ) {
          transactionReads.set(
            event.requestId,
            BSON.EJSON.stringify(command.lsid),
          );
        }
      });

      mongo.on('commandFailed', (event) => {
        if (
          event.commandName === 'find' &&
          'code' in event.failure &&
          event.failure.code === 112
        ) {
          failedAuthReads++;
          failedSession = transactionReads.get(event.requestId) ?? '';
        }
      });
      await mongo.db('admin').command({
        configureFailPoint: 'failCommand',
        mode: { times: 1 },
        data: {
          failCommands: ['find'],
          errorCode: 112,
          errorLabels: ['TransientTransactionError'],
        },
      });
      const retryControl = await call(
        'update',
        { loginName: 'target', fullName: 'Retry control', groups: [] },
        actor,
      );

      assert.equal(failedAuthReads, 1);
      assert.notEqual(failedSession, '');
      assert.equal(retryControl, grpc.status.OK);
      assert.equal(
        (await users.findOne({ _id: 'target' as never }))?.full_name,
        'Retry control',
      );
      // Test-only injection into this singleton's real transactional authenticator.
      const principal = (
        identity.users as unknown as { principal: MongoPrincipalService }
      ).principal;
      const authenticate = principal.authenticateWithSession.bind(
        principal,
      ) as MongoPrincipalService['authenticateWithSession'];
      let entered!: () => void;
      let enteredPromise: Promise<void>;
      let gate: Promise<void>;
      let armed = false;
      let attempts = 0;

      const arm = () => {
        enteredPromise = new Promise<void>((resolve) => {
          entered = resolve;
        });
        gate = new Promise<void>((resolve) => {
          releaseGate = resolve;
        });
        armed = true;
        attempts = 0;
      };

      const waitForGate = async () => {
        let timer: ReturnType<typeof setTimeout> | undefined;

        try {
          await Promise.race([
            enteredPromise,
            new Promise<never>((_, reject) => {
              timer = setTimeout(
                () =>
                  reject(
                    new Error('transaction authentication gate timed out'),
                  ),
                10000,
              );
            }),
          ]);
        } finally {
          clearTimeout(timer);
        }
      };

      principal.authenticateWithSession = async (...args) => {
        const isActor =
          args[0]?.get('authorization')[0] === actor.get('authorization')[0];

        if (isActor) {
          attempts++;
        }

        const result = await authenticate(...args);

        if (isActor && armed) {
          armed = false;
          entered();
          await gate;
        }

        return result;
      };

      arm();
      const control = call(
        'update',
        { loginName: 'target', fullName: 'Control', groups: [] },
        actor,
      );

      await waitForGate();
      releaseGate!();
      assert.equal(await control, 0);
      assert.equal(
        (await users.findOne({ _id: 'target' as never }))?.full_name,
        'Control',
      );
      arm();
      const beforeRace = await users.findOne({ _id: 'target' as never });
      const pending = call(
        'update',
        { loginName: 'target', fullName: 'Must not apply', groups: [] },
        actor,
      );

      await waitForGate();
      assert.equal(
        await call('disable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      assert.equal(
        (await users.findOne({ _id: 'actor' as never }))?.disabled,
        true,
      );
      releaseGate!();
      assert.equal(await pending, grpc.status.PERMISSION_DENIED);
      assert.ok(writeConflicts > 0, 'Mongo must report a real write conflict');
      assert.ok(
        attempts >= 2,
        'Mongo transaction must retry and reauthenticate after conflict',
      );
      assert.deepEqual(
        await users.findOne({ _id: 'target' as never }),
        beforeRace,
      );
      assert.equal(
        await call('enable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      arm();
      let observedTransient = false;

      principal.authenticateWithSession = async (...args) => {
        const isActor =
          args[0]?.get('authorization')[0] === actor.get('authorization')[0];

        if (isActor) {
          attempts++;
        }

        try {
          return await authenticate(...args);
        } catch (error) {
          if (
            isActor &&
            armed &&
            error instanceof MongoServerError &&
            error.code === 112 &&
            error.hasErrorLabel('TransientTransactionError')
          ) {
            assert.equal(failedSession, BSON.EJSON.stringify(args[1].id));
            observedTransient = true;
            armed = false;
            entered();
            await gate;
          }

          throw error;
        }
      };

      const beforeAuthRace = await users.findOne({ _id: 'target' as never });

      // Arm after reading the baseline, so only the transaction can consume it.
      await mongo.db('admin').command({
        configureFailPoint: 'failCommand',
        mode: { times: 1 },
        data: {
          failCommands: ['find'],
          errorCode: 112,
          errorLabels: ['TransientTransactionError'],
        },
      });
      const authRace = call(
        'update',
        {
          loginName: 'target',
          fullName: 'Must not apply after retry',
          groups: [],
        },
        actor,
      );

      await waitForGate();
      assert.equal(
        await call('disable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      releaseGate!();
      assert.equal(await authRace, grpc.status.PERMISSION_DENIED);
      assert.ok(observedTransient);
      assert.ok(attempts >= 2);
      assert.deepEqual(
        await users.findOne({ _id: 'target' as never }),
        beforeAuthRace,
      );
      assert.equal(
        await call('enable', { loginName: 'actor' }, metadata, peer),
        0,
      );

      principal.authenticateWithSession = async (...args) => {
        const isActor =
          args[0]?.get('authorization')[0] === actor.get('authorization')[0];

        if (isActor) {
          attempts++;
        }

        const result = await authenticate(...args);

        if (isActor && armed) {
          armed = false;
          entered();
          await gate;
        }

        return result;
      };

      arm();
      const createRace = call(
        'create',
        {
          loginName: 'race-created',
          fullName: 'Race',
          password: 'pass',
          groups: [],
        },
        actor,
      );

      await waitForGate();
      assert.equal(
        await call('disable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      releaseGate!();
      assert.equal(await createRace, grpc.status.PERMISSION_DENIED);
      assert.ok(attempts >= 2);
      assert.equal(await users.findOne({ _id: 'race-created' as never }), null);
      assert.equal(
        await call('enable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      principal.authenticateWithSession = authenticate;

      // Test injection gates the second real scrypt (the target password), after
      // it completes and before mutate starts. No production authorization is bypassed.
      const gatedTarget = async (
        method: UserMethod,
        options: object,
        revoke: boolean,
      ) => {
        let count = 0;
        let transactionalAuth = 0;

        arm();

        principalScryptPool.run = async function <T>(
          work: () => Promise<T>,
          signal?: AbortSignal,
          allowQueue?: boolean,
        ): Promise<T> {
          const ordinal = ++count;
          const value = await originalRun(work, signal, allowQueue);

          if (ordinal === 2) {
            entered();
            await gate;
          }

          return value;
        };

        principal.authenticateWithSession = async (...args) => {
          if (
            args[0]?.get('authorization')[0] === actor.get('authorization')[0]
          ) {
            transactionalAuth++;
          }

          return authenticate(...args);
        };

        try {
          const pendingCall = call(method, options, actor);

          await waitForGate();
          assert.equal(
            transactionalAuth,
            0,
            'target derivation precedes transactional reauthorization',
          );

          if (revoke) {
            assert.equal(
              await call('disable', { loginName: 'actor' }, metadata, peer),
              0,
            );
            assert.equal(
              (await users.findOne({ _id: 'actor' as never }))?.disabled,
              true,
            );
          }

          const snapshot = async () => ({
            users: await users.find({}).sort({ _id: 1 }).toArray(),
            fence: await mongo!
              .db('native_identity')
              .collection('authorization_global_fence')
              .find({})
              .toArray(),
          });
          const afterRevocation = revoke ? await snapshot() : undefined;

          releaseGate!();
          const result = await pendingCall;

          if (revoke) {
            assert.deepEqual(
              await snapshot(),
              afterRevocation,
              'denied mutation changed no user or authorization fence',
            );
          }

          assert.ok(
            transactionalAuth >= 1,
            'real transactional reauthorization ran',
          );

          return result;
        } finally {
          releaseGate?.();
          principalScryptPool.run = originalRun;
          principal.authenticateWithSession = authenticate;
        }
      };

      const createOptions = {
        loginName: 'derived-race',
        fullName: 'Derived race',
        password: 'derived-secret',
        groups: [],
      };

      assert.equal(
        await gatedTarget('create', createOptions, false),
        grpc.status.OK,
      );
      assert.ok(await users.findOne({ _id: 'derived-race' as never }));
      assert.equal(await call('delete', { loginName: 'derived-race' }), 0);
      const beforeDerivedRace = await users.findOne({ _id: 'target' as never });

      assert.equal(
        await gatedTarget('create', createOptions, true),
        grpc.status.PERMISSION_DENIED,
      );
      assert.equal(await users.findOne({ _id: 'derived-race' as never }), null);
      assert.deepEqual(
        await users.findOne({ _id: 'target' as never }),
        beforeDerivedRace,
      );
      assert.equal(
        await call('enable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      assert.equal(
        await gatedTarget(
          'resetPassword',
          { loginName: 'target', newPassword: 'never-applied' },
          true,
        ),
        grpc.status.PERMISSION_DENIED,
      );
      assert.deepEqual(
        await users.findOne({ _id: 'target' as never }),
        beforeDerivedRace,
      );
      assert.equal(
        await call('enable', { loginName: 'actor' }, metadata, peer),
        0,
      );
      assert.equal(
        await gatedTarget(
          'resetPassword',
          { loginName: 'target', newPassword: 'control-reset' },
          false,
        ),
        grpc.status.OK,
      );
      const controlReset = await users.findOne({ _id: 'target' as never });

      assert.deepEqual(
        asBuffer(controlReset?.password_hash),
        scryptSync('control-reset', asBuffer(controlReset?.password_salt)!, 64),
      );

      await verifyCommitOutcomes(mongo, users, rpc, actor, call);
    } finally {
      releaseGate?.();
      otherClient?.close();
      client?.close();
      await app?.close();
      await mongo?.close();
      await container?.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
