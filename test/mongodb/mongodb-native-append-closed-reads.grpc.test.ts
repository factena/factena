import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { scryptSync } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';
import { Test } from '@nestjs/testing';
import { RpcException, Transport } from '@nestjs/microservices';
import {
  AccessDeniedError,
  UnknownError,
  KurrentDBClient,
} from '@kurrent/kurrentdb-client';
import { EVENT_STORE_BACKEND } from '../../src/event-store/event-store-backend';
import { GrpcStatusError } from '../../src/event-store/event-store.errors';
import { MongoEventStoreService } from '../../src/mongodb/mongodb-event-store.service';
import { MongoNativeWrite } from '../../src/mongodb/mongodb-native-write';
import { AppModule } from '../../src/app.module';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { MongoInfrastructureService } from '../../src/mongodb/mongodb-infrastructure.service';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { validatePublicSecurityConfiguration } from '../../src/public-security-config';
import { getFreePort } from '../util/get-free-port';

void test(
  'native append composition denies nonempty reads and subscriptions',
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
        EXPERIMENTAL_READ_AUTH: 'false',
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
      const certificate = readFileSync(serverCert);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const caCertificate = readFileSync(ca);

      await db
        .collection('streams')
        .insertOne({ _id: 'seeded' as never, revision: 0 });
      await db.collection('stream_events').insertOne({
        streamName: 'seeded',
        generation: 0,
        revision: 0,
        position: 1,
        eventId: '5bf72d44-9543-45fa-b070-b575d4d7484d',
        createdAt: new Date(),
        metadata: { type: 'seed', 'content-type': 'application/json' },
        customMetadata: Buffer.alloc(0),
        data: Buffer.from('{"secret":true}'),
      });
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

      const legacy = new MongoEventStoreService();
      const request = {
        options: {
          stream: {
            streamIdentifier: { streamName: Buffer.from('seeded') },
            start: {},
          },
          count: 10,
          readDirection: 0,
          resolveLinks: false,
        },
      } as unknown as import('../../src/interfaces/streams').ReadReq;

      assert.ok(
        (await legacy.read(request)).some((r) => r.event),
        'legacy reads real seed',
      );
      await legacy.onModuleDestroy();
      const def = protoLoader.loadSync('proto/Grpc/streams.proto', {
        includeDirs: ['proto/Grpc'],
      });
      const schema = def[
        'event_store.client.streams.Streams'
      ] as grpc.ServiceDefinition;
      const Raw = grpc.makeGenericClientConstructor(schema, 'Streams');
      const raw = new Raw(
        `localhost:${port}`,
        grpc.credentials.createSsl(caCertificate),
      );
      const stream = raw.makeServerStreamRequest(
        '/event_store.client.streams.Streams/Read',
        schema.Read.requestSerialize,
        schema.Read.responseDeserialize,
        request,
        new grpc.Metadata(),
        { deadline: Date.now() + 5000 },
      );
      const messages: unknown[] = [];

      await assert.rejects(
        new Promise<void>((resolve, reject) => {
          stream.on('data', (v: unknown) => messages.push(v));
          stream.on('error', reject);
          stream.on('end', resolve);
        }),
        (error: grpc.ServiceError) =>
          error.code === grpc.status.PERMISSION_DENIED,
      );
      raw.close();
      assert.equal(
        messages.length,
        0,
        'native composition leaked seeded events',
      );

      for (const credentials of [
        admin,
        writer,
        { username: 'admin', password: 'wrong' },
        undefined,
      ]) {
        for (const [index, read] of [
          () => client.readStream('seeded', { credentials, deadline: 3000 }),
          () => client.readAll({ credentials, deadline: 3000 }),
          () =>
            client.subscribeToStream('seeded', { credentials, deadline: 3000 }),
          () =>
            client.subscribeToStream('seeded', {
              credentials,
              fromRevision: 'end',
              deadline: 3000,
            }),
        ].entries()) {
          const observed: unknown[] = [];

          await assert.rejects(
            async () => {
              for await (const event of read()) {
                observed.push(event);
              }
            },
            (error: unknown) =>
              index < 2
                ? error instanceof AccessDeniedError
                : error instanceof UnknownError &&
                  (error as Error & { code?: number }).code ===
                    grpc.status.PERMISSION_DENIED,
          );
          assert.equal(observed.length, 0);
        }
      }

      const denied = (error: unknown) =>
        error instanceof GrpcStatusError &&
        error.code === grpc.status.PERMISSION_DENIED;
      const rpcDenied = (error: unknown) =>
        error instanceof RpcException &&
        (error.getError() as { code?: number }).code ===
          grpc.status.PERMISSION_DENIED;
      const databaseCommands: string[] = [];

      const monitor = (event: import('mongodb').CommandStartedEvent) => {
        if (
          [
            'find',
            'aggregate',
            'getMore',
            'insert',
            'update',
            'delete',
          ].includes(event.commandName)
        ) {
          databaseCommands.push(event.commandName);
        }
      };

      mongo.on('commandStarted', monitor);

      assert.throws(() => backend!.read(request), denied);
      await assert.rejects(
        () => backend!.readAuthenticated(request, new grpc.Metadata()),
        rpcDenied,
      );
      const validMetadata = new grpc.Metadata();

      validMetadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      await assert.rejects(
        () => backend!.readAuthenticated(request, validMetadata),
        rpcDenied,
      );
      assert.throws(
        () => backend!.subscribeToStream(request, () => false).next(),
        denied,
      );
      await assert.rejects(() => backend!.getStatsSnapshot(), denied);
      assert.throws(() => backend!.startScavenge(), denied);
      assert.throws(
        () => backend!.stopScavenge({ options: { scavengeId: 'anything' } }),
        denied,
      );
      mongo.off('commandStarted', monitor);
      assert.deepEqual(databaseCommands, [], 'denial precedes data access');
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
