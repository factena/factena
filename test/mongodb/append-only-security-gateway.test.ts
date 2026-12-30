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
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import { MongoClient } from 'mongodb';
import { AppModule } from '../../src/app.module';
import { PRINCIPAL_SERVICE } from '../../src/security/principal.service';
import { MongoPrincipalService } from '../../src/mongodb/mongodb-principal.service';
import { StreamsPackage } from './mongodb-write-auth-types';
import { getFreePort } from '../util/get-free-port';
import {
  appendOnlyChannelOptions,
  installAppendOnlyFeatures,
} from './append-only-security-gateway';

type Unary = grpc.Client & {
  shutdown(
    request: object,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (error: grpc.ServiceError | null) => void,
  ): void;
};
type Features = grpc.Client & {
  getSupportedMethods(
    request: object,
    metadata: grpc.Metadata,
    options: grpc.CallOptions,
    callback: (
      error: grpc.ServiceError | null,
      response: {
        methods: {
          methodName: string;
          serviceName: string;
          features: string[];
        }[];
      },
    ) => void,
  ): void;
};
type Root = StreamsPackage & {
  event_store: {
    client: {
      operations: {
        Operations: new (
          address: string,
          credentials: grpc.ChannelCredentials,
        ) => Unary;
      };
      server_features: {
        ServerFeatures: new (
          address: string,
          credentials: grpc.ChannelCredentials,
        ) => Features;
      };
    };
  };
};

void test(
  'internal Mongo gRPC listener is append-only with transactional authentication and ACL',
  { timeout: 120000 },
  async () => {
    const old = { ...process.env };
    const temp = mkdtempSync(
      join(process.env.TMPDIR ?? '/tmp', 'append-gateway-'),
    );
    const key = join(temp, 'key.pem');
    const cert = join(temp, 'cert.pem');
    let container: Awaited<ReturnType<GenericContainer['start']>> | undefined;
    let mongo: MongoClient | undefined;
    let app:
      | ReturnType<
          Awaited<
            ReturnType<ReturnType<typeof Test.createTestingModule>['compile']>
          >['createNestMicroservice']
        >
      | undefined;
    const clients: grpc.Client[] = [];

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
          key,
          '-out',
          cert,
        ],
        { stdio: 'ignore' },
      );
      // These paths are created inside this fixture's private directory.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const certificate = readFileSync(cert);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const serverKey = readFileSync(key);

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

      assert.equal(init.exitCode, 0, init.output);
      const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

      Object.assign(process.env, {
        EVENT_STORE_BACKEND: 'mongodb',
        MONGODB_URI: uri,
        MONGODB_DATABASE: 'gateway_test',
        NODE_ENV: 'test',
        MONGODB_TEST_WRITE_FENCE: 'true',
        MONGODB_TEST_WRITE_AUTH: 'true',
        EXPERIMENTAL_WRITE_AUTH: 'true',
      });
      mongo = new MongoClient(uri, { serverSelectionTimeoutMS: 5000 });
      await mongo.connect();
      const db = mongo.db('gateway_test');
      const salt = Buffer.alloc(16, 5);

      await db
        .collection<{
          _id: string;
          password_salt: Buffer;
          password_hash: Buffer;
          disabled: boolean;
          groups: string[];
        }>('adapter_auth_users')
        .insertMany(
          ['admin', 'writer', 'bob'].map((login) => ({
            _id: login,
            password_salt: salt,
            password_hash: scryptSync('secret', salt, 64),
            disabled: false,
            groups:
              login === 'admin'
                ? ['$admins']
                : login === 'writer'
                  ? ['writers']
                  : [],
          })),
        );
      const module = await Test.createTestingModule({ imports: [AppModule] })
        .overrideProvider(PRINCIPAL_SERVICE)
        .useValue(new MongoPrincipalService(mongo, 'gateway_test'))
        .compile();
      const port = await getFreePort();
      const dir = join(process.cwd(), 'proto/Grpc');
      const protos = [
        'streams.proto',
        'serverfeatures.proto',
        'operations.proto',
      ].map((p) => `${dir}/${p}`);

      app = module.createNestMicroservice({
        transport: Transport.GRPC,
        options: {
          url: `127.0.0.1:${port}`,
          package: [
            'event_store.client.streams',
            'event_store.client.server_features',
            'event_store.client.operations',
          ],
          protoPath: protos,
          loader: { includeDirs: [dir] },
          credentials: grpc.ServerCredentials.createSsl(
            null,
            [{ private_key: serverKey, cert_chain: certificate }],
            false,
          ),
          channelOptions: appendOnlyChannelOptions(),
        },
      });
      installAppendOnlyFeatures(app);
      await app.listen();
      const root = grpc.loadPackageDefinition(
        loadSync(protos, {
          includeDirs: [dir],
          longs: String,
          enums: String,
          defaults: true,
          oneofs: true,
        }),
      ) as unknown as Root;
      const address = `localhost:${port}`;
      const credentials = grpc.credentials.createSsl(certificate);
      const streams = new root.event_store.client.streams.Streams(
        address,
        credentials,
      );
      const operations = new root.event_store.client.operations.Operations(
        address,
        credentials,
      );
      const features =
        new root.event_store.client.server_features.ServerFeatures(
          address,
          credentials,
        );

      clients.push(streams, operations, features);
      const shutdown = await new Promise<number>((resolve) =>
        operations.shutdown(
          {},
          new grpc.Metadata(),
          { deadline: Date.now() + 5000 },
          (error) => resolve(error?.code ?? 0),
        ),
      );

      assert.ok(
        [grpc.status.PERMISSION_DENIED, grpc.status.UNIMPLEMENTED].includes(
          shutdown,
        ),
        `direct internal Shutdown returned ${shutdown}`,
      );
      const advertised = await new Promise<{
        methods: {
          methodName: string;
          serviceName: string;
          features: string[];
        }[];
      }>((resolve, reject) =>
        features.getSupportedMethods(
          {},
          new grpc.Metadata(),
          { deadline: Date.now() + 5000 },
          (error, response) => (error ? reject(error) : resolve(response)),
        ),
      );

      assert.deepEqual(advertised.methods, [
        {
          methodName: 'append',
          serviceName: 'event_store.client.streams.streams',
          features: [],
        },
      ]);
      const append = (
        stream: string,
        login: string | undefined,
        id: string,
        data: object,
        type = 'test',
      ) =>
        new Promise<number>((resolve) => {
          const metadata = new grpc.Metadata();

          if (login) {
            metadata.set(
              'authorization',
              `Basic ${Buffer.from(`${login}:secret`).toString('base64')}`,
            );
          }

          const call = streams.append(
            metadata,
            { deadline: Date.now() + 10000 },
            (error) => resolve(error?.code ?? 0),
          );

          call.write({
            options: {
              streamIdentifier: { streamName: Buffer.from(stream) },
              any: {},
            },
          });
          call.write({
            proposedMessage: {
              id: { string: id },
              metadata: { type, 'content-type': 'application/json' },
              data: Buffer.from(JSON.stringify(data)),
            },
          });
          call.end();
        });

      assert.equal(
        await append('victim', 'admin', randomUUID(), {}),
        grpc.status.OK,
      );
      assert.equal(
        await append(
          '$$victim',
          'admin',
          randomUUID(),
          { $acl: { $w: ['writers'] } },
          '$metadata',
        ),
        grpc.status.OK,
      );
      const count = (id: string) =>
        db
          .collection('stream_events')
          .countDocuments({ streamName: 'victim', eventId: id });

      for (const login of [undefined, 'bob']) {
        const id = randomUUID();

        assert.equal(
          await append('victim', login, id, {}),
          grpc.status.PERMISSION_DENIED,
        );
        assert.equal(await count(id), 0);
      }

      const good = randomUUID();

      assert.equal(await append('victim', 'writer', good, {}), grpc.status.OK);
      assert.equal(await count(good), 1);
      const batchId = randomUUID();
      const batchCode = await new Promise<number>((resolve) => {
        const call = streams.batchAppend(new grpc.Metadata(), {
          deadline: Date.now() + 5000,
        });

        call.on('error', (error: grpc.ServiceError) => resolve(error.code));
        call.on('end', () => resolve(grpc.status.OK));
        call.write({
          correlationId: { string: randomUUID() },
          options: {
            streamIdentifier: { streamName: Buffer.from('victim') },
            any: {},
          },
          proposedMessages: [
            {
              id: { string: batchId },
              metadata: { type: 'test', 'content-type': 'application/json' },
              data: Buffer.from('{}'),
            },
          ],
          isFinal: true,
        });
        call.end();
      });

      assert.ok(
        [grpc.status.PERMISSION_DENIED, grpc.status.UNIMPLEMENTED].includes(
          batchCode,
        ),
      );
      assert.equal(await count(batchId), 0);
      const deleteCode = await new Promise<number>((resolve) =>
        streams.delete(
          {
            options: {
              streamIdentifier: { streamName: Buffer.from('victim') },
              any: {},
            },
          },
          new grpc.Metadata(),
          { deadline: Date.now() + 5000 },
          (error) => resolve(error?.code ?? 0),
        ),
      );

      assert.ok(
        [grpc.status.PERMISSION_DENIED, grpc.status.UNIMPLEMENTED].includes(
          deleteCode,
        ),
      );
    } finally {
      clients.forEach((client) => client.close());
      await app?.close();
      await mongo?.close();
      await container?.stop();
      process.env = old;
      rmSync(temp, { recursive: true, force: true });
    }
  },
);
