import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { scryptSync } from 'node:crypto';
import * as grpc from '@grpc/grpc-js';
import { MongoClient } from 'mongodb';
import { GenericContainer, Wait } from 'testcontainers';
import { createMongoNativeIdentity } from '../../src/mongodb/mongodb-native-identity';

void test(
  'explicit Mongo identity authenticates through verified TLS without test flags',
  { timeout: 120000 },
  async () => {
    const dir = mkdtempSync(join(process.env.TMPDIR!, 'native-identity-'));
    let container: Awaited<ReturnType<GenericContainer['start']>> | undefined;
    let mongo: MongoClient | undefined;
    let server: grpc.Server | undefined;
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
      mongo = new MongoClient(
        `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`,
        { promoteBuffers: true, serverSelectionTimeoutMS: 3000 },
      );
      await mongo.connect();
      const salt = Buffer.alloc(16, 7);

      await mongo
        .db('native_identity')
        .collection('adapter_auth_users')
        .insertOne({
          _id: 'admin' as never,
          password_salt: salt,
          password_hash: scryptSync('secret', salt, 64),
          disabled: false,
          groups: ['$admins'],
        });
      const identity = createMongoNativeIdentity({
        client: mongo,
        database: 'native_identity',
      });
      const serialize = (value: object) => Buffer.from(JSON.stringify(value));
      const deserialize = (value: Buffer) =>
        JSON.parse(value.toString()) as object;
      const definition = {
        authenticate: {
          path: '/test.Identity/Authenticate',
          requestStream: false,
          responseStream: false,
          requestSerialize: serialize,
          requestDeserialize: deserialize,
          responseSerialize: serialize,
          responseDeserialize: deserialize,
        },
      };

      server = new grpc.Server();
      server.addService(definition, {
        authenticate: (
          call: grpc.ServerUnaryCall<object, object>,
          callback: grpc.sendUnaryData<object>,
        ) => {
          void identity.principal.authenticate(call.metadata).then(
            (principal) => callback(null, principal),
            (error: { getError: () => { code: number; message: string } }) =>
              callback(error.getError()),
          );
        },
      });
      // These paths are created in the private fixture directory above.
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const certificate = readFileSync(cert);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename
      const privateKey = readFileSync(key);
      const port = await new Promise<number>((resolve, reject) =>
        server!.bindAsync(
          '127.0.0.1:0',
          grpc.ServerCredentials.createSsl(null, [
            { private_key: privateKey, cert_chain: certificate },
          ]),
          (err, bound) => (err ? reject(err) : resolve(bound)),
        ),
      );

      client = new grpc.Client(
        `localhost:${port}`,
        grpc.credentials.createSsl(certificate),
      );
      const metadata = new grpc.Metadata();

      metadata.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      metadata.set('x-user', 'spoofed');
      const result = await new Promise<object>((resolve, reject) =>
        client!.makeUnaryRequest(
          '/test.Identity/Authenticate',
          serialize,
          deserialize,
          {},
          metadata,
          (err, value) => (err ? reject(err) : resolve(value!)),
        ),
      );

      assert.deepEqual(result, { login: 'admin', groups: ['$admins'] });
    } finally {
      client?.close();
      server?.forceShutdown();
      await mongo?.close();
      await container?.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  },
);
