import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { randomUUID, scryptSync } from 'node:crypto';
import { execFileSync, fork, spawn, ChildProcess } from 'node:child_process';
import { request as httpsRequest } from 'node:https';
import { connect } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { KurrentDBClient, jsonEvent } from '@kurrent/kurrentdb-client';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import { loadSync } from '@grpc/proto-loader';
import { GenericContainer, Wait } from 'testcontainers';
import { MongoClient } from 'mongodb';
import { StreamsPackage } from './mongodb-write-auth-types';
import { getFreePort } from '../util/get-free-port';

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

async function assertPublicBootstrapRejected(
  port: number,
  internalPort: number,
  cert: string,
  key: string,
): Promise<void> {
  const probe = (target: number) =>
    new Promise<boolean>((resolve) => {
      const socket = connect({ host: '127.0.0.1', port: target });

      socket.setTimeout(200);
      socket.once('connect', () => {
        socket.destroy();
        resolve(true);
      });
      socket.once('error', () => {
        socket.destroy();
        resolve(false);
      });
      socket.once('timeout', () => {
        socket.destroy();
        resolve(false);
      });
    });

  // Sampling cannot rule out a listener between samples. Kill immediately if observed.
  for (const mode of [
    undefined,
    'mongodb-secure',
    'mongodb',
    'postgres-secure',
  ]) {
    const deployed = spawn(
      process.execPath,
      [
        '-r',
        join(__dirname, 'public-bootstrap-bind-guard.cjs'),
        '-r',
        'ts-node/register',
        'src/main.ts',
      ],
      {
        cwd: process.cwd(),
        env: {
          ...process.env,
          SECURITY_MODE: mode,
          EXPERIMENTAL_WRITE_AUTH:
            mode === 'mongodb' || mode === 'postgres-secure' ? 'false' : 'true',
          MONGODB_TEST_WRITE_AUTH:
            mode === 'mongodb' || mode === 'postgres-secure' ? 'false' : 'true',
          EXPERIMENTAL_READ_AUTH: 'false',
          EXPERIMENTAL_USER_MANAGEMENT: 'false',
          GRPC_URL: `127.0.0.1:${port}`,
          INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
          GRPC_TLS_CERT_FILE: cert,
          GRPC_TLS_KEY_FILE: key,
        },
        stdio: ['ignore', 'pipe', 'pipe'],
      },
    );
    let output = '';

    deployed.stdout.on('data', (data: Buffer) => {
      output += data.toString();
    });
    deployed.stderr.on('data', (data: Buffer) => {
      output += data.toString();
    });
    let exited = false;
    const exit = new Promise<{
      code: number | null;
      signal: NodeJS.Signals | null;
    }>((resolve, reject) => {
      deployed.once('error', reject);
      deployed.once('close', (code, signal) => {
        exited = true;
        resolve({ code, signal });
      });
    });
    let observedOpen = false;
    const timer = setTimeout(() => deployed.kill('SIGKILL'), 15000);

    try {
      while (!exited) {
        const states = await Promise.all([probe(port), probe(internalPort)]);

        if (states.some(Boolean)) {
          observedOpen = true;
          deployed.kill('SIGKILL');
          break;
        }

        await delay(10);
      }

      const result = await exit;
      const after = await Promise.all([probe(port), probe(internalPort)]);

      assert.equal(observedOpen, false, `listener observed for ${mode}`);
      assert.deepEqual(after, [false, false]);
      assert.deepEqual(result, { code: 1, signal: null }, output);
      assert.match(
        output,
        mode === undefined
          ? /EXPERIMENTAL_WRITE_AUTH cannot be enabled on the public server/
          : mode === 'postgres-secure'
            ? /postgres-secure requires EVENT_STORE_BACKEND=postgres/
            : /Invalid SECURITY_MODE/,
      );
      assert.doesNotMatch(
        output,
        /Probe proxy listening|test preflight bind guard blocked/,
      );
    } finally {
      clearTimeout(timer);

      if (!exited) {
        deployed.kill('SIGKILL');
        await exit;
      }
    }
  }
}

void test(
  'shared public runtime enforces append-only Mongo security over TLS',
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
    let child: ChildProcess | undefined;
    let sdk: KurrentDBClient | undefined;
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
      const port = await getFreePort();
      const internalPort = await getFreePort();
      const dir = join(process.cwd(), 'proto/Grpc');
      const protos = [
        'streams.proto',
        'serverfeatures.proto',
        'operations.proto',
      ].map((p) => `${dir}/${p}`);

      await assertPublicBootstrapRejected(port, internalPort, cert, key);

      child = fork(join(__dirname, 'public-bootstrap-worker.ts'), [], {
        execArgv: ['-r', 'ts-node/register'],
        env: {
          ...process.env,
          SECURITY_MODE: undefined,
          EXPERIMENTAL_READ_AUTH: 'false',
          EXPERIMENTAL_USER_MANAGEMENT: 'false',
          GRPC_URL: `127.0.0.1:${port}`,
          INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
          GRPC_TLS_CERT_FILE: cert,
          GRPC_TLS_KEY_FILE: key,
          MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
          MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
        },
        stdio: ['ignore', 'inherit', 'inherit', 'ipc'],
      });
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(
          () => reject(new Error('worker startup timeout')),
          30000,
        );

        child!.once('message', () => {
          clearTimeout(timer);
          resolve();
        });
        child!.once('exit', (code) => {
          clearTimeout(timer);
          reject(new Error(`worker exited ${code}`));
        });
      });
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
      const publicOperations =
        new root.event_store.client.operations.Operations(address, credentials);
      const operations = new root.event_store.client.operations.Operations(
        `127.0.0.1:${internalPort}`,
        grpc.credentials.createInsecure(),
      );
      const directStreams = new root.event_store.client.streams.Streams(
        `127.0.0.1:${internalPort}`,
        grpc.credentials.createInsecure(),
      );
      const validCredentials = new grpc.Metadata();

      validCredentials.set(
        'authorization',
        `Basic ${Buffer.from('admin:secret').toString('base64')}`,
      );
      const features =
        new root.event_store.client.server_features.ServerFeatures(
          address,
          credentials,
        );

      clients.push(
        streams,
        directStreams,
        operations,
        publicOperations,
        features,
      );
      const publicShutdown = await new Promise<number>((resolve) =>
        publicOperations.shutdown(
          {},
          validCredentials,
          { deadline: Date.now() + 5000 },
          (error) => resolve(error?.code ?? 0),
        ),
      );

      assert.equal(publicShutdown, grpc.status.PERMISSION_DENIED);
      const shutdown = await new Promise<number>((resolve) =>
        operations.shutdown(
          {},
          validCredentials,
          { deadline: Date.now() + 5000 },
          (error) => resolve(error?.code ?? 0),
        ),
      );

      assert.equal(
        shutdown,
        grpc.status.PERMISSION_DENIED,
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
        password = 'secret',
      ) =>
        new Promise<number>((resolve) => {
          const metadata = new grpc.Metadata();

          if (login) {
            metadata.set(
              'authorization',
              login === 'malformed'
                ? 'Basic !!!'
                : `Basic ${Buffer.from(`${login}:${password}`).toString('base64')}`,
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

      for (const login of [undefined, 'malformed', 'bob']) {
        const id = randomUUID();

        assert.equal(
          await append('victim', login, id, {}),
          login === 'malformed'
            ? grpc.status.UNAUTHENTICATED
            : grpc.status.PERMISSION_DENIED,
        );
        assert.equal(await count(id), 0);
      }

      const wrongPasswordId = randomUUID();

      assert.equal(
        await append(
          'victim',
          'writer',
          wrongPasswordId,
          {},
          'test',
          'wrong-password',
        ),
        grpc.status.UNAUTHENTICATED,
      );
      assert.equal(await count(wrongPasswordId), 0);

      const good = randomUUID();

      assert.equal(await append('victim', 'writer', good, {}), grpc.status.OK);
      assert.equal(await count(good), 1);
      sdk = KurrentDBClient.connectionString(
        `kurrentdb://localhost:${port}?tls=true&tlsCaFile=${encodeURIComponent(cert)}`,
      );
      const sdkId = randomUUID();

      await sdk.appendToStream(
        'victim',
        jsonEvent({ id: sdkId, type: 'sdk-test', data: { ok: true } }),
        {
          credentials: { username: 'writer', password: 'secret' },
          deadline: Date.now() + 10000,
        },
      );
      assert.equal(await count(sdkId), 1);
      const httpStatus = (path: string) =>
        new Promise<number>((resolve, reject) => {
          const req = httpsRequest(
            { host: 'localhost', port, path, ca: certificate, timeout: 5000 },
            (response) => {
              response.resume();
              resolve(response.statusCode ?? 0);
            },
          );

          req.on('error', reject);
          req.on('timeout', () => req.destroy(new Error('HTTP timeout')));
          req.end();
        });

      assert.equal(await httpStatus('/health/live'), 204);

      for (const path of [
        '/info',
        '/stats',
        '/gossip',
        '/metrics',
        '/ping',
        '/unknown-security-probe',
      ]) {
        assert.equal(await httpStatus(path), 403, path);
      }

      const batchId = randomUUID();
      const batchCode = await new Promise<number>((resolve) => {
        const call = directStreams.batchAppend(validCredentials, {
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

      assert.equal(batchCode, grpc.status.PERMISSION_DENIED);
      assert.equal(await count(batchId), 0);
      const deleteCode = await new Promise<number>((resolve) =>
        directStreams.delete(
          {
            options: {
              streamIdentifier: { streamName: Buffer.from('victim') },
              any: {},
            },
          },
          validCredentials,
          { deadline: Date.now() + 5000 },
          (error) => resolve(error?.code ?? 0),
        ),
      );

      assert.equal(deleteCode, grpc.status.PERMISSION_DENIED);
    } finally {
      clients.forEach((client) => client.close());
      await sdk?.dispose();

      if (child && child.exitCode === null && child.signalCode === null) {
        const stopping = child;

        await new Promise<void>((resolve) => {
          const timer = setTimeout(() => {
            stopping.kill('SIGKILL');
          }, 5000);

          stopping.once('exit', () => {
            clearTimeout(timer);
            resolve();
          });

          if (stopping.connected) {
            stopping.send('stop');
          } else {
            stopping.kill('SIGKILL');
          }
        });
      }

      await mongo?.close();
      await container?.stop();
      process.env = old;
      rmSync(temp, { recursive: true, force: true });
    }
  },
);
