import 'reflect-metadata';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as path from 'node:path';
import * as net from 'node:net';
import * as fs from 'node:fs';
import * as ts from 'typescript';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { Test } from '@nestjs/testing';
import * as contract from '../src/security/security-surface-contract';
import {
  startProbeProxy,
  shutdownProbeProxy,
  startServerRuntime,
} from '../src/main';
import { AppModule } from '../src/app.module';
import { EVENT_STORE_BACKEND } from '../src/event-store/event-store-backend';
import { UserStoreSchema } from '../src/users/user-store-schema';

const dir = path.join(__dirname, '../proto/Grpc');
const files = [
  'gossip',
  'monitoring',
  'operations',
  'persistent',
  'streams',
  'serverfeatures',
  'users',
].map((x) => path.join(dir, x + '.proto'));
const definition = loader.loadSync(files, { includeDirs: [dir] });
const services = Object.entries(definition).filter(
  (entry): entry is [string, loader.ServiceDefinition] => {
    const value = entry[1];

    return (
      !('format' in value) &&
      Object.values(value).some((m) => m && typeof m.path === 'string')
    );
  },
);
const methods = services.flatMap(([, service]) => Object.values(service));

void test('fixture follows the actual bootstrap proto and package registration', () => {
  const source = ts.createSourceFile(
    'main.ts',
    fs.readFileSync('src/main.ts', 'utf8'),
    ts.ScriptTarget.Latest,
    true,
  );
  const properties = new Map<string, ts.Expression>();

  function visit(node: ts.Node) {
    if (
      ts.isPropertyAssignment(node) &&
      ['protoPath', 'package'].includes(node.name.getText(source))
    ) {
      properties.set(node.name.getText(source), node.initializer);
    }

    ts.forEachChild(node, visit);
  }

  visit(source);
  const protoPath = properties.get('protoPath');
  const packages = properties.get('package');

  assert.ok(protoPath && ts.isArrayLiteralExpression(protoPath));
  assert.ok(packages && ts.isArrayLiteralExpression(packages));
  const registeredFiles = protoPath.elements.map((e) => {
    assert.ok(
      ts.isCallExpression(e) &&
        e.expression.getText(source) === 'join' &&
        e.arguments.length === 2 &&
        ts.isStringLiteral(e.arguments[1]),
    );

    return e.arguments[1].text;
  });
  const registeredPackages = packages.elements.map((e) => {
    assert.ok(ts.isStringLiteral(e));

    return e.text;
  });

  assert.deepEqual(
    registeredFiles.sort(),
    files.map((f) => path.basename(f)).sort(),
  );
  assert.deepEqual(
    registeredPackages.sort(),
    [
      ...new Set(
        services.map(([name]) => name.slice(0, name.lastIndexOf('.'))),
      ),
    ].sort(),
  );
});

void test('HTTP contract inventories every legacy handler route', () => {
  const source = fs.readFileSync('src/probe-http-handlers.ts', 'utf8');
  const actual = new Set(
    [
      ...source.matchAll(
        /startsWith\('((?:GET|HEAD|POST|PUT|PATCH|DELETE|OPTIONS) \/[^ ]+) HTTP\/1\.1'\)/g,
      ),
    ].map((m) => m[1]),
  );

  assert.deepEqual([...actual].sort(), Object.keys(contract.httpPolicy).sort());
});

void test('duplicate policy paths are rejected', () => {
  const row: Parameters<typeof contract.buildGrpcPolicy>[0][number] = [
    '/duplicate.Service/Method',
    'deny',
    false,
    false,
  ];

  assert.throws(() => contract.buildGrpcPolicy([row, row]), /duplicate/i);
});

void test('duplicate loaded proto service methods are rejected', () => {
  const duplicatedServiceRegistrations = [...services, services[0]];
  const registeredMethods = duplicatedServiceRegistrations.flatMap(
    ([, service]) => Object.values(service),
  );

  assert.throws(
    () => contract.assertUniqueGrpcPaths(registeredMethods),
    /duplicate/i,
  );
});

void test('canonical inventory matches all loaded services and streaming shapes', () => {
  contract.assertUniqueGrpcPaths(methods);
  const actual = Object.fromEntries(
    methods.map((m) => [m.path, [m.requestStream, m.responseStream]]),
  );
  const inventory = Object.fromEntries(
    Object.entries(contract.grpcPolicy).map(([p, v]) => [
      p,
      [v.requestStream, v.responseStream],
    ]),
  );

  assert.deepEqual(Object.keys(inventory).sort(), Object.keys(actual).sort());
  assert.deepEqual(inventory, actual);
  assert.ok(
    Object.values(contract.grpcPolicy).every((v) =>
      ['authorize', 'deny'].includes(v.intended),
    ),
  );
  assert.deepEqual(
    Object.entries(contract.grpcPolicy)
      .filter(([, v]) => v.intended === 'authorize')
      .map(([p]) => p)
      .sort(),
    ['Read', 'Append', 'Delete', 'Tombstone', 'BatchAppend']
      .map((m) => `/event_store.client.streams.Streams/${m}`)
      .sort(),
  );
  assert.equal(contract.intendedGrpc('/unrecognized.Service/Method'), 'deny');
  assert.equal(contract.intendedGrpc('toString'), 'deny');
  assert.equal(
    contract.intendedHttp('GET', '/health/live?x=1', 'HTTP/1.1'),
    'deny',
  );
  assert.equal(
    contract.intendedHttp('GET', '/health/live', 'HTTP/1.0'),
    'deny',
  );
  assert.equal(
    contract.intendedHttp('GET', '/health/live', 'HTTP/1.1evil'),
    'deny',
  );
});

void test('real gRPC gate denies every registered protobuf method and registered unknown, while transport rejects unregistered paths', async () => {
  const server = new grpc.Server({ interceptors: [contract.closedGrpcGate] });
  let called = 0;

  for (const [, service] of services) {
    const handlers: grpc.UntypedServiceImplementation = {};

    for (const [name, m] of Object.entries(service)) {
      handlers[name] =
        m.responseStream || m.requestStream
          ? (call: grpc.ServerDuplexStream<object, object>) => {
              called++;
              call.end();
            }
          : (
              _call: grpc.ServerUnaryCall<object, object>,
              cb: grpc.sendUnaryData<object>,
            ) => {
              called++;
              cb(null, {});
            };
    }

    server.addService(service, handlers);
  }

  const arbitrary = {
    path: '/unknown.Service/Registered',
    requestStream: false,
    responseStream: false,
    requestSerialize: () => Buffer.alloc(0),
    requestDeserialize: () => ({}),
    responseSerialize: () => Buffer.alloc(0),
    responseDeserialize: (b: Buffer) => b,
  };

  server.addService(
    { Registered: arbitrary },
    {
      Registered: (
        _call: grpc.ServerUnaryCall<object, object>,
        cb: grpc.sendUnaryData<object>,
      ) => {
        called++;
        cb(null, {});
      },
    },
  );
  const port = await new Promise<number>((resolve, reject) =>
    server.bindAsync(
      '127.0.0.1:0',
      grpc.ServerCredentials.createInsecure(),
      (e, p) => (e ? reject(e) : resolve(p)),
    ),
  );
  const proxy = await startProbeProxy(
    '127.0.0.1:0',
    `127.0.0.1:${port}`,
    {} as Parameters<typeof startProbeProxy>[2],
    undefined,
    'experimental-fail-closed',
  );
  const address = proxy.address();

  assert.ok(address && typeof address !== 'string');
  const client = new grpc.Client(
    `127.0.0.1:${address.port}`,
    grpc.credentials.createInsecure(),
  );

  function invoke(m: grpc.MethodDefinition<object, object>) {
    return new Promise<number>((resolve) => {
      const opts = { deadline: Date.now() + 3000 };

      if (!m.requestStream && !m.responseStream) {
        return client.makeUnaryRequest(
          m.path,
          m.requestSerialize,
          m.responseDeserialize,
          {},
          opts,
          (e) => resolve(e?.code ?? 0),
        );
      }

      let stream:
        | grpc.ClientDuplexStream<object, object>
        | grpc.ClientWritableStream<object>
        | grpc.ClientReadableStream<object>;

      if (m.requestStream && m.responseStream) {
        stream = client.makeBidiStreamRequest(
          m.path,
          m.requestSerialize,
          m.responseDeserialize,
          opts,
        );
      } else if (m.requestStream) {
        stream = client.makeClientStreamRequest(
          m.path,
          m.requestSerialize,
          m.responseDeserialize,
          opts,
          () => {},
        );
      } else {
        stream = client.makeServerStreamRequest(
          m.path,
          m.requestSerialize,
          m.responseDeserialize,
          {},
          opts,
        );
      }

      stream.on('error', () => {});
      stream.on('data', () => {});
      stream.on('status', (s) => resolve(s.code));

      if (m.requestStream && 'write' in stream) {
        stream.write({});
        stream.end();
      }
    });
  }

  try {
    for (const m of [...methods, arbitrary]) {
      assert.equal(await invoke(m), grpc.status.PERMISSION_DENIED, m.path);
    }

    assert.equal(
      await invoke({ ...arbitrary, path: '/unknown.Service/NotRegistered' }),
      grpc.status.UNIMPLEMENTED,
    );
    assert.equal(called, 0);
  } finally {
    client.close();
    await shutdownProbeProxy(proxy, 50);
    await new Promise<void>((resolve, reject) =>
      server.tryShutdown((error) => (error ? reject(error) : resolve())),
    );
  }
});

void test('actual AppModule runtime registration matches the policy', async () => {
  const captured: { path: string; type: string }[] = [];
  const servers: grpc.Server[] = [];
  const originalValue: unknown = Reflect.get(grpc.Server.prototype, 'register');

  assert.equal(typeof originalValue, 'function');
  const original = originalValue as grpc.Server['register'];

  grpc.Server.prototype.register = function (
    name,
    handler,
    serialize,
    deserialize,
    type,
  ) {
    servers.push(this);
    const result: unknown = original.call(
      this,
      name,
      handler,
      serialize,
      deserialize,
      type,
    );

    assert.ok(typeof result === 'boolean');

    if (result) {
      captured.push({ path: name, type });
    }

    return result;
  };

  const oldGrpc = process.env.GRPC_URL;
  const oldInternal = process.env.INTERNAL_GRPC_URL;

  process.env.GRPC_URL = '127.0.0.1:0';
  process.env.INTERNAL_GRPC_URL = '127.0.0.1:0';
  let runtime: Awaited<ReturnType<typeof startServerRuntime>> | undefined;

  try {
    const module = await Test.createTestingModule({ imports: [AppModule] })
      .overrideProvider(EVENT_STORE_BACKEND)
      .useValue({})
      .overrideProvider(UserStoreSchema)
      .useValue({})
      .compile();

    runtime = await startServerRuntime({
      createApp: (options) =>
        Promise.resolve(module.createNestMicroservice(options)),
      channelOptions: {},
    });
    const actual = Object.fromEntries(
      captured.map(({ path, type }) => [path, type]),
    );
    const expected = Object.fromEntries(
      Object.entries(contract.grpcPolicy).map(([p, v]) => [
        p,
        v.requestStream
          ? v.responseStream
            ? 'bidi'
            : 'clientStream'
          : v.responseStream
            ? 'serverStream'
            : 'unary',
      ]),
    );

    contract.assertUniqueGrpcPaths(captured);
    assert.deepEqual(actual, expected);
    const actualServer = servers[0];

    assert.ok(actualServer);
    const duplicatePath = captured[0].path;
    const countBeforeDuplicate = captured.length;

    assert.equal(
      actualServer.register(
        duplicatePath,
        () => {},
        () => Buffer.alloc(0),
        () => ({}),
        captured[0].type,
      ),
      false,
    );
    assert.equal(captured.length, countBeforeDuplicate);
    assert.equal(
      actualServer.register(
        '/negative.Control/Extra',
        () => {},
        () => Buffer.alloc(0),
        () => ({}),
        'unary',
      ),
      true,
    );
    assert.throws(
      () =>
        assert.deepEqual(
          Object.fromEntries(captured.map(({ path, type }) => [path, type])),
          expected,
        ),
      /negative.Control/,
    );
  } finally {
    grpc.Server.prototype.register = original;

    if (runtime) {
      runtime.unregisterShutdown();
      await shutdownProbeProxy(runtime.proxyServer, 50);
      await runtime.app.close();
    }

    if (oldGrpc === undefined) {
      delete process.env.GRPC_URL;
    } else {
      process.env.GRPC_URL = oldGrpc;
    }

    if (oldInternal === undefined) {
      delete process.env.INTERNAL_GRPC_URL;
    } else {
      process.env.INTERNAL_GRPC_URL = oldInternal;
    }
  }
});

void test('closed proxy composition serves only exact health for every HTTP method and known route', async () => {
  const proxy = await startProbeProxy(
    '127.0.0.1:0',
    '127.0.0.1:1',
    {} as Parameters<typeof startProbeProxy>[2],
    undefined,
    'experimental-fail-closed',
  );
  const address = proxy.address();

  assert.ok(address && typeof address !== 'string');
  const port = address.port;

  function request(method: string, route: string, version = 'HTTP/1.1') {
    return new Promise<number>((resolve, reject) => {
      const socket = net.connect(port, '127.0.0.1');
      let response = '';

      socket.setTimeout(3000, () => socket.destroy(new Error('timeout')));
      socket.on('connect', () =>
        socket.write(
          `${method} ${route} ${version}\r\nHost: localhost\r\n\r\n`,
        ),
      );
      socket.on('data', (chunk) => (response += chunk.toString()));
      socket.on('end', () => resolve(Number(response.split(' ')[1])));
      socket.on('error', reject);
    });
  }

  try {
    for (const version of ['HTTP/1.0', 'HTTP/1.1evil']) {
      assert.equal(await request('GET', '/health/live', version), 403);
    }

    for (const route of [
      '/health/live',
      '/info',
      '/info/options',
      '/gossip',
      '/stats',
      '/metrics',
      '/ping',
      '/other',
      '/health/live?x=1',
      '/health/live/',
    ]) {
      for (const method of [
        'GET',
        'HEAD',
        'POST',
        'PUT',
        'PATCH',
        'DELETE',
        'OPTIONS',
        'TRACE',
        'CONNECT',
      ]) {
        const allowed =
          route === '/health/live' && ['GET', 'HEAD'].includes(method);

        assert.equal(
          contract.intendedHttp(method, route, 'HTTP/1.1'),
          allowed ? 'public' : 'deny',
        );
        assert.equal(
          await request(method, route),
          allowed ? 204 : 403,
          `${method} ${route}`,
        );
      }
    }
  } finally {
    await shutdownProbeProxy(proxy, 50);
  }
});
