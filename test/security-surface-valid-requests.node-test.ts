// Controlled providers use async functions to match the backend contract.
/* oxlint-disable typescript/require-await */
import 'reflect-metadata';
import * as assert from 'node:assert/strict';
import { test } from 'node:test';
import { createServer } from 'node:net';
import { join } from 'node:path';
import * as grpc from '@grpc/grpc-js';
import * as loader from '@grpc/proto-loader';
import { Test } from '@nestjs/testing';
import { AppModule } from '../src/app.module';
import { EVENT_STORE_BACKEND } from '../src/event-store/event-store-backend';
import { UserStoreSchema } from '../src/users/user-store-schema';
import { closedGrpcGate } from '../src/security/security-surface-contract';
import { shutdownProbeProxy, startServerRuntime } from '../src/main';
import {
  AppendReq,
  BatchAppendReq,
  DeleteReq,
  ReadReq,
  ReadReq_Options_ReadDirection,
} from '../src/interfaces/streams';

const streamIdentifier = { streamName: Buffer.from('security-valid-stream') };
const id = 'bf6bd190-e757-4800-90bb-b1b87c8b7b02';
const event = {
  id: { string: id },
  metadata: { type: 'security-test', 'content-type': 'application/json' },
  customMetadata: Buffer.alloc(0),
  data: Buffer.from('{"value":42}'),
};
const deletion: DeleteReq = { options: { streamIdentifier, any: {} } };
const read: ReadReq = {
  options: {
    stream: { streamIdentifier, start: {} },
    readDirection: ReadReq_Options_ReadDirection.Forwards,
    resolveLinks: false,
    count: 1,
    noFilter: {},
    uuidOption: { string: {} },
    controlOption: undefined,
  },
};
const append: AppendReq[] = [
  { options: { streamIdentifier, any: {} } },
  { proposedMessage: event },
];
const batch: BatchAppendReq = {
  correlationId: { string: id },
  options: { streamIdentifier, any: {} },
  proposedMessages: [event],
  isFinal: true,
};

async function freePort(): Promise<number> {
  const server = createServer();

  await new Promise<void>((resolve, reject) =>
    server.once('error', reject).listen(0, '127.0.0.1', resolve),
  );
  const address = server.address();

  assert.ok(address && typeof address !== 'string');
  await new Promise<void>((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );

  return address.port;
}

type Method = grpc.MethodDefinition<unknown, unknown>;
const dir = join(process.cwd(), 'proto/Grpc');
const service = loader.loadSync(join(dir, 'streams.proto'), {
  includeDirs: [dir],
})['event_store.client.streams.Streams'] as grpc.ServiceDefinition;
const metadata = new grpc.Metadata();

metadata.set(
  'authorization',
  'Basic ' + Buffer.from('admin:changeit').toString('base64'),
);

async function invoke(
  client: grpc.Client,
  name: string,
  messages: unknown[],
): Promise<{ code: grpc.status; details: string; values: unknown[] }> {
  const method = Object.values(service).find((entry: Method) =>
    entry.path.endsWith('/' + name),
  );

  assert.ok(method, name);
  const options = { deadline: Date.now() + 3000 };

  return new Promise((resolve) => {
    const values: unknown[] = [];

    if (!method.requestStream && !method.responseStream) {
      const call = client.makeUnaryRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        messages[0],
        metadata,
        options,
        (_error, value) => {
          if (value) {
            values.push(value);
          }
        },
      );

      call.on('status', (s) =>
        resolve({ code: s.code, details: s.details, values }),
      );

      return;
    }

    let call:
      | grpc.ClientReadableStream<unknown>
      | grpc.ClientDuplexStream<unknown, unknown>
      | grpc.ClientWritableStream<unknown>;

    if (method.requestStream && method.responseStream) {
      call = client.makeBidiStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        metadata,
        options,
      );
    } else if (method.requestStream) {
      call = client.makeClientStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        metadata,
        options,
        (_error, value) => {
          if (value) {
            values.push(value);
          }
        },
      );
    } else {
      call = client.makeServerStreamRequest(
        method.path,
        method.requestSerialize,
        method.responseDeserialize,
        messages[0],
        metadata,
        options,
      );
    }

    call.on('error', () => undefined);

    if ('read' in call) {
      call.on('data', (value: unknown) => values.push(value));
    }

    call.on('status', (s) =>
      resolve({ code: s.code, details: s.details, values }),
    );

    if ('write' in call) {
      for (const message of messages) {
        call.write(message);
      }

      call.end();
    }
  });
}

void test(
  'valid requests reach real AppModule backends without gate and are denied directly with the closed gate',
  { timeout: 30000 },
  async () => {
    const old = { ...process.env };
    const counts = {
      Delete: 0,
      Tombstone: 0,
      Read: 0,
      Append: 0,
      BatchAppend: 0,
    };
    const backend = {
      delete: async (request: DeleteReq) => {
        counts.Delete++;
        assert.deepEqual(
          request.options?.streamIdentifier?.streamName,
          streamIdentifier.streamName,
        );

        return { noPosition: {} };
      },
      tombstone: async (request: DeleteReq) => {
        counts.Tombstone++;
        assert.deepEqual(
          request.options?.streamIdentifier?.streamName,
          streamIdentifier.streamName,
        );

        return { noPosition: {} };
      },
      read: async (request: ReadReq) => {
        counts.Read++;
        assert.deepEqual(
          request.options?.stream?.streamIdentifier?.streamName,
          streamIdentifier.streamName,
        );
        assert.equal(Number(request.options?.count), 1);

        return [{ streamNotFound: { streamIdentifier } }];
      },
      append: async (requests: AppendReq[]) => {
        counts.Append++;
        assert.equal(requests.length, 2);
        assert.deepEqual(
          requests[0].options?.streamIdentifier?.streamName,
          streamIdentifier.streamName,
        );
        assert.deepEqual(requests[1].proposedMessage?.data, event.data);

        return { success: { currentRevision: 0, noPosition: {} } };
      },
      batchAppend: async (requests: BatchAppendReq[]) => {
        counts.BatchAppend++;
        assert.equal(requests.length, 1);
        assert.deepEqual(
          requests[0].options?.streamIdentifier?.streamName,
          streamIdentifier.streamName,
        );
        assert.deepEqual(requests[0].proposedMessages[0].data, event.data);

        return {
          correlationId: requests[0].correlationId,
          streamIdentifier,
          success: { currentRevision: 0, noPosition: {} },
        };
      },
    };
    const cases: Array<[keyof typeof counts, unknown[]]> = [
      ['Delete', [deletion]],
      ['Tombstone', [deletion]],
      ['Read', [read]],
      ['Append', append],
      ['BatchAppend', [batch]],
    ];

    try {
      delete process.env.EXPERIMENTAL_READ_AUTH;
      delete process.env.EXPERIMENTAL_WRITE_AUTH;
      delete process.env.MONGODB_TEST_WRITE_AUTH;
      process.env.GRPC_URL = '127.0.0.1:0';

      for (const gated of [false, true]) {
        const port = await freePort();

        process.env.INTERNAL_GRPC_URL = `127.0.0.1:${port}`;
        const module = await Test.createTestingModule({ imports: [AppModule] })
          .overrideProvider(EVENT_STORE_BACKEND)
          .useValue(backend)
          .overrideProvider(UserStoreSchema)
          .useValue({})
          .compile();
        const runtime = await startServerRuntime({
          createApp: async (options) => module.createNestMicroservice(options),
          channelOptions: { interceptors: gated ? [closedGrpcGate] : [] },
        });
        const client = new grpc.Client(
          `127.0.0.1:${port}`,
          grpc.credentials.createInsecure(),
        );

        try {
          for (const [name, messages] of cases) {
            const before = counts[name];
            const result = await invoke(client, name, messages);

            assert.equal(
              result.code,
              gated ? grpc.status.PERMISSION_DENIED : grpc.status.OK,
              `${name}: ${result.details}`,
            );

            if (gated) {
              assert.equal(result.details, 'RPC unavailable');
            } else {
              assert.equal(result.values.length, 1, name);
            }

            assert.equal(counts[name], before + (gated ? 0 : 1), name);
          }

          assert.deepEqual(counts, {
            Delete: 1,
            Tombstone: 1,
            Read: 1,
            Append: 1,
            BatchAppend: 1,
          });
        } finally {
          client.close();
          runtime.unregisterShutdown();
          await shutdownProbeProxy(runtime.proxyServer, 50);
          await runtime.app.close();
        }
      }
    } finally {
      process.env = old;
    }
  },
);
