import { spawn, spawnSync, ChildProcess } from 'node:child_process';
import { EventEmitter } from 'node:events';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  END,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import {
  BSON,
  MongoClient,
  CommandStartedEvent,
  CommandFailedEvent,
  CommandSucceededEvent,
} from 'mongodb';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { getFreePort } from '../util/get-free-port';

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function mongoMessage(message: unknown): { name: string; event: unknown } {
  if (
    !isRecord(message) ||
    message.kind !== 'mongo' ||
    (message.name !== 'commandStarted' &&
      message.name !== 'commandSucceeded' &&
      message.name !== 'commandFailed') ||
    typeof message.payload !== 'string'
  ) {
    throw new Error('invalid MongoDB IPC message');
  }

  const event: unknown = BSON.EJSON.parse(message.payload);

  if (
    !isRecord(event) ||
    typeof event.requestId !== 'number' ||
    (message.name === 'commandStarted' &&
      (typeof event.commandName !== 'string' || !isRecord(event.command))) ||
    (message.name === 'commandFailed' && typeof event.serverError !== 'boolean')
  ) {
    throw new Error('invalid MongoDB IPC event');
  }

  return { name: message.name, event };
}

// A timeout bounds the wait, not the underlying operation; the owned container
// is stopped even when a driver promise remains pending.
async function bounded<T>(
  promise: Promise<T>,
  label: string,
  ms = 10000,
): Promise<T> {
  let timer: NodeJS.Timeout | undefined;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timeout: ${label}`)), ms);
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

async function collect(errors: unknown[], action: () => unknown) {
  try {
    await action();
  } catch (error) {
    errors.push(error);
  }
}

function throwErrors(errors: unknown[]) {
  if (errors.length === 1) {
    throw errors[0];
  }

  if (errors.length > 1) {
    throw new AggregateError(errors, 'test and/or cleanup failed');
  }
}

describe('real two-process exact-revision contention', () => {
  jest.setTimeout(180000);
  let container: StartedTestContainer;
  const processes: ChildProcess[] = [];
  const workers: ChildProcess[] = [];
  const outputs: string[] = [];
  const clients: KurrentDBClient[] = [];
  const mongos: EventEmitter[] = [];
  const names: string[] = [];
  const ports: number[] = [];
  let observer: MongoClient;
  const previous = { ...process.env };

  beforeAll(async () => {
    const build = spawnSync(
      process.execPath,
      ['node_modules/@nestjs/cli/bin/nest.js', 'build'],
      { cwd: join(__dirname, '../..'), encoding: 'utf8', timeout: 60000 },
    );

    if (build.status !== 0) {
      throw new Error(`build failed: ${build.stderr}`);
    }

    container = await new GenericContainer('mongo:7')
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

    if (init.exitCode) {
      throw new Error(init.output);
    }

    const uri = `mongodb://${container.getHost()}:${container.getMappedPort(27017)}/?directConnection=true`;

    process.env.EVENT_STORE_BACKEND = 'mongodb';
    process.env.MONGODB_URI = uri;
    process.env.MONGODB_DATABASE = 'exact_revision_contention_disposable';
    observer = new MongoClient(uri);
    await observer.connect();
    const session = observer.startSession();

    try {
      session.startTransaction();
      await observer
        .db('exact_revision_contention_disposable')
        .collection('fixture_rollback')
        .insertOne({ probe: true }, { session });
      await session.abortTransaction();
      expect(
        await observer
          .db('exact_revision_contention_disposable')
          .collection('fixture_rollback')
          .countDocuments(),
      ).toBe(0);
    } finally {
      await session.endSession();
    }

    for (let i = 0; i < 2; i++) {
      const port = await getFreePort();
      const internalPort = await getFreePort();

      expect(ports).not.toContain(port);
      expect([...ports, port]).not.toContain(internalPort);
      ports.push(port, internalPort);
      const name = `contention-${randomUUID()}`;

      names.push(name);
      const emitter = new EventEmitter();

      mongos.push(emitter);
      const child = spawn(
        process.execPath,
        [
          '--require',
          join(__dirname, 'contention-process-preload.cjs'),
          'dist/main.js',
        ],
        {
          cwd: join(__dirname, '../..'),
          env: {
            ...process.env,
            EVENT_STORE_BACKEND: 'mongodb',
            MONGODB_URI: `${uri}&appName=${name}&monitorCommands=true`,
            MONGODB_DATABASE: 'exact_revision_contention_disposable',
            MONGODB_EXPERIMENTAL_GROUP_COMMIT: 'false',
            MONGODB_UNSAFE_ENABLE_SCAVENGE: 'false',
            GRPC_URL: `127.0.0.1:${port}`,
            INTERNAL_GRPC_URL: `127.0.0.1:${internalPort}`,
          },
          stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
        },
      );

      processes.push(child);
      outputs[i] = '';

      if (!child.stdout || !child.stderr) {
        throw new Error('child output streams unavailable');
      }

      child.stdout.setEncoding('utf8');
      child.stderr.setEncoding('utf8');
      child.stdout.on('data', (chunk: string) => {
        outputs[i] += chunk;
      });
      child.stderr.on('data', (chunk: string) => {
        outputs[i] += chunk;
      });
      child.on('message', (message: unknown) => {
        const { name: eventName, event } = mongoMessage(message);

        emitter.emit(eventName, event);
      });
      const until = Date.now() + 30000;

      while (!outputs[i].includes('Probe proxy listening')) {
        if (child.exitCode !== null || Date.now() > until) {
          throw new Error(`startup ${i}: ${outputs[i]}`);
        }

        await new Promise((resolve) => setTimeout(resolve, 50));
      }

      clients.push(
        KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`,
      );
      const worker = spawn(
        process.execPath,
        [join(__dirname, 'contention-sdk-worker.cjs')],
        {
          cwd: join(__dirname, '../..'),
          env: { ...process.env, TEST_PORT: String(port) },
          stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
        },
      );

      workers.push(worker);
    }

    expect(processes[0].pid).not.toBe(processes[1].pid);
    // Verify that the server actually received each process's unique appName.
    const connections = await observer
      .db('admin')
      .aggregate<{
        clientMetadata?: { application?: { name?: string } };
      }>([
        {
          $currentOp: { allUsers: true, localOps: true, idleConnections: true },
        },
      ])
      .toArray();

    for (const name of names) {
      expect(
        connections.some((op) => op.clientMetadata?.application?.name === name),
      ).toBe(true);
    }
  });
  afterAll(async () => {
    const errors: unknown[] = [];

    try {
      await collect(errors, async () => {
        const results = await bounded(
          Promise.allSettled([
            ...clients.map((client) => client.dispose()),
            ...[...workers, ...processes].map(async (child) => {
              if (child.exitCode !== null || child.signalCode !== null) {
                return;
              }

              const closed = once(child, 'close');

              child.kill('SIGKILL');
              await bounded(closed, 'child exit', 5000);
            }),
            ...(observer ? [observer.close()] : []),
          ]),
          'adapter cleanup',
        );

        for (const result of results) {
          if (result.status === 'rejected') {
            errors.push(result.reason);
          }
        }
      });
    } finally {
      try {
        await collect(errors, async () => {
          if (container) {
            await bounded(
              container.stop({ timeout: 10000 }),
              'container stop',
              15000,
            );
          }
        });
      } finally {
        process.env = previous;
      }
    }

    throwErrors(errors);
  });

  function serverGate(source: EventEmitter, appName: string) {
    let op:
      | { requestId: number; lsid: unknown; txnNumber: unknown }
      | undefined;
    let replied = false;

    const started = (e: CommandStartedEvent) => {
      if (
        !op &&
        ((e.commandName === 'findAndModify' &&
          e.command.findAndModify === 'counters') ||
          (e.commandName === 'update' && e.command.update === 'counters'))
      ) {
        op = {
          requestId: e.requestId,
          lsid: e.command.lsid,
          txnNumber: e.command.txnNumber,
        };
      }
    };

    const success = (e: Pick<CommandSucceededEvent, 'requestId'>) => {
      if (e.requestId === op?.requestId) {
        replied = true;
      }
    };

    const failure = (e: CommandFailedEvent & { serverError?: boolean }) => {
      if (e.serverError) {
        success(e);
      }
    };

    source.on('commandStarted', started);
    source.on('commandSucceeded', success);
    source.on('commandFailed', failure);

    return {
      async wait() {
        const until = Date.now() + 10000;

        while (Date.now() < until) {
          if (op && replied) {
            return 'server reply';
          }

          if (op) {
            const operations = await observer
              .db('admin')
              .aggregate<{
                clientMetadata?: { application?: { name?: string } };
                command?: { lsid?: unknown; txnNumber?: unknown };
              }>([
                { $currentOp: { allUsers: true, localOps: true } },
                {
                  $match: {
                    $or: [
                      { 'command.findAndModify': 'counters' },
                      { 'command.update': 'counters' },
                    ],
                  },
                },
              ])
              .toArray();

            if (
              operations.some(
                (x) =>
                  x.clientMetadata?.application?.name === appName &&
                  BSON.EJSON.stringify(x.command?.lsid) ===
                    BSON.EJSON.stringify(op?.lsid) &&
                  BSON.EJSON.stringify(x.command?.txnNumber) ===
                    BSON.EJSON.stringify(op?.txnNumber),
              )
            ) {
              return 'currentOp';
            }
          }

          await new Promise((r) => setTimeout(r, 10));
        }

        throw new Error('competing counter command did not reach server');
      },
      close() {
        source.off('commandStarted', started);
        source.off('commandSucceeded', success);
        source.off('commandFailed', failure);
      },
    };
  }

  it('serializes competing writes while $all remains live', async () => {
    expect(mongos[0]).not.toBe(mongos[1]);
    const stream = `contention-${randomUUID()}`;
    const sub = clients[0].subscribeToAll({
      fromPosition: END,
      filter: streamNameFilter({ prefixes: [stream] }),
    });
    const seen: Array<{
      id: string;
      revision: bigint;
      position: { commit: bigint; prepare: bigint };
    }> = [];
    let subscriptionError: unknown;
    let unsubscribing = false;
    const caughtUp = once(sub, 'caughtUp');
    const reader = (async () => {
      try {
        for await (const resolved of sub) {
          const event = resolved.event;

          if (event) {
            seen.push({
              id: event.id,
              revision: event.revision,
              position: event.position,
            });
          }
        }
      } catch (error) {
        if (!(
          unsubscribing &&
          error instanceof Error &&
          error.name === 'AbortError'
        )) {
          subscriptionError = error;
        }
      }
    })();

    const waitFor = async (condition: () => boolean, label: string) => {
      const until = Date.now() + 15000;

      while (!condition()) {
        if (subscriptionError) {
          throw new Error('subscription failed', { cause: subscriptionError });
        }

        if (Date.now() > until) {
          throw new Error(`timeout: ${label}`);
        }

        await new Promise((resolve) => setTimeout(resolve, 10));
      }
    };

    const expected: string[] = [];
    const allIds = new Set<string>();
    const errors: unknown[] = [];
    let readback: typeof seen | undefined;

    try {
      await bounded(caughtUp, 'subscription caught up', 15000);
      const seed = jsonEvent({ type: 'seed', data: {} });

      await bounded(
        clients[0].appendToStream(stream, seed, { streamState: NO_STREAM }),
        'seed append',
        15000,
      );
      expected.push(seed.id);
      allIds.add(seed.id);
      await waitFor(() => seen.length === 1, 'seed subscription');

      for (let round = 0; round < 6; round++) {
        const winner = round % 2,
          loser = 1 - winner;
        const events = [
          jsonEvent({ type: 'candidate', data: { round, writer: 0 } }),
          jsonEvent({ type: 'candidate', data: { round, writer: 1 } }),
        ];

        for (const event of events) {
          expect(allIds.has(event.id)).toBe(false);
          allIds.add(event.id);
        }

        let target: { lsid: unknown; txnNumber: unknown } | undefined;

        const onCommit = (e: CommandStartedEvent) => {
          if (e.commandName === 'commitTransaction') {
            target = { lsid: e.command.lsid, txnNumber: e.command.txnNumber };
          }
        };

        mongos[winner].on('commandStarted', onCommit);
        const admin = observer.db('admin');
        let server: ReturnType<typeof serverGate> | undefined;
        let disableFailpoint = false;
        const roundErrors: unknown[] = [];

        type Outcome = {
          value?: {
            nextExpectedRevision: bigint;
            position: { commit: bigint; prepare: bigint };
          };
          error?: { wrongExpectedVersion: boolean; message: string };
        };
        const run = (i: number): Promise<Outcome> =>
          new Promise((resolve, reject) => {
            const worker = workers[i];
            const id = randomUUID();

            const onMessage = (message: unknown) => {
              worker.off('message', onMessage);

              try {
                if (
                  !isRecord(message) ||
                  message.kind !== 'result' ||
                  message.id !== id
                ) {
                  throw new Error('invalid worker IPC result');
                }

                if (
                  isRecord(message.error) &&
                  message.value === undefined &&
                  typeof message.error.wrongExpectedVersion === 'boolean' &&
                  typeof message.error.message === 'string'
                ) {
                  resolve({
                    error: {
                      wrongExpectedVersion: message.error.wrongExpectedVersion,
                      message: message.error.message,
                    },
                  });

                  return;
                }

                if (
                  message.error !== undefined ||
                  !isRecord(message.value) ||
                  !isRecord(message.value.position) ||
                  typeof message.value.nextExpectedRevision !== 'string' ||
                  typeof message.value.position.commit !== 'string' ||
                  typeof message.value.position.prepare !== 'string' ||
                  !/^\d+$/.test(message.value.nextExpectedRevision) ||
                  !/^\d+$/.test(message.value.position.commit) ||
                  !/^\d+$/.test(message.value.position.prepare)
                ) {
                  throw new Error('invalid worker IPC outcome');
                }

                resolve({
                  value: {
                    nextExpectedRevision: BigInt(
                      message.value.nextExpectedRevision,
                    ),
                    position: {
                      commit: BigInt(message.value.position.commit),
                      prepare: BigInt(message.value.position.prepare),
                    },
                  },
                });
              } catch (error) {
                reject(new Error('worker IPC failure', { cause: error }));
              }
            };

            worker.on('message', onMessage);
            worker.send(
              {
                kind: 'append',
                id,
                stream,
                event: { id: events[i].id, data: { round, writer: i } },
                revision: round,
              },
              (error) => {
                if (error) {
                  reject(error);
                }
              },
            );
          });
        let a: Promise<Outcome> | undefined, b: Promise<Outcome> | undefined;

        try {
          // The command can reach MongoDB even if its response is lost.
          disableFailpoint = true;
          const fp = await bounded(
            admin.command({
              configureFailPoint: 'hangBeforeCommitingTxn',
              mode: 'alwaysOn',
            }),
            'enable failpoint',
          );
          const count: unknown = fp.count;

          if (typeof count !== 'number') {
            throw new Error('failpoint count unavailable');
          }

          server = serverGate(mongos[loser], names[loser]);
          a = run(winner);
          await bounded(
            admin.command({
              waitForFailPoint: 'hangBeforeCommitingTxn',
              timesEntered: count + 1,
              maxTimeMS: 10000,
            }),
            'wait for failpoint',
            15000,
          );
          expect(target).toBeDefined();
          const heldOps = await bounded(
            admin
              .aggregate<{
                clientMetadata?: { application?: { name?: string } };
                command?: {
                  commitTransaction?: number;
                  lsid?: unknown;
                  txnNumber?: unknown;
                };
              }>([
                { $currentOp: { allUsers: true, localOps: true } },
                { $match: { 'command.commitTransaction': 1 } },
              ])
              .toArray(),
            'held commit currentOp',
          );

          expect(
            heldOps.some(
              (op) =>
                op.clientMetadata?.application?.name === names[winner] &&
                BSON.EJSON.stringify(op.command?.lsid) ===
                  BSON.EJSON.stringify(target?.lsid) &&
                BSON.EJSON.stringify(op.command?.txnNumber) ===
                  BSON.EJSON.stringify(target?.txnNumber),
            ),
          ).toBe(true);
          b = run(loser);
          const evidence = await bounded(
            server.wait(),
            'peer server evidence',
            15000,
          );

          await bounded(
            admin.command({
              configureFailPoint: 'hangBeforeCommitingTxn',
              mode: 'off',
            }),
            'release failpoint',
          );
          const [win, lose] = await bounded(
            Promise.all([a, b]),
            'append outcomes',
            20000,
          );

          expect(win.error).toBeUndefined();
          expect(win.value).toBeDefined();
          expect(win.value!.nextExpectedRevision).toBe(BigInt(round + 1));
          expect(lose.error?.wrongExpectedVersion).toBe(true);
          expect(lose.value).toBeUndefined();
          expected.push(events[winner].id);
          await waitFor(
            () => seen.length >= expected.length,
            'winner subscription',
          );
          expect(seen.at(-1)?.position).toEqual(win.value!.position);
          console.log('CONTENTION', round, 'winner', winner, 'peer', evidence);
        } catch (error) {
          roundErrors.push(error);
        } finally {
          await collect(roundErrors, async () => {
            if (disableFailpoint) {
              await bounded(
                admin.command({
                  configureFailPoint: 'hangBeforeCommitingTxn',
                  mode: 'off',
                }),
                'disable failpoint',
              );
            }
          });
          await collect(roundErrors, () => {
            server?.close();
          });
          await collect(roundErrors, () => {
            mongos[winner].off('commandStarted', onCommit);
          });
          await collect(roundErrors, async () => {
            await bounded(
              Promise.allSettled(
                [a, b].filter((p): p is Promise<Outcome> => !!p),
              ),
              'settle append outcomes',
              20000,
            );
          });
        }

        throwErrors(roundErrors);
      }

      await new Promise((resolve) => setTimeout(resolve, 700));
      const observed =
        process.env.CONTENTION_NEGATIVE_CONTROL === 'omit-middle'
          ? seen.filter((_, i) => i !== 3)
          : [...seen];

      expect(observed.map((x) => x.id)).toEqual(expected);
      expect(observed.map((x) => x.revision)).toEqual(
        expected.map((_, i) => BigInt(i)),
      );

      for (let i = 1; i < observed.length; i++) {
        expect(
          observed[i].position.commit > observed[i - 1].position.commit,
        ).toBe(true);
        expect(
          observed[i].position.prepare > observed[i - 1].position.prepare,
        ).toBe(true);
      }

      const sdkRead: Array<{
        id: string;
        revision: bigint;
        position: { commit: bigint; prepare: bigint } | undefined;
      }> = [];

      await bounded(
        (async () => {
          for await (const resolved of clients[1].readStream(stream)) {
            if (resolved.event) {
              sdkRead.push({
                id: resolved.event.id,
                revision: BigInt(resolved.event.revision),
                position: resolved.event.position,
              });
            }
          }
        })(),
        'SDK stream read',
        15000,
      );

      expect(sdkRead).toEqual(observed);
      const rows = await bounded(
        observer
          .db('exact_revision_contention_disposable')
          .collection<{
            streamName: string;
            eventId: string;
            revision: number;
            position: number;
          }>('stream_events')
          .find({ streamName: stream }, { readConcern: { level: 'majority' } })
          .sort({ revision: 1 })
          .toArray(),
        'majority readback',
        15000,
      );

      expect(rows.map((row) => row.eventId)).toEqual(expected);
      expect(rows.map((row) => BigInt(row.revision))).toEqual(
        observed.map((event) => event.revision),
      );
      expect(rows.map((row) => BigInt(row.position))).toEqual(
        observed.map((event) => event.position.commit),
      );
      expect(rows.map((row) => BigInt(row.position))).toEqual(
        observed.map((event) => event.position.prepare),
      );
      readback = observed;
    } catch (error) {
      errors.push(error);
    } finally {
      unsubscribing = true;
      await collect(errors, () => bounded(sub.unsubscribe(), 'unsubscribe'));
      await collect(errors, () => bounded(reader, 'subscription reader'));
      await collect(errors, () => {
        expect(seen.map((event) => event.id)).toEqual(expected);
        expect(seen.map((event) => event.revision)).toEqual(
          expected.map((_, i) => BigInt(i)),
        );

        if (readback) {
          expect(seen).toEqual(readback);
        }
      });

      if (subscriptionError) {
        errors.push(
          new Error('subscription failed', { cause: subscriptionError }),
        );
      }
    }

    throwErrors(errors);
  });
});
