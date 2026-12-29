import { spawn, spawnSync, ChildProcess } from 'node:child_process';
import { EventEmitter } from 'node:events';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  END,
  streamNameFilter,
} from '@kurrent/kurrentdb-client';
import { BSON, MongoClient, CommandStartedEvent } from 'mongodb';
import { startMongoElectionFixture } from './mongodb-election-fixture';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { join } from 'node:path';
import { getFreePort } from '../util/get-free-port';

import {
  bounded,
  collect,
  isRecord,
  mongoMessage,
  runWorkerAppend,
  Outcome,
  serverGate,
  throwErrors,
} from './mongodb-multiprocess-election-contention-helpers';

describe('real two-process election contention', () => {
  jest.setTimeout(180000);
  let fixture: Awaited<ReturnType<typeof startMongoElectionFixture>>;
  let paused: number | undefined;
  let adminClient: MongoClient;
  const processes: ChildProcess[] = [];
  const workers: ChildProcess[] = [];
  const outputs: string[] = [];
  const clients: KurrentDBClient[] = [];
  const mongos: EventEmitter[] = [];
  const names: string[] = [];
  const ports: number[] = [];
  let observer: MongoClient;
  const childEnv = Object.fromEntries(
    Object.entries(process.env).filter(
      ([key]) =>
        !/^(MONGODB_|EVENT_STORE_|EXPERIMENTAL_|GRPC_|INTERNAL_GRPC_|NODE_OPTIONS$)/.test(
          key,
        ),
    ),
  );

  beforeAll(async () => {
    const build = spawnSync(
      process.execPath,
      ['node_modules/@nestjs/cli/bin/nest.js', 'build'],
      { cwd: join(__dirname, '../..'), encoding: 'utf8', timeout: 60000 },
    );

    if (build.status !== 0) {
      throw new Error(`build failed: ${build.stderr}`);
    }

    fixture = await startMongoElectionFixture({ enableTestCommands: true });
    const uri = fixture.uri;
    const primary = await fixture.primary();
    const address = uri.slice('mongodb://'.length).split('/')[0].split(',')[
      primary
    ];

    adminClient = new MongoClient(
      `mongodb://${address}/?directConnection=true&socketTimeoutMS=30000`,
    );
    await adminClient.connect();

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
          join(__dirname, 'multiprocess-election-preload.cjs'),
          'dist/main.js',
        ],
        {
          cwd: join(__dirname, '../..'),
          env: {
            ...childEnv,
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
        if (
          isRecord(message) &&
          (message.kind === 'backend' || message.kind === 'backend-check')
        ) {
          emitter.emit(message.kind, message);

          return;
        }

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
          env: { ...childEnv, TEST_PORT: String(port) },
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
      await collect(errors, async () => {
        if (paused !== undefined) {
          await fixture.unpause(paused);
        }
      });
      await collect(errors, async () => {
        if (adminClient) {
          await bounded(adminClient.close(), 'admin close', 15000);
        }
      });
      await collect(errors, async () => {
        if (fixture) {
          await bounded(fixture.stop(), 'fixture stop', 30000);
        }
      });
    }

    throwErrors(errors);
  });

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

      const runContentionRound = async (round: number) => {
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
        await adminClient.close();
        const primaryIndex = await fixture.primary();
        const address = fixture.uri
          .slice('mongodb://'.length)
          .split('/')[0]
          .split(',')[primaryIndex];

        adminClient = new MongoClient(
          `mongodb://${address}/?directConnection=true&socketTimeoutMS=30000`,
        );
        await adminClient.connect();
        const admin = adminClient.db('admin');
        let server: ReturnType<typeof serverGate> | undefined;
        let disableFailpoint = false;
        const roundErrors: unknown[] = [];

        const backend = [
          { begin: 0, settled: 0 },
          { begin: 0, settled: 0 },
        ];
        const listeners = mongos.map((emitter, i) => {
          const listener = (message: Record<string, unknown>) => {
            if (
              message.stream !== stream ||
              !Array.isArray(message.ids) ||
              !message.ids.includes(events[i].id)
            ) {
              return;
            }

            if (message.phase === 'begin') {
              backend[i].begin++;
            }

            if (message.phase === 'settled') {
              backend[i].settled++;
            }
          };

          emitter.on('backend', listener);

          return listener;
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

          server = serverGate(mongos[loser], names[loser], observer);
          let aSettled = false;
          let bSettled = false;

          a = runWorkerAppend(workers, stream, events, round, winner).finally(
            () => {
              aSettled = true;
            },
          );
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
          b = runWorkerAppend(workers, stream, events, round, loser).finally(
            () => {
              bSettled = true;
            },
          );
          const evidence = await bounded(
            server.wait(),
            'peer server evidence',
            15000,
          );

          expect(aSettled).toBe(false);
          expect(bSettled).toBe(false);
          expect(backend).toEqual([
            { begin: 1, settled: 0 },
            { begin: 1, settled: 0 },
          ]);
          const old = await fixture.primary();

          expect((await admin.command({ hello: 1 })).isWritablePrimary).toBe(
            true,
          );
          paused = old;
          await fixture.pause(old);
          const snapshots = await Promise.all(
            processes.map((child, i) =>
              bounded(
                new Promise<boolean>((resolve, reject) => {
                  const listener = (message: Record<string, unknown>) => {
                    if (message.id !== events[i].id) {
                      return;
                    }

                    mongos[i].off('backend-check', listener);
                    resolve(message.active === true);
                  };

                  mongos[i].on('backend-check', listener);
                  child.send(
                    { kind: 'backend-check', id: events[i].id },
                    (error) => {
                      if (error) {
                        reject(error);
                      }
                    },
                  );
                }),
                'backend snapshot',
              ),
            ),
          );

          expect(snapshots).toEqual([true, true]);
          expect(backend).toEqual([
            { begin: 1, settled: 0 },
            { begin: 1, settled: 0 },
          ]);
          const replacement = await fixture.primary(old);

          expect(replacement).not.toBe(old);
          console.log('ELECTION', { old, replacement, peer: evidence });
          await fixture.unpause(old);
          paused = undefined;
          const rejoinDeadline = Date.now() + 20000;
          let released = false;
          let rejoined = false;

          while (!released || !rejoined) {
            try {
              if (!released) {
                await bounded(
                  admin.command({
                    configureFailPoint: 'hangBeforeCommitingTxn',
                    mode: 'off',
                  }),
                  'release failpoint',
                );
                released = true;
                disableFailpoint = false;
              }

              rejoined =
                (
                  await bounded(
                    admin.command({ hello: 1 }),
                    'old primary hello',
                  )
                ).secondary === true;
            } catch (error) {
              if (Date.now() > rejoinDeadline) {
                throw new Error('old primary release/rejoin failed', {
                  cause: error,
                });
              }
            }

            if (Date.now() > rejoinDeadline) {
              throw new Error('old primary did not rejoin as secondary');
            }

            if (!released || !rejoined) {
              await new Promise((resolve) => setTimeout(resolve, 100));
            }
          }

          const [win, lose] = await bounded(
            Promise.all([a, b]),
            'append outcomes',
            20000,
          );

          console.log(
            'OUTCOMES',
            JSON.stringify({ win, lose }, (_: string, v: unknown): unknown =>
              typeof v === 'bigint' ? String(v) : v,
            ),
          );
          const outcomes = [win, lose];
          const ack = outcomes.findIndex(
            (outcome) => outcome.value !== undefined,
          );

          expect(
            outcomes.filter((outcome) => outcome.value !== undefined).length,
          ).toBeLessThanOrEqual(1);
          await waitFor(
            () => backend.every((b) => b.begin === 1 && b.settled === 1),
            'backend settlement',
          );
          const majority = await observer
            .db('exact_revision_contention_disposable')
            .collection<{
              streamName: string;
              eventId: string;
              revision: number;
            }>('stream_events')
            .find(
              { streamName: stream, revision: round + 1 },
              { readConcern: { level: 'majority' } },
            )
            .toArray();

          expect(majority).toHaveLength(1);
          const committedWriter = events.findIndex(
            (event) => event.id === majority[0].eventId,
          );

          expect(committedWriter).not.toBe(-1);
          const committedOutcome = outcomes[committedWriter === winner ? 0 : 1];

          expect(committedOutcome.error?.wrongExpectedVersion).not.toBe(true);

          if (ack !== -1) {
            expect(ack === 0 ? winner : loser).toBe(committedWriter);
            expect(outcomes[ack].value!.nextExpectedRevision).toBe(
              BigInt(round + 1),
            );
          }

          expected.push(events[committedWriter].id);
          await waitFor(
            () => seen.length >= expected.length,
            'winner subscription',
          );

          if (ack !== -1) {
            expect(seen.at(-1)?.position).toEqual(
              outcomes[ack].value!.position,
            );
          }

          console.log(
            'CONTENTION',
            round,
            'held writer',
            winner,
            'peer',
            evidence,
          );
        } catch (error) {
          roundErrors.push(error);
        } finally {
          await collect(roundErrors, async () => {
            if (paused !== undefined) {
              await fixture.unpause(paused);
              paused = undefined;
            }
          });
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
          await collect(roundErrors, async () => {
            const deadline = Date.now() + 20000;

            while (
              backend.some(
                (item, i) =>
                  (i === winner ? !!a : !!b) &&
                  (item.begin !== 1 || item.settled !== 1),
              )
            ) {
              if (Date.now() > deadline) {
                throw new Error('inconclusive: backend settlement unconfirmed');
              }

              await new Promise((resolve) => setTimeout(resolve, 20));
            }
          });
          await collect(roundErrors, () => {
            listeners.forEach((listener, i) =>
              mongos[i].off('backend', listener),
            );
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
      };

      for (let round = 0; round < 2; round++) {
        await runContentionRound(round);
      }

      await new Promise((resolve) => setTimeout(resolve, 2000));
      const observed =
        process.env.MULTIPROCESS_ELECTION_NEGATIVE_CONTROL === 'omit-middle'
          ? seen.filter((_, i) => i !== 1)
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
