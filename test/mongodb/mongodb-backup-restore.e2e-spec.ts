import { INestMicroservice } from '@nestjs/common';
import { Test } from '@nestjs/testing';
import { Transport } from '@nestjs/microservices';
import {
  KurrentDBClient,
  jsonEvent,
  NO_STREAM,
  START,
} from '@kurrent/kurrentdb-client';
import { BSON, MongoClient } from 'mongodb';
const { EJSON } = BSON;

import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { execFileSync, spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { AppModule } from '../../src/app.module';
import { getFreePort } from '../util/get-free-port';
import { startMongoBackupThreeMemberFixture } from './mongodb-backup-three-member-fixture';

type ThreeMemberFixture = Awaited<
  ReturnType<typeof startMongoBackupThreeMemberFixture>
>;
type Replica = {
  container: StartedTestContainer;
  uri: string;
  port: number;
  fixture?: ThreeMemberFixture;
};
import {
  cleanupFailedStartup,
  ResourceTracker,
  supervisorInput,
} from './mongodb-backup-lifecycle';

const database = 'backup_restore_disposable';
const previous = { ...process.env };
const negativeControl = process.env.MONGODB_BACKUP_NEGATIVE_CONTROL === '1';

import { supervisor } from './mongodb-backup-supervisor';

async function bounded<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;

  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`${label} timed out`)),
          15000,
        );
      }),
    ]);
  } finally {
    if (timer) {
      clearTimeout(timer);
    }
  }
}

describe.each([false, true])(
  'MongoDB full replica-set dump and restore (three members: %s)',
  (threeMembers) => {
    jest.setTimeout(360000);
    const tracker = new ResourceTracker();
    let directory: string;

    async function replica(): Promise<Replica> {
      if (threeMembers) {
        const fixture = await tracker.start(
          'three member replica start',
          startMongoBackupThreeMemberFixture,
          (resource) => resource.stop(),
        );
        const index = await fixture.primary();

        return {
          fixture,
          container: fixture.members[index].container,
          port: fixture.members[index].port,
          uri: fixture.uri,
        };
      }

      const c = await tracker.start(
        'replica start',
        () =>
          new GenericContainer(
            'mongo:7.0.31@sha256:43fddee7e532a920f3dfdee9e8f4834398c155c26bcb92d790cc1cd3c630fc40',
          )
            .withCommand(['mongod', '--replSet', 'rs0', '--bind_ip_all'])
            .withExposedPorts(27017)
            .withWaitStrategy(Wait.forLogMessage('Waiting for connections'))
            .start(),
        (container) => container.stop({ timeout: 10000 }),
      );
      const init = await c.exec([
        'timeout',
        '30s',
        'mongosh',
        '--quiet',
        '--eval',
        "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]}); while (!db.hello().isWritablePrimary) sleep(200)",
      ]);

      tracker.assertOpen();

      if (init.exitCode) {
        throw new Error(init.output);
      }

      return {
        container: c,
        port: 27017,
        uri: `mongodb://${c.getHost()}:${c.getMappedPort(27017)}/?directConnection=true`,
      };
    }

    function uri(c: Replica) {
      return c.uri;
    }

    async function app(c: Replica) {
      tracker.assertOpen();

      for (const key of Object.keys(process.env)) {
        if (
          /^(MONGODB_|EXPERIMENTAL_|BATCH_APPEND_|PROXY_|GRPC_|INTERNAL_GRPC_|TLS_|HTTP_PROXY$|HTTPS_PROXY$|ALL_PROXY$|NO_PROXY$|http_proxy$|https_proxy$|all_proxy$|no_proxy$)/.test(
            key,
          )
        ) {
          delete process.env[key];
        }
      }

      process.env.EVENT_STORE_BACKEND = 'mongodb';
      process.env.MONGODB_URI = uri(c);
      process.env.MONGODB_DATABASE = database;
      const { service, port } = await tracker.start(
        'app startup',
        async () => {
          let service: INestMicroservice | undefined;
          const module = await Test.createTestingModule({
            imports: [AppModule],
          }).compile();

          try {
            tracker.assertOpen();
            const port = await getFreePort();

            tracker.assertOpen();
            service = module.createNestMicroservice({
              transport: Transport.GRPC,
              options: {
                package: [
                  'event_store.client.streams',
                  'event_store.client.server_features',
                ],
                protoPath: [
                  join(__dirname, '../../proto/Grpc/streams.proto'),
                  join(__dirname, '../../proto/Grpc/serverfeatures.proto'),
                ],
                loader: { includeDirs: [join(__dirname, '../../proto/Grpc')] },
                url: `127.0.0.1:${port}`,
              },
            });

            await service.listen();

            return { service, port };
          } catch (error) {
            return cleanupFailedStartup(error, () =>
              service ? service.close() : module.close(),
            );
          }
        },
        ({ service }) => service.close(),
      );

      void service;

      return tracker.start(
        'SDK client',
        () =>
          KurrentDBClient.connectionString`kurrentdb://127.0.0.1:${port}?tls=false`,
        (client) => client.dispose(),
      );
    }

    async function connect(c: Replica) {
      return tracker.start(
        'MongoClient connect',
        async () => {
          const mongo = new MongoClient(uri(c));

          try {
            await mongo.connect();

            return mongo;
          } catch (error) {
            return cleanupFailedStartup(error, () => mongo.close());
          }
        },
        (mongo) => mongo.close(),
      );
    }

    async function snapshot(c: Replica) {
      const mongo = await connect(c);

      return snapshotMongo(mongo);
    }

    async function snapshotMongo(mongo: MongoClient) {
      const db = mongo.db(database);
      const names = (await db.listCollections().toArray())
        .map((x) => x.name)
        .sort();
      const result: Record<string, unknown> = {};

      for (const name of names) {
        const coll = db.collection(name);
        const rows = (await coll.find().toArray())
          .map((x) => EJSON.stringify(x, { relaxed: false }))
          .sort();
        const indexes = (await coll.indexes())
          .map(({ v: _v, ns: _ns, ...x }) =>
            EJSON.stringify(x, { relaxed: false }),
          )
          .sort();

        result[name] = { rows, indexes };
      }

      return result;
    }

    async function verifyMembers(
      c: Replica,
      expected: Awaited<ReturnType<typeof snapshot>>,
    ) {
      if (!c.fixture) {
        return;
      }

      const fixture = c.fixture;

      expect(
        new Set(fixture.members.map((member) => member.container.getId())).size,
      ).toBe(3);
      const states = await Promise.all(
        fixture.members.map((member) =>
          member.query((client) => client.db('admin').command({ hello: 1 })),
        ),
      );

      expect(states.filter((state) => state.isWritablePrimary)).toHaveLength(1);
      expect(states.filter((state) => state.secondary)).toHaveLength(2);
      expect(
        states.every((state) => state.setName === fixture.replicaSetName),
      ).toBe(true);

      for (const member of fixture.members) {
        const deadline = Date.now() + 30000;
        let actual: Awaited<ReturnType<typeof snapshotMongo>> = {};

        do {
          actual = await member.query(snapshotMongo);

          if (JSON.stringify(actual) === JSON.stringify(expected)) {
            break;
          }

          await new Promise((resolve) => setTimeout(resolve, 200));
        } while (Date.now() < deadline);

        expect(actual).toEqual(expected);
      }
    }

    async function read(client: KurrentDBClient, stream?: string) {
      const result: Array<{
        id: string;
        stream: string;
        revision: bigint;
        position: { commit: bigint; prepare: bigint } | undefined;
        type: string;
        data: unknown;
      }> = [];
      const iterator = stream
        ? client.readStream(stream)
        : client.readAll({ fromPosition: START });

      for await (const resolved of iterator) {
        const e = resolved.event!;

        result.push({
          id: e.id,
          stream: e.streamId,
          revision: BigInt(e.revision),
          position: e.position,
          type: e.type,
          data: e.data,
        });
      }

      return result;
    }

    afterAll(async () => {
      const restore = () => {
        try {
          if (directory) {
            rmSync(directory, { recursive: true, force: true });
          }
        } finally {
          process.env = previous;
        }
      };

      let finished = false;

      try {
        await tracker.close(120000);
        finished = true;
      } finally {
        if (finished) {
          restore();
        } else {
          // A timeout does not cancel startup. Restore only once ownership drains.
          void tracker
            .drained()
            .then(() => {
              restore();
              const errors = tracker.failures();

              if (errors.length) {
                console.error(
                  'late fixture failures',
                  new AggregateError(errors),
                );
              }
            })
            .catch((error: unknown) =>
              console.error('late fixture cleanup failed', error),
            );
        }
      }
    });

    it('restores all state and indexes and preserves retries and continuation', () =>
      tracker.operation('backup restore test', async () => {
        const source = await replica();
        const client = await app(source);
        const stream = 'backup-stream';
        const seed = jsonEvent({ type: 'seed', data: { n: 0 } });
        const retried = jsonEvent({ type: 'retry', data: { n: 1 } });

        await client.appendToStream(stream, seed, { streamState: NO_STREAM });
        const original = await client.appendToStream(stream, retried, {
          streamState: 0n,
        });

        await client.setStreamMetadata('retained', { maxCount: 1 });
        await client.appendToStream(
          'retained',
          [
            jsonEvent({ type: 'old', data: { n: 0 } }),
            jsonEvent({ type: 'new', data: { n: 1 } }),
          ],
          { streamState: NO_STREAM },
        );
        const beforeStream = await read(client, stream);
        const beforeRetained = await read(client, 'retained');
        const beforeMetadata = await client.getStreamMetadata('retained');

        const initialAll = await read(client);

        expect(beforeMetadata.metadata?.maxCount).toBe(1);
        expect(initialAll).toHaveLength(5);
        expect(initialAll.every((event) => event.position !== undefined)).toBe(
          true,
        );
        const initialDb = await snapshot(source);

        expect(beforeStream).toHaveLength(2);
        expect(beforeRetained).toHaveLength(1);
        expect(Object.keys(initialDb)).toEqual(
          expect.arrayContaining([
            'stream_events',
            'streams',
            'counters',
            'retention',
          ]),
        );
        expect(JSON.stringify(initialDb.streams)).toContain('retryProvenance');
        expect(JSON.stringify(initialDb.stream_events)).toContain(
          'retryProvenance',
        );
        tracker.assertOpen();
        directory = mkdtempSync(join(tmpdir(), 'mongo-backup-'));

        // Separate disposable database supplies work after the adapter collections.
        const filler = await connect(source);

        for (let i = 0; i < 80; i++) {
          tracker.assertOpen();
          await filler
            .db('dump_fixture')
            .collection(`f${i}`)
            .insertOne({
              padding: 'x'.repeat(256 * 1024),
            });
        }

        tracker.assertOpen();
        const dump = spawn('docker', [
          'exec',
          '-i',
          source.container.getId(),
          'perl',
          '-e',
          supervisor.replace('localhost:27017', `localhost:${source.port}`),
        ]);
        const input = supervisorInput(dump.stdin);
        let log = '';
        let dumpExited = false;
        const dumpExit = new Promise<number | null>((resolve, reject) => {
          dump.once('error', reject);

          dump.once('exit', (code) => {
            dumpExited = true;
            resolve(code);
          });
        });
        // Register the already spawned child synchronously before any await.
        const dumpOwned = tracker.start(
          'dump supervisor',
          () => dump,
          async (child) => {
            if (!dumpExited) {
              child.stdin.end();
            }

            try {
              await bounded(dumpExit, 'supervisor cleanup');
            } finally {
              if (!dumpExited) {
                child.kill('SIGKILL');
              }
            }
          },
        );

        await dumpOwned;
        tracker.assertOpen();
        const collectionDone = new Promise<void>((resolve) => {
          dump.stderr.on('data', (data: Buffer) => {
            log += data.toString();

            if (
              ['counters', 'streams', 'stream_events', 'retention'].every(
                (name) =>
                  log.includes(
                    `done dumping \`backup_restore_disposable.${name}\``,
                  ),
              )
            ) {
              resolve();
            }
          });
        });

        let replies = '';

        dump.stdout.on('data', (data: Buffer) => {
          replies += data.toString();
        });

        const signal = async (command: string, expected: string) => {
          if (dumpExited || !dump.stdin.writable) {
            throw new Error('dump supervisor exited');
          }

          await input.write(`${command}\n`, 14000);
          await bounded(
            new Promise<void>((resolve, reject) => {
              const interval = setInterval(() => {
                const stdinError = input.error();

                if (stdinError) {
                  clearInterval(interval);
                  reject(stdinError);
                } else if (replies.includes(`${expected}\n`)) {
                  clearInterval(interval);
                  resolve();
                } else if (dumpExited) {
                  clearInterval(interval);
                  reject(new Error(`supervisor exited: ${log}`));
                }
              }, 10);

              dumpExit
                .finally(() => clearInterval(interval))
                .catch(() => undefined);
              setTimeout(() => {
                clearInterval(interval);
                reject(new Error(`supervisor ${command} timed out`));
              }, 14000).unref();
            }),
            `supervisor ${command}`,
          );
        };

        const order: string[] = [];
        const mark = (label: string) =>
          order.push(`${label}@${process.hrtime.bigint()}`);
        let beforeAll!: Awaited<ReturnType<typeof read>>;
        let beforeDb!: Awaited<ReturnType<typeof snapshot>>;
        const during = jsonEvent({ type: 'during-dump', data: { n: 2 } });

        let stopped = false;
        let failure: unknown;

        try {
          await bounded(
            Promise.race([
              collectionDone,
              dumpExit.then(() => {
                throw new Error(`dump exited before gate: ${log}`);
              }),
            ]),
            'dump collection gate',
          );
          mark('collections-finished');
          await signal('stop', 'STOPPED');
          stopped = true;
          mark('dump-stopped');
          expect(dumpExited).toBe(false);
          await bounded(
            tracker.operation('during-dump append', () =>
              client.appendToStream(stream, during, { streamState: 1n }),
            ),
            'during-dump append',
          );
          mark('sdk-ack');
          await signal('check', 'CHECKED');
          expect(dumpExited).toBe(false);
          beforeAll = await read(client);
          expect(beforeAll).toHaveLength(6);
          expect(beforeAll.find((e) => e.id === during.id)?.revision).toBe(2n);
          beforeDb = await snapshot(source);
          expect(beforeDb.counters).not.toEqual(initialDb.counters);
          expect(
            beforeAll.find((e) => e.id === during.id)?.position,
          ).toBeDefined();
          mark('checkpoint-read');
        } catch (e) {
          failure = e;
        }

        const finishDumpSupervisor = async () => {
          const cleanupErrors: unknown[] = [];

          if (stopped) {
            try {
              await signal('resume', 'RESUMED');
            } catch (e) {
              cleanupErrors.push(e);
            }
          }

          if (!dumpExited) {
            dump.stdin.end(failure || cleanupErrors.length ? '' : 'wait\n');
          }

          let exitCode: number | null = null;

          try {
            exitCode = await bounded(dumpExit, 'mongodump exit');
          } catch (e) {
            cleanupErrors.push(e);
            dump.kill('SIGKILL'); // This ChildProcess is the Docker CLI we spawned.

            try {
              await bounded(dumpExit, 'docker child reap');
            } catch (reap) {
              cleanupErrors.push(reap);
            }
          }

          if (input.error() && input.error() !== failure) {
            cleanupErrors.push(input.error());
          }

          if (failure && exitCode !== 0) {
            cleanupErrors.push(
              new Error(`supervisor exit ${exitCode}: ${log}`),
            );
          }

          if (failure || cleanupErrors.length) {
            throw new AggregateError(
              [...(failure ? [failure] : []), ...cleanupErrors],
              'dump gate or cleanup failed',
            );
          }

          mark('dump-exited');
          console.info(`backup barrier (monotonic ns): ${order.join(' -> ')}`);

          if (exitCode !== 0) {
            throw new Error(`mongodump exit ${exitCode}: ${log}`);
          }
        };

        await finishDumpSupervisor();
        await verifyMembers(source, beforeDb);

        tracker.assertOpen();
        execFileSync(
          'docker',
          [
            'cp',
            `${source.container.getId()}:/tmp/full.archive`,
            join(directory, 'full.archive'),
          ],
          { timeout: 20000 },
        );
        const noReplay = await replica();

        expect(await snapshot(noReplay)).toEqual({});
        tracker.assertOpen();
        execFileSync(
          'docker',
          [
            'cp',
            join(directory, 'full.archive'),
            `${noReplay.container.getId()}:/tmp/full.archive`,
          ],
          { timeout: 20000 },
        );
        const baselineRestore = await noReplay.container.exec([
          'timeout',
          '45s',
          'mongorestore',
          `--uri=mongodb://localhost:${noReplay.port}/?directConnection=true`,
          '--stopOnError',
          '--archive=/tmp/full.archive',
        ]);

        if (baselineRestore.exitCode) {
          throw new Error(baselineRestore.output);
        }

        const baselineDb = await snapshot(noReplay);

        expect(baselineDb).toEqual(initialDb);
        expect(JSON.stringify(baselineDb.stream_events)).not.toContain(
          during.id,
        );
        expect(baselineDb).not.toEqual(beforeDb);
        await verifyMembers(noReplay, baselineDb);

        if (noReplay.fixture) {
          await noReplay.fixture.stop();
        }

        const target = await replica();

        if (source.fixture && target.fixture) {
          expect(source.fixture.replicaSetName).not.toBe(
            target.fixture.replicaSetName,
          );
          expect(
            source.fixture.members.some((member) =>
              target.fixture!.members.some(
                (other) => other.container.getId() === member.container.getId(),
              ),
            ),
          ).toBe(false);
        }

        expect(await snapshot(target)).toEqual({});

        tracker.assertOpen();
        execFileSync(
          'docker',
          [
            'cp',
            join(directory, 'full.archive'),
            `${target.container.getId()}:/tmp/full.archive`,
          ],
          { timeout: 20000 },
        );
        const restore = await target.container.exec([
          'timeout',
          '45s',
          'mongorestore',
          `--uri=mongodb://localhost:${target.port}/?directConnection=true`,
          '--stopOnError',
          '--oplogReplay',
          '--archive=/tmp/full.archive',
        ]);

        if (restore.exitCode) {
          throw new Error(restore.output);
        }

        if (negativeControl) {
          const corrupt = await connect(target);
          const changed = await corrupt
            .db(database)
            .collection('stream_events')
            .deleteOne({});

          expect(changed.deletedCount).toBe(1);
        }

        expect(await snapshot(target)).toEqual(beforeDb);
        await verifyMembers(target, beforeDb);
        const restored = await app(target);

        expect(await read(restored)).toEqual(beforeAll);
        const duringStream = beforeAll.filter(
          (event) => event.stream === stream,
        );

        expect(await read(restored, stream)).toEqual(duringStream);
        expect(await read(restored, 'retained')).toEqual(beforeRetained);
        expect(await restored.getStreamMetadata('retained')).toEqual(
          beforeMetadata,
        );
        const retry = await restored.appendToStream(stream, retried, {
          streamState: 0n,
        });

        expect(retry).toEqual(original);
        expect(await read(restored, stream)).toEqual(duringStream);
        const next = jsonEvent({ type: 'next', data: { n: 3 } });

        await restored.appendToStream(stream, next, { streamState: 2n });
        const after = await read(restored, stream);

        expect(after.map((e) => e.id)).toEqual([
          seed.id,
          retried.id,
          during.id,
          next.id,
        ]);
        expect(after[3].revision).toBe(3n);
        expect(after[3].position!.commit > after[2].position!.commit).toBe(
          true,
        );
        expect(after[3].position!.prepare > after[2].position!.prepare).toBe(
          true,
        );
      }));
  },
);
