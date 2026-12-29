import { randomUUID } from 'node:crypto';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { MongoClient } from 'mongodb';
import { GenericContainer, StartedTestContainer, Wait } from 'testcontainers';
import { getFreePort } from '../util/get-free-port';

const IMAGE =
  'mongo:7.0.31@sha256:43fddee7e532a920f3dfdee9e8f4834398c155c26bcb92d790cc1cd3c630fc40';
const OWNER_LABEL = 'kurrentdb.backup-fixture.owner';
const docker = promisify(execFile);

async function removeRejectedStart(token: string) {
  const { stdout } = await docker('docker', [
    'ps',
    '-aq',
    '--no-trunc',
    '--filter',
    `label=${OWNER_LABEL}=${token}`,
  ]);
  const errors: unknown[] = [];

  for (const id of stdout.split(/\s+/).filter(Boolean)) {
    try {
      if (!/^[a-f0-9]{64}$/.test(id)) {
        throw new Error(`Unexpected Docker container ID: ${id}`);
      }

      const inspected = await docker('docker', ['inspect', id]);
      const info = JSON.parse(inspected.stdout) as {
        Config?: { Labels?: Record<string, string> };
      }[];

      if (
        info.length !== 1 ||
        info[0].Config?.Labels?.[OWNER_LABEL] !== token
      ) {
        throw new Error(`Docker container ${id} has a different owner label`);
      }

      await docker('docker', ['rm', '-f', id]);
    } catch (error) {
      errors.push(error);
    }
  }

  if (errors.length) {
    throw new AggregateError(
      errors,
      'failed to remove rejected container start',
    );
  }
}

class NetworkContainer extends GenericContainer {
  publishPorts(ports: number[]): this {
    this.withExposedPorts(
      ...ports.map((port) => ({ container: port, host: port })),
    );
    this.hostConfig.PortBindings = Object.fromEntries(
      ports.map((port) => [
        `${port}/tcp`,
        [{ HostIp: '127.0.0.1', HostPort: String(port) }],
      ]),
    );

    return this;
  }
}

// Own each start before invoking it. Cleanup awaits even late starts and attempts
// every disposal in reverse order, preserving all cleanup errors.
class OwnedContainers {
  private starts: { token: string; start: Promise<StartedTestContainer> }[] =
    [];

  private closing?: Promise<void>;

  start(container: GenericContainer) {
    if (this.closing) {
      throw new Error('fixture is closing');
    }

    const token = randomUUID();

    container.withLabels({ [OWNER_LABEL]: token });
    const start = Promise.resolve().then(() => container.start());

    this.starts.push({ token, start });

    return start;
  }

  stop() {
    if (!this.closing) {
      this.closing = (async () => {
        const errors: unknown[] = [];

        for (const { start, token } of [...this.starts].reverse()) {
          let container: StartedTestContainer;

          try {
            container = await start;
          } catch {
            try {
              await removeRejectedStart(token);
            } catch (error) {
              errors.push(error);
            }

            continue;
          }

          try {
            await container.stop({ timeout: 10000 });
          } catch (error) {
            errors.push(error);
          }
        }

        if (errors.length) {
          throw new AggregateError(errors, 'fixture cleanup failed');
        }
      })();
    }

    return this.closing;
  }
}

export async function startMongoBackupThreeMemberFixture() {
  const owned = new OwnedContainers();
  const ports: number[] = [];

  while (ports.length < 3) {
    const port = await getFreePort();

    if (!ports.includes(port)) {
      ports.push(port);
    }
  }

  const replicaSetName = `backup_${randomUUID().replace(/-/g, '')}`;
  const addresses = ports.map((port) => `127.0.0.1:${port}`);
  const uri = `mongodb://${addresses.join(',')}/?replicaSet=${replicaSetName}&serverSelectionTimeoutMS=30000&heartbeatFrequencyMS=500`;
  const direct = (index: number) =>
    new MongoClient(
      `mongodb://${addresses[index]}/?directConnection=true&serverSelectionTimeoutMS=1000&connectTimeoutMS=1000&socketTimeoutMS=30000&readPreference=secondaryPreferred`,
    );

  const query = async <T>(
    index: number,
    run: (client: MongoClient) => Promise<T>,
  ): Promise<T> => {
    const client = direct(index);

    try {
      return await run(client);
    } finally {
      await client.close();
    }
  };

  async function primary(): Promise<number> {
    const deadline = Date.now() + 60_000;
    const observations: unknown[] = [];

    while (Date.now() < deadline) {
      for (let index = 0; index < 3; index++) {
        try {
          const state = await query(index, (client) =>
            client.db('admin').command({ hello: 1 }),
          );

          observations[index] = state;

          if (state.isWritablePrimary) {
            return index;
          }
        } catch (error) {
          observations[index] = String(error);
          /* election in progress */
        }
      }

      await new Promise((resolve) => setTimeout(resolve, 250));
    }

    throw new Error(
      `Timed out waiting for primary of ${replicaSetName}: ${JSON.stringify(observations)}`,
    );
  }

  try {
    const networkContainer = await owned.start(
      new NetworkContainer(IMAGE)
        .publishPorts(ports)
        .withEntrypoint(['/bin/sh', '-c'])
        .withCommand(['echo "Replica set network ready"; exec sleep infinity'])
        .withWaitStrategy(Wait.forLogMessage('Replica set network ready')),
    );
    const containers: StartedTestContainer[] = [];

    for (const port of ports) {
      containers.push(
        await owned.start(
          new GenericContainer(IMAGE)
            .withNetworkMode(`container:${networkContainer.getId()}`)
            .withCommand([
              'mongod',
              '--replSet',
              replicaSetName,
              '--bind_ip_all',
              '--port',
              String(port),
            ])
            .withWaitStrategy(Wait.forLogMessage('Waiting for connections')),
        ),
      );
    }

    const config = {
      _id: replicaSetName,
      members: addresses.map((host, _id) => ({ _id, host })),
    };
    const init = await containers[0].exec([
      'mongosh',
      '--quiet',
      '--port',
      String(ports[0]),
      '--eval',
      `const r = rs.initiate(${JSON.stringify(config)}); if (!r.ok) throw new Error(JSON.stringify(r));`,
    ]);

    if (init.exitCode !== 0) {
      throw new Error(init.output);
    }

    await primary();
    const deadline = Date.now() + 60_000;
    let ready = false;

    while (Date.now() < deadline) {
      const states = await Promise.all(
        ports.map((_, index) =>
          query(index, (client) =>
            client.db('admin').command({ hello: 1 }),
          ).catch(() => null),
        ),
      );

      if (
        states.filter((state) => state?.isWritablePrimary).length === 1 &&
        states.filter((state) => state?.secondary).length === 2
      ) {
        ready = true;
        break;
      }

      await new Promise((resolve) => setTimeout(resolve, 250));
    }

    if (!ready) {
      throw new Error(`Timed out waiting for secondaries of ${replicaSetName}`);
    }

    return {
      uri,
      replicaSetName,
      networkContainer,
      primary,
      members: containers.map((container, index) => ({
        container,
        port: ports[index],
        query: <T>(run: (client: MongoClient) => Promise<T>) =>
          query(index, run),
      })),
      onPrimary: async <T>(
        run: (
          client: MongoClient,
          container: StartedTestContainer,
        ) => Promise<T>,
      ) => {
        const index = await primary();

        return query(index, (client) => run(client, containers[index]));
      },
      stop: () => owned.stop(),
    };
  } catch (error) {
    try {
      await owned.stop();
    } catch (cleanupError) {
      throw new AggregateError(
        [error, cleanupError],
        'startup and cleanup failed',
      );
    }

    throw error;
  }
}
