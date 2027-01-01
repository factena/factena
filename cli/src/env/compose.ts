import { emit } from './output.js';
import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline/promises';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { validName, type Backend } from './command.js';
import { run, redact } from './process.js';

const owner = 'dev.kcli.environment';
const engine = 'dev.kcli.backend';
const projectLabel = 'com.docker.compose.project';
const probe = fileURLToPath(new URL('./probe.js', import.meta.url));
const project = (name: string) => `kcli-env-${name}`;

type Labels = Record<string, string>;
type Port = { HostIp: string; HostPort: string };
const docker = (args: string[], timeout?: number) =>
  run('docker', args, timeout);

export function checkOwner(labels: Labels, name: string, backend: Backend) {
  if (
    !validName(name) ||
    labels?.[owner] !== name ||
    labels[engine] !== backend ||
    labels[projectLabel] !== project(name)
  ) {
    throw new Error(
      `Foreign resource or backend mismatch in ${project(name)}; refusing operation`,
    );
  }
}

export function binding(ports: Port[]) {
  const port = ports?.[0];

  if (
    ports?.length !== 1 ||
    port?.HostIp !== '127.0.0.1' ||
    !/^\d{1,5}$/.test(port.HostPort) ||
    Number(port.HostPort) < 1 ||
    Number(port.HostPort) > 65535
  ) {
    throw new Error('Expected a single loopback port');
  }

  return `kurrentdb://127.0.0.1:${port.HostPort}?tls=false`;
}

// The credentials never pass through CLI arguments, Compose interpolation or Docker labels.
const initPostgres = `set -eu
umask 077
if [ ! -s /credentials/password ]; then
  head -c 36 /dev/urandom | base64 > /credentials/password.tmp
  mv /credentials/password.tmp /credentials/password
fi
exec docker-entrypoint.sh postgres`;
const mongoReady = `const h=db.hello(); if(h.setName==='rs0' && h.isWritablePrimary) quit(0);
try {db.adminCommand({replSetGetStatus:1});} catch(e) {
 if(e.code!==94) throw e;
 rs.initiate({_id:'rs0',members:[{_id:0,host:'database:27017'}]});
} quit(1);`;

export function definition(name: string, backend: Backend, image: string) {
  const labels = { [owner]: name, [engine]: backend };
  const pg = backend === 'postgres';
  const database = pg
    ? {
        image: 'postgres:16-alpine',
        entrypoint: ['sh', '-ec', initPostgres],
        environment: {
          POSTGRES_PASSWORD_FILE: '/credentials/password',
          POSTGRES_DB: 'kurrentdb_adapter',
        },
        volumes: ['data:/var/lib/postgresql/data', 'credentials:/credentials'],
      }
    : {
        image: 'mongo:7.0.31',
        command: ['mongod', '--replSet', 'rs0', '--bind_ip_all'],
        volumes: ['data:/data/db'],
        tmpfs: ['/data/configdb'],
      };
  const adapter = pg
    ? {
        volumes: ['credentials:/credentials:ro'],
        entrypoint: [
          'sh',
          '-ec',
          'export POSTGRES_PASSWORD="$$(cat /credentials/password)"; exec node dist/main',
        ],
      }
    : {};

  return {
    services: {
      database: {
        ...database,
        labels,
        stop_grace_period: '60s',
        healthcheck: {
          interval: '3s',
          timeout: '8s',
          retries: 20,
          test: pg
            ? [
                'CMD',
                'pg_isready',
                '-h',
                '127.0.0.1',
                '-U',
                'postgres',
                '-d',
                'kurrentdb_adapter',
              ]
            : [
                'CMD',
                'mongosh',
                '--quiet',
                'mongodb://127.0.0.1:27017/admin?directConnection=true',
                '--eval',
                mongoReady,
              ],
        },
      },
      adapter: {
        ...adapter,
        image,
        labels,
        stop_grace_period: '60s',
        pull_policy: 'never',
        ports: ['127.0.0.1::2113'],
        depends_on: { database: { condition: 'service_healthy' } },
        environment: {
          EVENT_STORE_BACKEND: backend,
          ...(pg
            ? { POSTGRES_HOST: 'database' }
            : {
                MONGODB_URI:
                  'mongodb://database:27017/?replicaSet=rs0&w=majority&journal=true',
                MONGODB_DATABASE: 'kurrentdb_adapter',
              }),
        },
      },
    },
    networks: { default: { labels } },
    volumes: { data: { labels }, ...(pg ? { credentials: { labels } } : {}) },
  };
}

type Container = {
  service: string;
  state: string;
  health: string;
  image: string;
  id: string;
  ports: Port[];
};
type Inventory = {
  backend?: Backend;
  containers: Container[];
  volumes: string[];
  network: boolean;
};

function lines(value: string) {
  return value.split('\n').filter(Boolean);
}

async function local() {
  const endpoint =
    (!process.env.DOCKER_CONTEXT && process.env.DOCKER_HOST) ||
    (await docker([
      'context',
      'inspect',
      '--format',
      '{{.Endpoints.docker.Host}}',
    ]));

  if (!endpoint.startsWith('unix://') && !endpoint.startsWith('npipe://')) {
    throw new Error('Compose requires a local Docker socket');
  }

  const version = await docker(['version', '--format', '{{.Server.Version}}']);

  if (!(Number.parseInt(version, 10) >= 28)) {
    throw new Error('Loopback publishing requires Docker Engine >= 28');
  }
}

export async function composeNames() {
  const args = [
    '--filter',
    `label=${owner}`,
    '--format',
    `{{.Label "${owner}"}}`,
  ];
  const results = await Promise.all([
    docker(['volume', 'ls', ...args]),
    docker(['ps', '-a', ...args]),
    docker(['network', 'ls', ...args]),
  ]);

  return [...new Set(results.flatMap(lines))].filter(validName).sort();
}

async function inventory(
  name: string,
  requested?: Backend,
): Promise<Inventory> {
  const id = project(name);
  const filter = ['--filter', `label=${projectLabel}=${id}`];
  const [ids, volumes, networks] = await Promise.all([
    docker(['ps', '-aq', ...filter]),
    docker(['volume', 'ls', '--format', '{{.Name}}']),
    docker(['network', 'ls', '--format', '{{.Name}}']),
  ]);
  const result: Inventory = {
    backend: requested,
    containers: [],
    volumes: [],
    network: false,
  };

  function check(labels: Labels) {
    const backend = labels?.[engine];

    if (backend !== 'postgres' && backend !== 'mongodb') {
      throw new Error(`Unmanaged resource in ${id}`);
    }

    checkOwner(labels, name, result.backend ?? backend);
    result.backend = backend;
  }

  for (const volume of lines(volumes).filter(
    (v) => v === `${id}_data` || v === `${id}_credentials`,
  )) {
    check(
      JSON.parse(
        await docker([
          'volume',
          'inspect',
          volume,
          '--format',
          '{{json .Labels}}',
        ]),
      ) as Labels,
    );
    result.volumes.push(volume);
  }

  if (lines(networks).includes(`${id}_default`)) {
    check(
      JSON.parse(
        await docker([
          'network',
          'inspect',
          `${id}_default`,
          '--format',
          '{{json .Labels}}',
        ]),
      ) as Labels,
    );
    result.network = true;
  }

  if (ids) {
    const rows = JSON.parse(
      await docker(['container', 'inspect', ...lines(ids)]),
    ) as {
      Config: { Labels: Labels; Image: string };
      State: { Status: string; Health?: { Status: string } };
      Image: string;
      NetworkSettings: { Ports: Record<string, Port[]> };
    }[];

    for (const row of rows) {
      const labels = row.Config.Labels;

      check(labels);
      const service = labels['com.docker.compose.service'];

      if (
        !['database', 'adapter'].includes(service) ||
        result.containers.some((c) => c.service === service)
      ) {
        throw new Error('Unexpected Compose service');
      }

      result.containers.push({
        service,
        state: row.State.Status,
        health: row.State.Health?.Status ?? '',
        image: row.Config.Image,
        id: row.Image,
        ports: row.NetworkSettings.Ports['2113/tcp'] ?? [],
      });
    }
  }

  return result;
}

async function status(info: Inventory) {
  const adapter = info.containers.find((c) => c.service === 'adapter');
  const db = info.containers.find((c) => c.service === 'database');

  if (!info.containers.length) {
    return { state: info.network ? 'incomplete' : 'down' };
  }

  if (adapter?.state === 'exited' && db?.state === 'exited') {
    return { state: 'paused' };
  }

  if (adapter?.state !== 'running' || db?.health !== 'healthy') {
    return { state: 'incomplete' };
  }

  const url = binding(adapter.ports);

  try {
    await run(process.execPath, [probe, url], 5000);

    return { state: 'ready', url };
  } catch {
    return { state: 'unreachable' };
  }
}

export async function listCompose(names: string[]) {
  for (const name of names) {
    const info = await inventory(name);
    const result = await status(info);

    emit({ name, backend: info.backend, runtime: 'compose', ...result });
  }
}

async function confirm(name: string, volumes: string[]) {
  if (!process.stdin.isTTY) {
    throw new Error('Interactive confirmation required for destroy');
  }

  const prompt = createInterface({
    input: process.stdin,
    output: process.stderr,
  });

  try {
    return (
      (await prompt.question(
        `Delete ${volumes.join(', ')}? Type ${project(name)}: `,
      )) === project(name)
    );
  } finally {
    prompt.close();
  }
}

export async function manageCompose(
  action: string,
  name: string,
  requested?: Backend,
) {
  await local();
  const before = await inventory(name, requested);
  const backend = before.backend;

  if (!backend) {
    throw new Error(`Unknown Compose environment ${name}`);
  }

  const id = project(name);

  if (action === 'status' || action === 'url') {
    const result = await status(before);

    if (action === 'url' && !result.url) {
      throw new Error(`${name}: ${result.state}`);
    }

    return emit(
      { name, backend, runtime: 'compose', ...result },
      action === 'url' ? result.url : undefined,
    );
  }

  if (action === 'destroy' && !(await confirm(name, before.volumes))) {
    return emit({ name, state: 'cancelled' }, 'Cancelled');
  }

  const previous = before.containers.find(
    (c) => c.service === 'adapter',
  )?.image;
  const image =
    action === 'up'
      ? `kurrentdb-adapter:kcli-${randomUUID()}`
      : (previous ?? 'kurrentdb-adapter:unused');
  const doc = JSON.stringify(definition(name, backend, image));
  const compose = (...args: string[]) =>
    run(
      'docker',
      [
        'compose',
        '--env-file',
        process.platform === 'win32' ? 'NUL' : '/dev/null',
        '-p',
        id,
        '-f',
        '-',
        ...args,
      ],
      180000,
      doc,
    );

  if (action === 'logs') {
    return emit({
      name,
      runtime: 'compose',
      logs: redact(
        await compose('logs', '--no-color', '--tail', '150', 'adapter'),
      ),
    });
  }

  if (action === 'restart' && !previous) {
    throw new Error(`Run kcli env up ${name} first`);
  }

  await docker(['compose', 'version']);
  const handle = await acquire(id, backend);

  try {
    const current = await inventory(name, backend);

    if (JSON.stringify(current) !== JSON.stringify(before)) {
      throw new Error('Environment changed while acquiring lock; retry');
    }

    if (action === 'up' || action === 'restart') {
      await launch(backend);
    } else {
      await remove(backend);
    }
  } catch (error) {
    const detail = await compose('ps', '--all').catch(
      () => 'Compose status unavailable',
    );

    throw new Error(
      `${id}: ${String(error)}\n${redact(detail)}\nInspect: kcli env logs ${name}; clean up: kcli env down ${name}`,
    );
  } finally {
    await docker(['rm', '-v', handle]);
  }

  async function launch(backend: Backend) {
    if (action === 'up') {
      console.error(`→ Building ${image}`);
      await docker(['build', '-t', image, '.'], 300000);
    } else {
      await compose('stop');
    }

    const expected = await docker([
      'image',
      'inspect',
      image,
      '--format',
      '{{.Id}}',
    ]);

    console.error(`→ Starting ${id} with ${backend}`);
    await compose('up', '--detach', '--wait', '--wait-timeout', '90');

    for (let attempt = 0; attempt < 5; attempt++) {
      const current = await inventory(name, backend);
      const running = current.containers.find((c) => c.service === 'adapter');

      if (running?.image !== image || running.id !== expected) {
        throw new Error('Unexpected running adapter image');
      }

      const { url } = await status(current);

      if (url) {
        return emit(
          {
            name,
            backend,
            runtime: 'compose',
            state: 'ready',
            url,
            image,
            imageId: expected,
          },
          `${name}: ready (${backend}, compose)\nImage: ${image} ${expected}\nConnection: ${url}\nStop: kcli env down ${name}`,
        );
      }

      await delay(800);
    }

    throw new Error('Adapter failed SDK readiness check');
  }

  async function remove(backend: Backend) {
    if (action === 'stop') {
      await compose('stop');
    } else {
      await compose('down', ...(action === 'destroy' ? ['--volumes'] : []));
    }

    const after = await inventory(name, backend);

    if (action === 'stop') {
      if (after.containers.some((c) => c.state !== 'exited')) {
        throw new Error('Container still active');
      }
    } else if (after.containers.length || after.network) {
      throw new Error('Runtime resources remain');
    }

    if (
      action === 'destroy'
        ? after.volumes.length
        : after.volumes.join() !== before.volumes.join()
    ) {
      throw new Error('Unexpected volume state');
    }

    const state =
      action === 'destroy' ? 'destroyed' : (await status(after)).state;

    emit({ name, backend, runtime: 'compose', state }, `${name}: ${state}`);
  }
}

// Docker reserves container names atomically, even across independent CLI processes.
async function acquire(id: string, backend: Backend) {
  const lock = `${id}-operation`;
  const handle = await docker(
    [
      'create',
      '--name',
      lock,
      '--network',
      'none',
      '--pull',
      'missing',
      backend === 'postgres' ? 'postgres:16-alpine' : 'mongo:7.0.31',
      'true',
    ],
    150000,
  );

  return handle;
}
