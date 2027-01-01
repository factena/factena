import { emit } from './output.js';
import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { createConnection, createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { createInterface } from 'node:readline/promises';
import { createHash, randomUUID } from 'node:crypto';
import {
  mkdir,
  readFile,
  readdir,
  lstat,
  writeFile,
  rename,
  unlink,
  rm,
} from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { parseEnv } from 'node:util';
import { root, run } from './process.js';
import { validName, type Backend } from './command.js';

const scope = createHash('sha256').update(root).digest('hex').slice(0, 16);
const dir = join(homedir(), '.local', 'state', 'kcli', scope);
const file = (name: string) => join(dir, `${name}.json`);

async function directory() {
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const info = await lstat(dir);

  if (
    !info.isDirectory() ||
    (process.getuid &&
      (info.uid !== process.getuid() || (info.mode & 0o077) !== 0))
  ) {
    throw new Error('Unsafe factena state directory');
  }
}

export async function localNames() {
  await directory();

  return (await readdir(dir))
    .filter((f) => f.endsWith('.json'))
    .map((f) => f.slice(0, -5))
    .filter(validName)
    .sort();
}

async function config(backend: Backend) {
  const dotenv = await readFile(join(root, '.env'), 'utf8').catch(
    (error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') {
        throw error;
      }

      return '';
    },
  );
  const vars = parseEnv(dotenv);
  const key = backend === 'postgres' ? 'POSTGRES_URL' : 'MONGODB_URI';
  const url =
    process.env[key] ||
    process.env.DATABASE_URL ||
    vars[key] ||
    vars.DATABASE_URL ||
    '';

  return connection(
    backend,
    url,
    process.env.MONGODB_DATABASE || vars.MONGODB_DATABASE,
  );
}

export function connection(
  backend: Backend,
  url: string,
  database?: string,
): NodeJS.ProcessEnv {
  if (backend === 'postgres') {
    const parsed = URL.parse(url);

    if (
      !parsed ||
      !['postgres:', 'postgresql:'].includes(parsed.protocol) ||
      !parsed.hostname ||
      parsed.pathname.length < 2
    ) {
      throw new Error(
        'Expected PostgreSQL URL with database in POSTGRES_URL or DATABASE_URL',
      );
    }

    return { POSTGRES_URL: url };
  }

  const invalid = () =>
    new Error(
      'Expected MongoDB replica set URI and database in MONGODB_URI or DATABASE_URL',
    );

  if (!/^mongodb(\+srv)?:\/\//.test(url)) {
    throw invalid();
  }

  const [address, query] = url.split('?');
  const index = address.indexOf('/', address.indexOf('://') + 3);
  let db = '';

  try {
    db = index < 0 ? '' : decodeURIComponent(address.slice(index + 1));
  } catch {
    throw invalid();
  }

  if (!db) {
    db = database ?? '';
  }

  if (
    !db ||
    !validDatabase(db) ||
    (!url.startsWith('mongodb+srv:') &&
      !new URLSearchParams(query).get('replicaSet'))
  ) {
    throw invalid();
  }

  return { MONGODB_URI: url, MONGODB_DATABASE: db };
}

function validDatabase(db: string) {
  return (
    /^[a-zA-Z0-9_-]+$/.test(db) &&
    !['admin', 'config', 'local'].includes(db.toLowerCase())
  );
}

export async function listLocal() {
  for (const name of await localNames()) {
    await manageLocal('status', name);
  }
}

type Live = { instance: string; pid: number; port: number };
type State = {
  backend: Backend;
  build: string;
  state: 'ready' | 'paused' | 'down';
  live?: Live;
  history: string[];
};
const uuid =
  /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const output = (build: string) => join(root, '.tmp', 'kcli-local', build);
const socket = (instance: string) =>
  process.platform === 'win32'
    ? String.raw`\\.\pipe\kcli-${instance}`
    : join(dir, instance + '.sock');
const url = (port: number) => `kurrentdb://127.0.0.1:${port}?tls=false`;
const probe = fileURLToPath(new URL('./probe.js', import.meta.url));

async function load(name: string): Promise<State | undefined> {
  const text = await readFile(file(name), 'utf8').catch(
    (error: NodeJS.ErrnoException) => {
      if (error.code !== 'ENOENT') {
        throw error;
      }

      return undefined;
    },
  );

  if (text === undefined) {
    return undefined;
  }

  const data = JSON.parse(text) as State;
  const live = data.live;

  if (
    !uuid.test(data.build) ||
    !['postgres', 'mongodb'].includes(data.backend) ||
    !['ready', 'paused', 'down'].includes(data.state) ||
    !Array.isArray(data.history) ||
    (live &&
      (!uuid.test(live.instance) ||
        !Number.isSafeInteger(live.pid) ||
        live.pid < 2 ||
        !Number.isInteger(live.port) ||
        live.port < 1 ||
        live.port > 65535)) ||
    !!live !== (data.state === 'ready')
  ) {
    throw new Error('Invalid local environment record');
  }

  return data;
}

async function save(name: string, state: State) {
  const tmp = file(name) + '.' + randomUUID();

  state.history = [
    ...state.history.slice(-29),
    `${new Date().toISOString()} ${state.state} ${state.live?.pid ?? '-'}`,
  ];
  await writeFile(tmp, JSON.stringify(state), { flag: 'wx', mode: 0o600 });
  await rename(tmp, file(name));
}

// Never send a signal to a PID read from disk, even when it still exists.
export function control(live: Live, stop: boolean): Promise<void> {
  return new Promise((resolve, reject) => {
    const client = createConnection(socket(live.instance));
    let pending = '',
      identified = false;

    const fail = () => {
      client.destroy();
      reject(
        new Error(
          'Local process identity or shutdown unconfirmed; no PID signalled',
        ),
      );
    };

    client.setTimeout(stop ? 30000 : 2000, fail);
    client.on('error', fail);
    client.on('end', fail);
    client.setEncoding('utf8').on('data', (chunk: string) => {
      pending += chunk;

      if (pending.length > 160) {
        fail();

        return;
      }

      if (!pending.endsWith('\n')) {
        return;
      }

      if (identified) {
        if (pending !== 'closed\n') {
          fail();

          return;
        }
      } else {
        if (pending !== `${live.instance}:${live.pid}:${live.port}\n`) {
          fail();

          return;
        }

        if (stop) {
          identified = true;
          pending = '';
          client.write(`stop:${live.instance}\n`);

          return;
        }
      }

      client.destroy();
      resolve();
    });
  });
}

function alive(pid: number) {
  try {
    process.kill(pid, 0);

    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ESRCH') {
      return false;
    }

    throw error;
  }
}

async function ensureClosed(live: Live) {
  for (let i = 0; i < 60 && alive(live.pid); i++) {
    await delay(100);
  }

  if (alive(live.pid)) {
    throw new Error('Adapter process still present');
  }

  await new Promise<void>((resolve, reject) => {
    const check = createServer();

    check.once('error', () => reject(new Error('Adapter port still in use')));
    check.listen(live.port, '127.0.0.1', () => check.close(() => resolve()));
  });
}

async function stop(name: string, state: State, phase: 'down' | 'paused') {
  if (state.live) {
    if (alive(state.live.pid)) {
      await control(state.live, true);
    }

    await ensureClosed(state.live);
  }

  delete state.live;
  state.state = phase;
  await save(name, state);
}

async function inspect(name: string, state: State, action: string) {
  if (action === 'logs') {
    return emit({ name, runtime: 'local', logs: state.history.join('\n') });
  }

  let status: string = state.state;

  if (state.live) {
    try {
      await control(state.live, false);
      await run(process.execPath, [probe, url(state.live.port)], 6000);
    } catch {
      status = 'unreachable';
    }
  }

  if (action === 'url') {
    if (!state.live || status !== 'ready') {
      throw new Error(`${name}: ${status}`);
    }

    return emit(
      {
        name,
        runtime: 'local',
        backend: state.backend,
        state: status,
        url: url(state.live.port),
      },
      url(state.live.port),
    );
  }

  emit({
    name,
    runtime: 'local',
    backend: state.backend,
    state: status,
    url: status === 'ready' && state.live ? url(state.live.port) : undefined,
    pid: state.live?.pid,
  });
}

async function launch(
  name: string,
  state: State,
  credentials: NodeJS.ProcessEnv,
) {
  const instance = randomUUID();
  const host = fileURLToPath(new URL('./local-host.js', import.meta.url));
  const child = fork(host, [state.build, socket(instance), instance], {
    cwd: root,
    execArgv: [],
    detached: true,
    stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
    env: {
      ...credentials,
      EVENT_STORE_BACKEND: state.backend,
      LOG_PRETTY: 'false',
      HOME: homedir(),
      SystemRoot: process.env.SystemRoot,
    },
  });
  const error = new Error(
    `Local ${state.backend} adapter failed to start. Check the external database, schema permissions and URL.`,
  );

  try {
    const port = await new Promise<number>((resolve, reject) => {
      const timer = setTimeout(() => reject(error), 45000);

      const fail = () => {
        clearTimeout(timer);
        reject(error);
      };

      child.once('error', fail);
      child.once('exit', fail);
      child.once('message', (message) => {
        clearTimeout(timer);

        if (typeof message === 'number' && message > 0) {
          resolve(message);
        } else {
          fail();
        }
      });
    });

    if (!child.pid) {
      throw error;
    }

    const live = { pid: child.pid, port, instance };

    await control(live, false);
    await run(process.execPath, [probe, url(port)], 10000);
    state.live = live;
    state.state = 'ready';
    await save(name, state);
    child.send('adopt');
    child.unref();
    emit(
      {
        name,
        backend: state.backend,
        runtime: 'local',
        state: 'ready',
        url: url(port),
        pid: live.pid,
      },
      `${name}: ready (${state.backend}, local, PID ${live.pid})\nConnection: ${url(port)}\nStop: factena env down ${name}`,
    );
  } catch (cause) {
    if (child.connected) {
      child.disconnect();
    }

    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
    }

    throw cause;
  }
}

async function confirm(name: string) {
  if (!process.stdin.isTTY) {
    throw new Error('Interactive confirmation required for destroy');
  }

  const reader = createInterface({
    input: process.stdin,
    output: process.stderr,
  });

  try {
    return (
      (await reader.question(
        `Forget local adapter only; external DB untouched. Type ${name}: `,
      )) === name
    );
  } finally {
    reader.close();
  }
}

async function buildAdapter(build: string) {
  console.error('→ Building standalone adapter');
  await run(
    process.execPath,
    [
      join(root, 'node_modules/typescript/bin/tsc'),
      '-p',
      'tsconfig.build.json',
      '--outDir',
      output(build),
      '--incremental',
      'false',
      '--sourceMap',
      'false',
      '--declaration',
      'false',
    ],
    120000,
  );
}

export async function manageLocal(
  action: string,
  name: string,
  requested?: Backend,
) {
  if (!validName(name)) {
    throw new Error('Invalid environment name');
  }

  await directory();
  const lock = file(name) + '.lock';

  await mkdir(lock, { mode: 0o700 });

  try {
    const old = await load(name);
    const backend = requested ?? old?.backend;

    if (!backend || (!old && action !== 'up')) {
      throw new Error('Unknown local environment ' + name);
    }

    if (old && backend !== old.backend) {
      throw new Error('Local backend mismatch');
    }

    if (old && ['status', 'url', 'logs'].includes(action)) {
      return await inspect(name, old, action);
    }

    if (old && ['stop', 'down', 'destroy'].includes(action)) {
      if (action === 'destroy' && !(await confirm(name))) {
        return emit({ name, state: 'cancelled' }, 'Cancelled');
      }

      await stop(name, old, action === 'stop' ? 'paused' : 'down');

      if (action === 'destroy') {
        await rm(output(old.build), { recursive: true, force: true });
        await unlink(file(name));
      }

      return emit(
        {
          name,
          backend,
          runtime: 'local',
          state: action === 'destroy' ? 'forgotten' : old.state,
        },
        `${name}: ${action === 'destroy' ? 'forgotten' : old.state}; external database untouched`,
      );
    }

    const credentials = await config(backend);
    const build = action === 'restart' && old ? old.build : randomUUID();
    const replace = old?.build !== build;

    try {
      if (replace) {
        await buildAdapter(build);
      }

      if (old?.live) {
        await stop(name, old, 'down');
      }

      await launch(
        name,
        { backend, build, state: 'down', history: old?.history ?? [] },
        credentials,
      );
    } catch (error) {
      if (replace) {
        await rm(output(build), { recursive: true, force: true });
      }

      throw error;
    }

    if (old && replace) {
      await rm(output(old.build), { recursive: true, force: true });
    }
  } finally {
    await rm(lock, { recursive: true });
  }
}
