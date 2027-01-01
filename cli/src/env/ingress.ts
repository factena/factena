import dns from 'node:dns/promises';
import net from 'node:net';
import { run } from './process.js';
import { execFile } from 'node:child_process';
import { createHash, createPrivateKey, X509Certificate } from 'node:crypto';
import { lstatSync } from 'node:fs';
import { lstat, mkdir, mkdtemp, readFile, rename, rm } from 'node:fs/promises';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const project = createHash('sha256')
  .update(new URL('../../../', import.meta.url).href)
  .digest('hex')
  .slice(0, 16);

function validLabel(value: string): boolean {
  return (
    /^[a-z0-9-]{1,63}$/.test(value) &&
    !value.startsWith('-') &&
    !value.endsWith('-')
  );
}

export function host(name: string): string {
  if (!validLabel(name)) {
    throw new Error('Ungültiger Umgebungsname');
  }

  return `${name}.adapter.localhost`;
}

export function caPath(): string {
  return join(
    homedir(),
    '.local',
    'state',
    'kurrentdb-adapter',
    project,
    'tls',
    'ca.crt',
  );
}

const request = [
  'req',
  '-new',
  '-newkey',
  'ec',
  '-pkeyopt',
  'ec_paramgen_curve:prime256v1',
  '-nodes',
  '-sha256',
];

async function checkCA(dir: string): Promise<void> {
  const key = join(dir, 'ca.key');
  const folder = await lstat(dir);
  const file = await lstat(key);

  if (
    !folder.isDirectory() ||
    !file.isFile() ||
    !(await lstat(caPath())).isFile() ||
    folder.mode & 0o077 ||
    file.mode & 0o077
  ) {
    throw new Error(`Unsichere CA-Berechtigungen: ${dir}`);
  }

  const ca = new X509Certificate(await readFile(caPath()));

  if (
    !ca.ca ||
    !ca.checkPrivateKey(createPrivateKey(await readFile(key))) ||
    Date.parse(ca.validTo) <= Date.now()
  ) {
    throw new Error(`Ungültige Entwicklungs-CA: ${dir}`);
  }
}

async function ensureCA(): Promise<void> {
  const dir = dirname(caPath());
  const parent = dirname(dir);

  await mkdir(parent, { recursive: true, mode: 0o700 });

  if (!lstatSync(dir, { throwIfNoEntry: false })) {
    // Publish the pair atomically, even when two environments start together.
    const stage = await mkdtemp(join(parent, 'ca-'));

    try {
      await exec(
        'openssl',
        [
          ...request,
          '-x509',
          '-days',
          '3650',
          '-subj',
          '/CN=kcli adapter.localhost',
          '-addext',
          'basicConstraints=critical,CA:TRUE,pathlen:0',
          '-addext',
          'keyUsage=critical,keyCertSign,cRLSign',
          '-keyout',
          'ca.key',
          '-out',
          'ca.crt',
        ],
        { cwd: stage, timeout: 10000 },
      );

      try {
        await rename(stage, dir);
      } catch (error) {
        if (
          !['EEXIST', 'ENOTEMPTY'].includes(
            (error as NodeJS.ErrnoException).code ?? '',
          )
        ) {
          throw error;
        }
      }
    } finally {
      await rm(stage, { recursive: true, force: true });
    }
  }

  await checkCA(dir);
}

export async function certificate(
  name: string,
): Promise<{ cert: Buffer; key: Buffer }> {
  const dns = host(name);

  await ensureCA();
  const dir = dirname(caPath());
  const cwd = await mkdtemp(join(dir, 'leaf-'));

  try {
    await exec(
      'openssl',
      [
        ...request,
        '-CA',
        caPath(),
        '-CAkey',
        join(dir, 'ca.key'),
        '-days',
        '90',
        '-subj',
        `/CN=${dns}`,
        '-addext',
        `subjectAltName=DNS:${dns}`,
        '-addext',
        'basicConstraints=critical,CA:FALSE',
        '-addext',
        'extendedKeyUsage=serverAuth',
        '-keyout',
        'tls.key',
        '-out',
        'tls.crt',
      ],
      { cwd, timeout: 10000 },
    );

    return {
      cert: await readFile(join(cwd, 'tls.crt')),
      key: await readFile(join(cwd, 'tls.key')),
    };
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }
}

const loopbacks = ['127.0.0.1', '::1'];
const image = 'alpine/socat:latest';
const owner = 'io.kcli.ingress';

type Ports = Record<string, { HostIp: string; HostPort: string }[]>;

type Bridge = {
  Config: {
    Labels: Record<string, string>;
    Image: string;
    Entrypoint: string[];
    Cmd: string[];
  };
  HostConfig: { NetworkMode: string; PortBindings: Ports };
  NetworkSettings: { Ports: Ports };
  State: { Running: boolean };
};

function loopbackOnly(ports: Ports): boolean {
  const bindings = ports?.['8443/tcp'];

  return (
    bindings?.length === 2 &&
    Object.keys(ports).length === 1 &&
    loopbacks.every((ip) =>
      bindings.some((b) => b.HostIp === ip && b.HostPort === '8443'),
    )
  );
}

function reachable(address: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const socket = net.connect(8443, address);

    socket.setTimeout(3000, () =>
      socket.destroy(new Error(`${address}:8443 Timeout`)),
    );
    socket.once('error', reject);
    socket.once('connect', () => {
      socket.destroy();
      resolve();
    });
  });
}

export async function setup(cluster: string, apply: boolean): Promise<void> {
  if (!validLabel(cluster)) {
    throw new Error('Ungültiger k3d-Cluster');
  }

  const network = `k3d-${cluster}`;
  const bridge = `kcli-ingress-${cluster}`;
  const cmd = [
    'TCP4-LISTEN:8443,reuseaddr,fork',
    `TCP4:${network}-server-0:443`,
  ];
  const addresses = await dns.lookup(host('probe'), { all: true });

  if (
    !addresses.length ||
    addresses.some((a) => !loopbacks.includes(a.address))
  ) {
    throw new Error('DNS: probe.adapter.localhost muss auf Loopback zeigen');
  }

  const ready = await run('kubectl', [
    '--context',
    network,
    '-n',
    'kube-system',
    'get',
    'deployment',
    'traefik',
    '-o',
    'jsonpath={.status.readyReplicas}',
  ]);

  if (!(Number(ready) > 0)) {
    throw new Error(`Traefik in ${network} nicht bereit`);
  }

  const version = await run('docker', [
    'version',
    '--format',
    '{{.Server.Version}}',
  ]);

  if (!(Number.parseInt(version, 10) >= 28)) {
    throw new Error('Sichere Loopback-Freigabe benötigt Docker Engine >= 28');
  }

  const existing = await run('docker', [
    'ps',
    '-aq',
    '--filter',
    `name=^/${bridge}$`,
  ]);

  if (apply !== true && !existing) {
    const missing = lstatSync(caPath(), { throwIfNoEntry: false })
      ? ''
      : ' und Projekt-CA';

    throw new Error(
      `${bridge} auf Loopback:8443${missing} fehlt. factena env setup --apply`,
    );
  }

  if (apply === true && !existing) {
    await ensureCA();
    await run(
      'docker',
      [
        'run',
        '-d',
        '--name',
        bridge,
        '--label',
        `${owner}=${network}`,
        '--network',
        network,
        '--restart',
        'unless-stopped',
        '--read-only',
        '--cap-drop',
        'ALL',
        '--user',
        '65534:65534',
        '--entrypoint',
        'socat',
        '-p',
        '127.0.0.1:8443:8443',
        '-p',
        '[::1]:8443:8443',
        image,
        ...cmd,
      ],
      120000,
    );
  }

  const [container] = JSON.parse(
    await run('docker', ['inspect', '--type', 'container', bridge]),
  ) as Bridge[];

  if (
    container.Config.Labels?.[owner] !== network ||
    container.Config.Image !== image ||
    JSON.stringify(container.Config.Entrypoint) !== JSON.stringify(['socat']) ||
    JSON.stringify(container.Config.Cmd) !== JSON.stringify(cmd) ||
    container.HostConfig.NetworkMode !== network ||
    !loopbackOnly(container.HostConfig.PortBindings)
  ) {
    throw new Error(`${bridge}: fremde oder unsichere Docker-Bridge`);
  }

  if (
    !container.State.Running ||
    !loopbackOnly(container.NetworkSettings.Ports)
  ) {
    throw new Error(
      `${bridge}: Loopback-Bridge nicht bereit. docker inspect ${bridge}`,
    );
  }

  if (apply === true) {
    if (existing) {
      await ensureCA();
    }
  } else {
    if (!lstatSync(caPath(), { throwIfNoEntry: false })) {
      throw new Error('Projekt-CA fehlt. factena env setup --apply');
    }

    await checkCA(dirname(caPath()));
  }

  await Promise.all(loopbacks.map(reachable));
  console.error(
    `Traefik ${network}: DNS und Loopback-TCP :8443 OK. Nur Projekt-CA: ${caPath()}`,
  );
}
