import { emit, type Addons } from './output.js';
import { randomBytes, randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline/promises';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { validName, type Backend } from './command.js';
import { identity, owner, prefix, storage, type Metadata } from './state.js';
import { run, redact } from './process.js';
import { setup, host, caPath, certificate } from './ingress.js';

let helm = process.env.HELM || 'helm';

async function checkHelm() {
  try {
    await run(helm, ['version', '--short']);
  } catch (error) {
    if (process.env.HELM || !String(error).includes('mise ERROR')) {
      throw error;
    }

    helm = await run('mise', ['which', '--tool', 'helm@3.19.0', 'helm']);
    await run(helm, ['version', '--short']);
  }
}

const probe = fileURLToPath(new URL('./probe.js', import.meta.url));
const claim = 'data-database-0';
const component = 'app.kubernetes.io/component';
const marker = { [owner]: 'env-v1' };
const progress = (message: string) => console.error(`→ ${message}`);

type Resource = {
  metadata: Metadata;
  kind: string;
  spec?: { replicas?: number; containers?: { image: string }[] };
  status?: {
    readyReplicas?: number;
    containerStatuses?: { image: string; imageID: string; ready: boolean }[];
  };
};

async function clusterTarget() {
  const context = await run('kubectl', ['config', 'current-context']);
  const cluster = context.slice(4);

  if (
    !/^k3d-[a-z0-9][a-z0-9-]*$/.test(context) ||
    context !== (process.env.KCLI_CONTEXT || 'k3d-k3s-default')
  ) {
    throw new Error(
      'Expected configured k3d context; check kubectl and KCLI_CONTEXT',
    );
  }

  const kube = (args: string[], ms?: number, input?: string) =>
    run('kubectl', ['--context', context, ...args], ms, input);

  await kube(['get', 'node', context + '-server-0', '-o', 'name']);

  return { context, cluster, kube };
}

type Target = Awaited<ReturnType<typeof clusterTarget>>;

function url(name: string) {
  return `kurrentdb://${host(name)}:8443?tls=true&tlsCaFile=${encodeURIComponent(caPath())}`;
}

async function verify(name: string) {
  let failure: unknown;

  for (let i = 0; i < 4; i++) {
    try {
      await run(process.execPath, [probe, url(name)], 6000);

      return;
    } catch (error) {
      failure = error;

      if (i < 3) {
        await delay(1000);
      }
    }
  }

  throw new Error(`SDK probe failed: ${String(failure)}`);
}

function resources(target: Target, name: string) {
  const namespace = prefix + name;
  const k = (args: string[], ms?: number, input?: string) =>
    target.kube(['-n', namespace, ...args], ms, input);
  const h = (args: string[]) =>
    run(
      helm,
      ['--kube-context', target.context, '-n', namespace, ...args],
      120000,
    );

  async function get(kind: string): Promise<Resource | undefined> {
    const data = await k(['get', kind, '--ignore-not-found', '-o', 'json']);

    return data ? (JSON.parse(data) as Resource) : undefined;
  }

  async function list(kind: string): Promise<Resource[]> {
    return (
      JSON.parse(await k(['get', kind, '-o', 'json'])) as { items: Resource[] }
    ).items;
  }

  async function status(meta: Metadata) {
    const { backend, image } = identity(meta, name);
    const items = await list('deployment,statefulset,ingress,pod,pvc');
    const adapter = items.find(
      (i) => i.kind === 'Deployment' && i.metadata.name === 'adapter',
    );
    const db = items.find(
      (i) => i.kind === 'StatefulSet' && i.metadata.name === 'database',
    );
    const pods = items.filter((i) => i.kind === 'Pod');
    let state = 'incomplete';

    if (
      !adapter &&
      !db &&
      !pods.length &&
      !items.some((i) => i.kind === 'Ingress')
    ) {
      state = items.some((i) => i.metadata.name === claim) ? 'down' : 'empty';
    } else if (
      adapter?.spec?.replicas === 0 &&
      db?.spec?.replicas === 0 &&
      !pods.length
    ) {
      state = 'paused';
    } else if (
      adapter?.status?.readyReplicas &&
      db?.status?.readyReplicas &&
      items.some((i) => i.kind === 'Ingress') &&
      readyAdapter(pods, image)
    ) {
      try {
        await run(process.execPath, [probe, url(name)], 6000);
        state = 'ready';
      } catch {
        state = 'unreachable';
      }
    }

    return {
      name,
      backend,
      runtime: 'kubernetes' as const,
      context: target.context,
      state,
      url: state === 'ready' ? url(name) : undefined,
      ...addonDetails(name, readAddons(meta), state === 'ready'),
    };
  }

  return { k, h, namespace, get, list, status };
}

export async function hasKubernetesEnvironment(name: string) {
  // Discovery must not require a cluster on a Compose-only workstation.
  const target = await clusterTarget().catch(() => undefined);

  if (!target) {
    return false;
  }

  return !!(await resources(target, name).get(`namespace/${prefix + name}`));
}

export async function administer(action: string, apply: boolean) {
  const target = await clusterTarget();

  if (action === 'setup') {
    await checkHelm();
    await run('k3d', ['version']);
    await run('docker', ['info', '--format', '{{.ServerVersion}}']);
    await target.kube(['get', 'ingressclass', 'traefik']);

    return setup(target.cluster, apply);
  }

  const data = await target.kube([
    'get',
    'ns',
    '-l',
    `${owner}=env-v1`,
    '-o',
    'json',
  ]);

  for (const item of (JSON.parse(data) as { items: Resource[] }).items) {
    const name = item.metadata.name.slice(prefix.length);

    emit(await resources(target, name).status(item.metadata));
  }
}

async function confirmDestroy(context: string, namespace: string) {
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
        `Delete ${context}/${namespace}, including PVC ${claim}? Type ${namespace}: `,
      )) === namespace
    );
  } finally {
    prompt.close();
  }
}

export async function manage(
  action: string,
  name: string,
  requested?: Backend,
  requestedAddons: Addons = 'none',
) {
  const target = await clusterTarget();
  const { context, cluster } = target;
  const { namespace, k, h, get, list, status } = resources(target, name);
  let ns = await get(`namespace/${namespace}`);
  const addons =
    action === 'restart' ? readAddons(ns?.metadata) : requestedAddons;

  if (!ns && (action !== 'up' || !requested)) {
    throw new Error(
      `Unknown environment ${name}. Use factena env up postgres|mongodb [--name ...]`,
    );
  }

  if (ns) {
    identity(ns.metadata, name, requested);
  }

  if (ns && (action === 'status' || action === 'url')) {
    const result = await status(ns.metadata);

    if (action === 'url' && result.state !== 'ready') {
      throw new Error(`${name}: ${result.state}`);
    }

    return emit(result, action === 'url' ? result.url : undefined);
  }

  if (action === 'logs') {
    return emit({
      name,
      runtime: 'kubernetes',
      logs: redact(await k(['logs', 'deployment/adapter', '--tail=150'])),
    });
  }

  if (action === 'restart' && !ns?.metadata.annotations?.['kcli.dev/image']) {
    throw new Error('No verified image; run up');
  }

  if (action === 'destroy' && !(await confirmDestroy(context, namespace))) {
    return emit({ name, state: 'cancelled' }, 'Cancelled');
  }

  await checkHelm();

  if (action === 'up' || action === 'restart') {
    progress('Checking ingress and project CA');
    await setup(cluster, false);
  }

  if (!ns) {
    const data = await target.kube(
      ['create', '-f', '-', '-o', 'json'],
      20000,
      JSON.stringify({
        apiVersion: 'v1',
        kind: 'Namespace',
        metadata: {
          name: namespace,
          labels: { ...marker, [storage]: requested },
        },
      }),
    );

    ns = JSON.parse(data) as Resource;
  }

  const metadata = ns.metadata;
  const {
    backend,
    uid,
    image: previous,
  } = identity(ns.metadata, name, requested);

  const guard = async () => {
    const current = await get(`namespace/${namespace}`);

    if (!current || identity(current.metadata, name, backend).uid !== uid) {
      throw new Error('Namespace changed');
    }
  };

  const lock = await k([
    'create',
    'configmap',
    'kcli-operation',
    `--from-literal=action=${action}`,
    '-o',
    'jsonpath={.metadata.uid}',
  ]);
  let phase = 'preflight';

  const step = (value: string) => {
    phase = value;
    progress(`${context}/${namespace}: ${value}`);
  };

  try {
    await guard();
    const { existing, tls, installed, password } = await inspect();

    if (action !== 'up') {
      await shutdown();

      if (action !== 'restart') {
        return;
      }
    }

    await start();

    async function inspect() {
      const existing = await get('pvc/' + claim);

      const password = await get('secret/database-password');

      if (
        [existing, password].some(
          (item) => item && !ownedDatabase(item.metadata, backend),
        )
      ) {
        throw new Error('Unexpected storage owner');
      }

      const tls = await get('secret/kcli-tls');

      if (tls && tls.metadata.labels?.[owner] !== 'env-v1') {
        throw new Error('Unexpected TLS secret owner');
      }

      const releases = JSON.parse(await h(['list', '--all', '-o', 'json'])) as {
        name: string;
        chart: string;
      }[];

      if (
        releases.some(
          (item) => item.name !== 'kcli' || !item.chart.startsWith('kcli-env-'),
        )
      ) {
        throw new Error('Foreign Helm release');
      }

      const installed = releases.length > 0;

      return { existing, tls, installed, password };
    }

    async function drain(role: 'adapter' | 'database') {
      const resource =
        role === 'adapter' ? 'deployment/adapter' : 'statefulset/database';
      const current = await get(resource);

      if (current) {
        if (
          current.metadata.annotations?.['meta.helm.sh/release-name'] !== 'kcli'
        ) {
          throw new Error('Unexpected resource owner');
        }

        await k(['scale', resource, '--replicas=0']);
      }

      const selector = `${component}=${role}`;

      if (await k(['get', 'pods', '-l', selector, '-o', 'name'])) {
        await k(
          ['wait', '--for=delete', 'pod', '-l', selector, '--timeout=65s'],
          70000,
        );
      }

      if (await k(['get', 'pods', '-l', selector, '-o', 'name'])) {
        throw new Error(`${role} still running`);
      }
    }

    async function shutdown() {
      if (installed) {
        step('Stopping adapter');
        await drain('adapter');
        step('Stopping database');
        await drain('database');
      }

      if (action === 'stop') {
        if (installed) {
          await h([
            'upgrade',
            'kcli',
            'deploy/env',
            '--reuse-values',
            '--set-string',
            'phase=paused',
            '--wait',
            '--timeout',
            '90s',
          ]);
        }

        return emit(await status(metadata));
      }

      if (action !== 'restart') {
        step('Removing runtime');
        await guard();

        if (installed) {
          await h(['uninstall', 'kcli', '--wait', '--timeout', '90s']);
        }

        if (tls) {
          await k(['delete', 'secret/kcli-tls']);
        }

        if ((await list('pod,deploy,sts,svc,ingress,networkpolicy')).length) {
          throw new Error('Runtime resources remain');
        }

        const retained = await get('pvc/' + claim);

        if (existing && retained?.metadata.uid !== existing.metadata.uid) {
          throw new Error('Storage identity changed');
        }

        if (action === 'destroy') {
          await guard();

          if (retained && existing) {
            await k(['delete', 'pvc/' + claim, '--timeout=60s'], 65000);
          }

          if (await get('pvc/' + claim)) {
            throw new Error('Storage still present');
          }

          if (password) {
            if (
              (await get('secret/database-password'))?.metadata.uid !==
              password.metadata.uid
            ) {
              throw new Error('Database secret changed');
            }

            await k(['delete', 'secret/database-password']);

            if (await get('secret/database-password')) {
              throw new Error('Database secret still present');
            }
          }

          if (previous) {
            await k(['annotate', 'namespace', namespace, 'kcli.dev/image-']);
          }

          emit(
            { name, backend, runtime: 'kubernetes', state: 'destroyed' },
            `${name}: destroyed; empty namespace reserved`,
          );
        } else {
          emit(
            { name, backend, runtime: 'kubernetes', state: 'down' },
            `${name}: down${retained ? ' (data retained)' : ''}`,
          );
        }

        return;
      }
    }

    async function start() {
      let image = previous;

      if (action === 'up') {
        image = `factena:env-${randomUUID()}`;
        step(`Building ${image}`);
        await run('docker', ['build', '-t', image, '.'], 300000);
        const images = [image];

        if (addons === 'lab') {
          const worker = image.replace('factena:', 'factena-cli:');

          step(`Building idle lab worker ${worker}`);
          await run(
            'docker',
            ['build', '-f', 'cli/Dockerfile', '-t', worker, '.'],
            300000,
          );
          images.push(worker);
        }

        step('Importing into k3d');
        await run('k3d', ['image', 'import', ...images, '-c', cluster], 180000);
      }

      if (
        !image ||
        !/^(?:factena:env-|kurrentdb-adapter:kcli-)[0-9a-f-]{36}$/.test(image)
      ) {
        throw new Error('No verified image; run up');
      }

      await guard();
      step('Checking imported image');
      const imageId = await run('docker', [
        'exec',
        context + '-server-0',
        'crictl',
        'inspecti',
        '-o',
        'go-template',
        '--template',
        '{{.status.id}}',
        image,
      ]);

      if (!/^sha256:[a-f0-9]{64}$/.test(imageId)) {
        throw new Error('No image in k3d containerd');
      }

      const { cert, key } = await certificate(name);

      await k(
        ['apply', '--server-side', '--field-manager=kcli', '-f', '-'],
        20000,
        JSON.stringify({
          apiVersion: 'v1',
          kind: 'Secret',
          metadata: { name: 'kcli-tls', labels: marker },
          type: 'kubernetes.io/tls',
          data: {
            'tls.crt': cert.toString('base64'),
            'tls.key': key.toString('base64'),
          },
        }),
      );
      const deploy = (state: string) =>
        h([
          'upgrade',
          '--install',
          'kcli',
          'deploy/env',
          '--reset-values',
          '--set-string',
          `backend=${backend},host=${host(name)},image=${image},phase=${state},addons=${addons}`,
          '--wait',
          '--timeout',
          '90s',
        ]);

      if (installed && action === 'up') {
        step('Draining previous adapter');
        await drain('adapter');
      }

      step(`Waiting for ${backend}`);
      await deploy('database');
      await k(
        ['wait', '--for=condition=Ready', 'pod/database-0', '--timeout=80s'],
        85000,
      );
      step('Deploying adapter and TLS ingress');
      await deploy('ready');
      const pods = await list('pods');
      const running = readyAdapter(pods, image);

      if (!running?.imageID?.endsWith(imageId)) {
        throw new Error('Running image does not match rollout');
      }

      step('Verifying gRPC via official client');
      await verify(name);
      await k([
        'annotate',
        'namespace',
        namespace,
        `kcli.dev/image=${image}`,
        `kcli.dev/addons=${addons}`,
        '--overwrite',
      ]);
      const details = addonDetails(name, addons, true);

      emit(
        {
          name,
          backend,
          context,
          runtime: 'kubernetes',
          state: 'ready',
          url: url(name),
          image,
          imageId: running.imageID,
          ...details,
        },
        `${name}: ready (${backend}, ${context}/${namespace})\nImage: ${image} ${running.imageID}\nConnection: ${url(name)}${details.grafana ? `\nGrafana: ${details.grafana}\nPrometheus: ${details.prometheus}` : ''}\nStop: factena env down ${name}`,
      );
    }
  } catch (error) {
    const pods = await k(['get', 'pods', '--no-headers'], 5000).catch(
      () => '(pod state unavailable)',
    );

    throw new Error(
      `${phase}: ${String(error)}\n${pods}\nInspect: factena env status ${name} / factena env logs ${name}; clean up: factena env down ${name}`,
    );
  } finally {
    await guard();

    if ((await get('configmap/kcli-operation'))?.metadata.uid === lock) {
      await k(['delete', 'configmap/kcli-operation']);
    }
  }
}

function ownedDatabase(meta: Metadata, backend: Backend) {
  const labels = meta.labels;

  return (
    labels?.[component] === 'database' &&
    labels['app.kubernetes.io/instance'] === 'kcli' &&
    labels['app.kubernetes.io/name'] === 'kcli-env' &&
    labels['kcli.backend'] === backend
  );
}

// containerd may display another tag pointing at the same image. Check the
// requested tag in the pod spec and the runtime content ID separately.
function readyAdapter(pods: Resource[], image?: string) {
  const pod = pods.find(
    (item) =>
      item.metadata.labels?.[component] === 'adapter' &&
      !item.metadata.deletionTimestamp,
  );
  const running = pod?.status?.containerStatuses?.[0];

  return image && pod?.spec?.containers?.[0]?.image === image && running?.ready
    ? running
    : undefined;
}

// Single, explicitly requested smoke workload. Never create an auto-restarting Job.
export async function runEnvironmentSmoke(name: string) {
  if (!validName(name)) {
    throw new Error('Invalid environment name');
  }

  const target = await clusterTarget();
  const { namespace, k, get, status } = resources(target, name);
  const meta = (await get(`namespace/${namespace}`))?.metadata;

  if (
    !meta ||
    readAddons(meta) !== 'lab' ||
    (await status(meta)).state !== 'ready'
  ) {
    throw new Error(`Expected a ready --lab environment: ${name}`);
  }

  const deployment = await get('deployment/lab-worker');

  if (
    deployment?.metadata.annotations?.['meta.helm.sh/release-name'] !==
      'kcli' ||
    !deployment.status?.readyReplicas
  ) {
    throw new Error('No managed idle worker');
  }

  const runId = 'r-' + randomBytes(8).toString('hex');
  const lock = await k([
    'create',
    'configmap',
    'kcli-operation',
    `--from-literal=action=${runId}`,
    '-o',
    'jsonpath={.metadata.uid}',
  ]);

  try {
    const raw = await k(
      [
        'exec',
        'deployment/lab-worker',
        '--',
        'timeout',
        '--kill-after=5s',
        '90s',
        'env',
        `RUN_ID=${runId}`,
        'CLIENT_ID=client-1',
        'PROFILE=mixed',
        'PARTICIPANTS=1',
        'DURATION_SECONDS=30',
        'LAB_CONFIG=smoke',
        'SEED=42',
        'node',
        'dist/index.js',
        'lab',
        'worker',
      ],
      110000,
    );
    const result = JSON.parse(raw) as { runId: string; verdict: string };

    if (
      result.runId !== runId ||
      !['PASS', 'DEGRADED'].includes(result.verdict)
    ) {
      throw new Error('Unconfirmed worker result');
    }

    return result;
  } finally {
    if ((await get('configmap/kcli-operation'))?.metadata.uid === lock) {
      await k(['delete', 'configmap/kcli-operation']);
    }
  }
}

function readAddons(meta?: Metadata): Addons {
  const value = meta?.annotations?.['kcli.dev/addons'];

  return value === 'lab' || value === 'monitoring' ? value : 'none';
}

function addonDetails(name: string, addons: Addons, ready: boolean) {
  const base = `https://${host(name)}:8443`;

  return ready && addons !== 'none'
    ? {
        addons,
        grafana: `${base}/grafana/`,
        prometheus: `${base}/prometheus/`,
        caFile: caPath(),
      }
    : { addons };
}
