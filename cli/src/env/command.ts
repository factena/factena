import { collect, emit, heading, jsonOutput, type Addons } from './output.js';
export type Backend = 'mongodb' | 'postgres';
const usage = `factena env setup [--apply]
factena env up <postgres|mongodb|existing-name> [--name <name>] [--runtime kubernetes|compose|local] [--monitoring|--lab] [--json]
factena env list [--runtime <runtime>] [--json]
factena env <status|url|logs|restart|stop|down|destroy> <name>

Use --runtime to select a provider explicitly. stop pauses, down retains data, destroy requires confirmation.`;

export function validName(name: string) {
  return (
    /^[a-z0-9-]{1,40}$/.test(name) &&
    !name.startsWith('-') &&
    !name.endsWith('-')
  );
}

export async function resolveEndpoint(
  name: string,
  runtime?: string,
): Promise<string> {
  if (runtime && !['kubernetes', 'compose', 'local'].includes(runtime)) {
    throw new Error('Invalid runtime');
  }

  const results = await collect(() =>
    namedEnvironment('url', name, undefined, runtime),
  );
  const result = results[0];

  if (
    results.length !== 1 ||
    result?.name !== name ||
    !result.url ||
    result.state !== 'ready'
  ) {
    throw new Error(`No verified endpoint for ${name}`);
  }

  return result.url;
}

export async function environment(args: string[]) {
  if (!args.includes('--json')) {
    return dispatch(args);
  }

  return jsonOutput(args[0], () =>
    dispatch(args.filter((arg) => arg !== '--json')),
  );
}

async function dispatch(args: string[]) {
  const [action, target] = args;

  if (!action || action === '--help' || action === '-h') {
    return emit({ usage }, usage);
  }

  if (action === 'setup') {
    if (args.length !== 1 && !(args.length === 2 && target === '--apply')) {
      throw new Error('Invalid setup arguments');
    }

    const { administer } = await import('./kubernetes.js');

    return administer(action, target === '--apply');
  }

  if (
    ![
      'list',
      'up',
      'down',
      'stop',
      'destroy',
      'restart',
      'logs',
      'status',
      'url',
    ].includes(action)
  ) {
    throw new Error(`Unsupported command. ${usage}`);
  }

  const flags: string[] = args.filter(
    (arg) => arg === '--monitoring' || arg === '--lab',
  );

  if (flags.length > 1 || (flags.length && action !== 'up')) {
    throw new Error('Invalid addon flags; use one with up');
  }

  const addons = flags.length
    ? flags[0] === '--lab'
      ? 'lab'
      : 'monitoring'
    : 'none';
  const { alias, runtime } = options(
    args.slice(action === 'list' ? 1 : 2).filter((arg) => !flags.includes(arg)),
  );

  if (flags.length && runtime && runtime !== 'kubernetes') {
    throw new Error('Addons require Kubernetes');
  }

  if (action === 'list') {
    if (alias) {
      throw new Error('Invalid list options');
    }

    return listEnvironments(runtime);
  }

  return namedEnvironment(action, target, alias, runtime, addons);
}

async function listEnvironments(runtime?: string) {
  const { composeNames, listCompose } = await import('./compose.js');

  heading();

  if (!runtime || runtime === 'local') {
    const { listLocal } = await import('./local.js');

    await listLocal();

    if (runtime) {
      return;
    }
  }

  if (runtime !== 'kubernetes') {
    try {
      await listCompose(await composeNames());
    } catch (error) {
      if (runtime) {
        throw error;
      }

      console.error(`Compose unavailable: ${String(error)}`);
    }
  }

  if (runtime !== 'compose') {
    const { administer } = await import('./kubernetes.js');

    try {
      await administer('list', false);
    } catch (error) {
      if (runtime) {
        throw error;
      }

      console.error(`Kubernetes unavailable: ${String(error)}`);
    }
  }
}

async function namedEnvironment(
  action: string,
  target: string,
  alias?: string,
  runtime?: string,
  addons: Addons = 'none',
) {
  const { composeNames, manageCompose } = await import('./compose.js');
  const backend =
    target === 'postgres' || target === 'mongodb' ? target : undefined;
  const name = alias ?? target;

  if (
    !name ||
    !validName(name) ||
    (alias !== undefined &&
      (action !== 'up' ||
        !backend ||
        (['postgres', 'mongodb'].includes(alias) && alias !== target)))
  ) {
    throw new Error('Invalid environment name or backend');
  }

  const requested = action === 'up' ? backend : undefined;

  if (!runtime || runtime === 'local') {
    const { localNames, manageLocal } = await import('./local.js');

    if (runtime === 'local') {
      return manageLocal(action, name, requested);
    }

    if ((await localNames()).includes(name)) {
      if (addons !== 'none') {
        throw new Error('Addons require Kubernetes');
      }

      const { hasKubernetesEnvironment } = await import('./kubernetes.js');
      const dockerNames = await composeNames().catch(() => [] as string[]);

      if (
        dockerNames.includes(name) ||
        (await hasKubernetesEnvironment(name))
      ) {
        throw new Error(`Ambiguous environment ${name}; specify --runtime`);
      }

      return manageLocal(action, name, requested);
    }
  }

  if (runtime === 'compose') {
    return manageCompose(action, name, requested);
  }

  if (!runtime && (await composeNames()).includes(name)) {
    if (addons !== 'none') {
      throw new Error('Addons require Kubernetes');
    }

    const { hasKubernetesEnvironment } = await import('./kubernetes.js');

    if (await hasKubernetesEnvironment(name)) {
      throw new Error(
        `Ambiguous environment ${name}; specify --runtime compose or --runtime kubernetes`,
      );
    }

    return manageCompose(action, name, requested);
  }

  const { manage } = await import('./kubernetes.js');

  return manage(action, name, requested, addons);
}

function options(args: string[]) {
  let alias: string | undefined;
  let runtime: string | undefined;

  for (let i = 0; i < args.length; i += 2) {
    const value = args[i + 1];

    if (!value) {
      throw new Error('Expected option value');
    }

    if (args[i] === '--name' && !alias) {
      alias = value;
    } else if (
      args[i] === '--runtime' &&
      !runtime &&
      ['compose', 'kubernetes', 'local'].includes(value)
    ) {
      runtime = value;
    } else {
      throw new Error(`Invalid option ${args[i]} ${value}`);
    }
  }

  return { alias, runtime };
}
