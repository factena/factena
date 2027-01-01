export type Backend = 'mongodb' | 'postgres';
const usage = `kcli env setup [--apply]
kcli env up <postgres|mongodb|existing-name> [--name <name>]
kcli env list
kcli env <status|url|logs|restart|stop|down|destroy> <name>

Kubernetes / k3d only. stop pauses, down retains data, destroy requires confirmation.`;

export function validName(name: string) {
  return (
    /^[a-z0-9-]{1,40}$/.test(name) &&
    !name.startsWith('-') &&
    !name.endsWith('-')
  );
}

export async function environment(args: string[]) {
  const [action, target] = args;

  if (!action || action === '--help' || action === '-h') {
    return console.log(usage);
  }

  if (action === 'setup' || action === 'list') {
    if (
      args.length !== 1 &&
      !(action === 'setup' && args.length === 2 && target === '--apply')
    ) {
      throw new Error(`Invalid options for ${action}`);
    }

    const { administer } = await import('./kubernetes.js');

    return administer(action, target === '--apply');
  }

  if (
    ![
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

  return namedEnvironment(args);
}

async function namedEnvironment(args: string[]) {
  const [action, target, flag, alias] = args;
  const backend =
    target === 'postgres' || target === 'mongodb' ? target : undefined;

  if (
    args.length !== 2 &&
    !(action === 'up' && backend && args.length === 4 && flag === '--name')
  ) {
    throw new Error(`Expected a single environment name. ${usage}`);
  }

  const name = alias ?? target;

  if (
    !validName(name) ||
    (alias && ['postgres', 'mongodb'].includes(alias) && alias !== target)
  ) {
    throw new Error('Invalid environment name or reserved backend name');
  }

  const { manage } = await import('./kubernetes.js');

  return manage(action, name, action === 'up' ? backend : undefined);
}
