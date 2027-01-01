export type CommandKey =
  | 'bench report'
  | 'config show'
  | 'ping'
  | 'stream append'
  | 'stream read'
  | 'stream tail'
  | 'test'
  | 'test append'
  | 'test compare'
  | 'test read'
  | 'test subscribe'
  | 'trace'
  | 'tui';

export function printHelp(commandKey?: CommandKey): void {
  console.log(getHelpText(commandKey));
}

function getHelpText(commandKey?: CommandKey): string {
  const sharedConfigText = `Config:
  Default endpoint: kurrentdb://127.0.0.1:2113?tls=false
  Override with KDB_CONNECTION or create kcli.config.json with:
    { "connectionString": "kurrentdb://127.0.0.1:2113?tls=false" }
  For compare, also set KDB_COMPARE_CONNECTION or compareConnectionString.`;

  const helpByCommand: Partial<Record<CommandKey, string>> = {
    ping: `Usage:
  kcli ping [--json]

Checks connectivity to the configured KurrentDB endpoint.`,
    'bench report': `Usage:
  kcli bench report [output-path] [--fast]

Runs the benchmark report workflow and writes reports to the current directory by default.
Provide output-path to write reports somewhere else.
Use --fast for a scaled-down benchmark run intended for quick feedback.
Uses KDB_CONNECTION for the primary endpoint and KDB_COMPARE_CONNECTION for the comparison endpoint.`,
    trace: `Usage:
  kcli trace [--env <name> [--runtime <provider>]] [--proxy-port <port>] [--proxy-host <host>] [--upstream-port <port>] [--upstream-host <host>] [--verbose <info|debug>] [--suppress-http-paths <paths>] [--suppress-http2-frame-types <types>] [--suppress-http1-headers] [--suppress-http1-bodies] [--no-default-suppressions] [--json]

With --env use a loopback client (tls=false). Kubernetes upstream uses verified TLS and HTTP/2.
Do not combine --env with upstream overrides. --json emits one JSON object per line.`,
    'stream read': `Usage:
  kcli stream read <stream> [--from <revision>] [--limit <count>] [--json]

Reads events from a stream.

Examples:
  kcli stream read my-stream
  kcli stream read my-stream --from 10 --limit 20 --json`,
    'stream append': `Usage:
  kcli stream append <stream> --type <event-type> --data <json|@file|-> [--metadata <json|@file|->] [--expected-revision <any|no_stream|stream_exists|revision>] [--json]

Appends a single event to a stream.

Examples:
  kcli stream append my-stream --type user-created --data '{"userId":"u-1"}'
  kcli stream append my-stream --type user-created --data @event.json
  Get-Content event.json | kcli stream append my-stream --type user-created --data -`,
    'stream tail': `Usage:
  kcli stream tail <stream> [--from <revision>] [--json]

Subscribes to a stream and prints arriving events.`,
    test: `Usage:
  kcli test --env <name> [--runtime kubernetes|compose|local] [--json]
  kcli test <append|read|subscribe> [--env <name> [--runtime <provider>]] [--json]

Without a subcommand, only check connectivity. All three explicit probes write test events.`,
    'test append': `Usage:
  kcli test append [--env <name> [--runtime <provider>]] [--json]

Runs the append smoke test against the configured endpoint.`,
    'test read': `Usage:
  kcli test read [--env <name> [--runtime <provider>]] [--json]

Runs the read smoke test against the configured endpoint.`,
    'test subscribe': `Usage:
  kcli test subscribe [--env <name> [--runtime <provider>]] [--json]

Runs the subscribe smoke test against the configured endpoint.`,
    'test compare': `Usage:
  kcli test compare --stream <stream> [--env <name> [--runtime <provider>]] [--json]

Compares the configured default endpoint with the compare endpoint for one stream.`,
    tui: `Usage:
  kcli tui --stream <stream>

Launches the interactive stream tail UI.`,
    'config show': `Usage:
  kcli config show [--json]

Prints the effective endpoint configuration and where each value came from.`,
  };

  if (commandKey) {
    return `kcli\n\n${helpByCommand[commandKey]}\n\n${sharedConfigText}`;
  }

  return `kcli

Usage:
  kcli ping [--json]
  kcli bench report [output-path] [--fast]
  kcli env <setup|up|list|status|url|logs|restart|stop|down|destroy> [options]
  kcli lab <list|describe|run|status|watch|logs|report|stop|clean> [options]
  kcli trace [--env <name> [--runtime <provider>]] [--proxy-port <port>] [--proxy-host <host>] [--upstream-port <port>] [--upstream-host <host>] [--verbose <info|debug>] [--suppress-http-paths <paths>] [--suppress-http2-frame-types <types>] [--suppress-http1-headers] [--suppress-http1-bodies] [--no-default-suppressions] [--json]
  kcli stream read <stream> [--from <revision>] [--limit <count>] [--json]
  kcli stream append <stream> --type <event-type> --data <json|@file|-> [--metadata <json|@file|->] [--expected-revision <any|no_stream|stream_exists|revision>] [--json]
  kcli stream tail <stream> [--from <revision>] [--json]
  kcli test --env <name> [--runtime kubernetes|compose|local] [--json]
  kcli test append [--env <name> [--runtime <provider>]] [--json]
  kcli test read [--env <name> [--runtime <provider>]] [--json]
  kcli test subscribe [--env <name> [--runtime <provider>]] [--json]
  kcli test compare --stream <stream> [--env <name> [--runtime <provider>]] [--json]
  kcli config show [--json]
  kcli tui --stream <stream>

Examples:
  kcli ping
  kcli stream read my-stream --limit 20
  kcli stream append my-stream --type user-created --data @event.json
  kcli config show --json

${sharedConfigText}`;
}

export function resolveHelpCommand(positionals: string[]): CommandKey | undefined {
  const [group, action] = positionals;

  if (!group) {
    return undefined;
  }

  const command = [group, action].filter(Boolean).join(' ') as CommandKey;

  if (isCommandKey(command)) {
    return command;
  }

  if (isCommandKey(group)) {
    return group;
  }

  return undefined;
}

function isCommandKey(value: string): value is CommandKey {
  return new Set<string>([
    'bench report',
    'config show',
    'ping',
    'stream append',
    'stream read',
    'stream tail',
    'test',
    'test append',
    'test compare',
    'test read',
    'test subscribe',
    'trace',
    'tui',
  ]).has(value);
}
