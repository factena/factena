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
  Override with KDB_CONNECTION or create factena.config.json with:
    { "connectionString": "kurrentdb://127.0.0.1:2113?tls=false" }
  For compare, also set KDB_COMPARE_CONNECTION or compareConnectionString.`;

  const helpByCommand: Partial<Record<CommandKey, string>> = {
    ping: `Usage:
  factena ping [--json]

Checks connectivity to the configured Factena or KurrentDB endpoint.`,
    'bench report': `Usage:
  factena bench report [output-path] [--fast]

Runs the benchmark report workflow and writes reports to the current directory by default.
Provide output-path to write reports somewhere else.
Use --fast for a scaled-down benchmark run intended for quick feedback.
Uses KDB_CONNECTION for the primary endpoint and KDB_COMPARE_CONNECTION for the comparison endpoint.`,
    trace: `Usage:
  factena trace [--env <name> [--runtime <provider>]] [--proxy-port <port>] [--proxy-host <host>] [--upstream-port <port>] [--upstream-host <host>] [--verbose <info|debug>] [--suppress-http-paths <paths>] [--suppress-http2-frame-types <types>] [--suppress-http1-headers] [--suppress-http1-bodies] [--no-default-suppressions] [--json]

With --env use a loopback client (tls=false). Kubernetes upstream uses verified TLS and HTTP/2.
Do not combine --env with upstream overrides. --json emits one JSON object per line.`,
    'stream read': `Usage:
  factena stream read <stream> [--from <revision>] [--limit <count>] [--json]

Reads events from a stream.

Examples:
  factena stream read my-stream
  factena stream read my-stream --from 10 --limit 20 --json`,
    'stream append': `Usage:
  factena stream append <stream> --type <event-type> --data <json|@file|-> [--metadata <json|@file|->] [--expected-revision <any|no_stream|stream_exists|revision>] [--json]

Appends a single event to a stream.

Examples:
  factena stream append my-stream --type user-created --data '{"userId":"u-1"}'
  factena stream append my-stream --type user-created --data @event.json
  Get-Content event.json | factena stream append my-stream --type user-created --data -`,
    'stream tail': `Usage:
  factena stream tail <stream> [--from <revision>] [--json]

Subscribes to a stream and prints arriving events.`,
    test: `Usage:
  factena test --env <name> [--runtime kubernetes|compose|local] [--json]
  factena test <append|read|subscribe> [--env <name> [--runtime <provider>]] [--json]

Without a subcommand, only check connectivity. All three explicit probes write test events.`,
    'test append': `Usage:
  factena test append [--env <name> [--runtime <provider>]] [--json]

Runs the append smoke test against the configured endpoint.`,
    'test read': `Usage:
  factena test read [--env <name> [--runtime <provider>]] [--json]

Runs the read smoke test against the configured endpoint.`,
    'test subscribe': `Usage:
  factena test subscribe [--env <name> [--runtime <provider>]] [--json]

Runs the subscribe smoke test against the configured endpoint.`,
    'test compare': `Usage:
  factena test compare --stream <stream> [--env <name> [--runtime <provider>]] [--json]

Compares the configured default endpoint with the compare endpoint for one stream.`,
    tui: `Usage:
  factena tui --stream <stream>

Launches the interactive stream tail UI.`,
    'config show': `Usage:
  factena config show [--json]

Prints the effective endpoint configuration and where each value came from.`,
  };

  if (commandKey) {
    return `factena\n\n${helpByCommand[commandKey]}\n\n${sharedConfigText}`;
  }

  return `factena

Usage:
  factena ping [--json]
  factena bench report [output-path] [--fast]
  factena env <setup|up|list|status|url|logs|restart|stop|down|destroy> [options]
  factena lab <list|describe|run|status|watch|logs|report|stop|clean> [options]
  factena trace [--env <name> [--runtime <provider>]] [--proxy-port <port>] [--proxy-host <host>] [--upstream-port <port>] [--upstream-host <host>] [--verbose <info|debug>] [--suppress-http-paths <paths>] [--suppress-http2-frame-types <types>] [--suppress-http1-headers] [--suppress-http1-bodies] [--no-default-suppressions] [--json]
  factena stream read <stream> [--from <revision>] [--limit <count>] [--json]
  factena stream append <stream> --type <event-type> --data <json|@file|-> [--metadata <json|@file|->] [--expected-revision <any|no_stream|stream_exists|revision>] [--json]
  factena stream tail <stream> [--from <revision>] [--json]
  factena test --env <name> [--runtime kubernetes|compose|local] [--json]
  factena test append [--env <name> [--runtime <provider>]] [--json]
  factena test read [--env <name> [--runtime <provider>]] [--json]
  factena test subscribe [--env <name> [--runtime <provider>]] [--json]
  factena test compare --stream <stream> [--env <name> [--runtime <provider>]] [--json]
  factena config show [--json]
  factena tui --stream <stream>

Examples:
  factena ping
  factena stream read my-stream --limit 20
  factena stream append my-stream --type user-created --data @event.json
  factena config show --json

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
