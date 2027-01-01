import { access, readFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { loadConfig, inspectConfig } from '../config/config.js';
import type { ExpectedRevision } from '../domain/types.js';
import { createBackendClient } from '../infrastructure/backends/factory.js';
import { printOutput } from '../infrastructure/output/format.js';
import {
  runAppendTest,
  runCompareTest,
  runReadTest,
  runSubscribeTest,
} from '../application/test-cases.js';
import {
  runBenchmarkReport,
  type BenchmarkMode,
} from '../application/benchmark-report.js';
import { runTraceProxy } from '../application/trace.js';
import { runTui } from '../tui/app.js';
import { printHelp, resolveHelpCommand, type CommandKey } from './help.js';

interface ParsedArgs {
  help: boolean;
  json: boolean;
  positionals: string[];
  version: boolean;
}

function parseArgs(argv: string[]): ParsedArgs {
  const positionals: string[] = [];
  const parsed: ParsedArgs = {
    help: false,
    json: false,
    positionals,
    version: false,
  };

  for (let index = 0; index < argv.length; index += 1) {
    const value = argv[index];

    if (value === '--help' || value === '-h') {
      parsed.help = true;
      continue;
    }

    if (value === '--json') {
      parsed.json = true;
      continue;
    }

    if (value === '--version' || value === '-v') {
      parsed.version = true;
      continue;
    }

    positionals.push(value);
  }

  return parsed;
}

function parseOption(positionals: string[], optionName: string): string | undefined {
  const optionIndex = positionals.findIndex((value) => value === optionName);

  if (optionIndex === -1) {
    return undefined;
  }

  return positionals[optionIndex + 1];
}

function requireOption(positionals: string[], optionName: string): string {
  const value = parseOption(positionals, optionName);

  if (!value) {
    throw new CliError(`Missing required option ${optionName}.`, 2);
  }

  return value;
}

function parseOptionalBigInt(value: string | undefined): bigint | undefined {
  if (value === undefined) {
    return undefined;
  }

  try {
    return BigInt(value);
  } catch {
    throw new CliError(`Invalid integer value '${value}'.`, 2);
  }
}

function parseExpectedRevision(value: string | undefined): ExpectedRevision | undefined {
  if (!value) {
    return undefined;
  }

  if (value === 'any' || value === 'no_stream' || value === 'stream_exists') {
    return value;
  }

  return parseOptionalBigInt(value);
}

function parseLimit(value: string | undefined): number {
  const raw = value ?? '100';
  const parsed = Number(raw);

  if (!Number.isInteger(parsed) || parsed <= 0) {
    throw new CliError(`Invalid --limit value '${raw}'. Expected a positive integer.`, 2);
  }

  return parsed;
}

function parseBenchmarkMode(positionals: string[]): BenchmarkMode {
  return positionals.includes('--fast') ? 'fast' : 'default';
}

function parseBenchmarkOutputPath(positionals: string[]): string | undefined {
  return positionals.find((value) => !value.startsWith('-'));
}

function validateOptions(
  positionals: string[],
  commandKey: CommandKey,
  optionNamesWithValues: string[],
  flagNames: string[] = [],
): void {
  const allowedFlags = new Set(flagNames);
  const allowedOptions = new Set(optionNamesWithValues);

  for (let index = 0; index < positionals.length; index += 1) {
    const value = positionals[index];

    if (!value.startsWith('-')) {
      continue;
    }

    if (allowedFlags.has(value)) {
      continue;
    }

    if (allowedOptions.has(value)) {
      const next = positionals[index + 1];

      if (!next || next.startsWith('-')) {
        throw new CliError(
          `Option ${value} requires a value for '${commandKey}'.`,
          2,
        );
      }

      index += 1;
      continue;
    }

    throw new CliError(`Unknown option '${value}' for '${commandKey}'.`, 2);
  }
}

async function parseJsonInput(
  value: string,
  readStdin: () => Promise<string>,
): Promise<unknown> {
  let content = value;

  if (value === '-') {
    content = await readStdin();
  } else if (value.startsWith('@')) {
    // oxlint-disable-next-line security/detect-non-literal-fs-filename -- The local caller explicitly supplies the file through @file.
    content = await readFile(value.slice(1), 'utf8');
  }

  try {
    return JSON.parse(content);
  } catch (error) {
    throw new CliError(
      `Invalid JSON input for '${value}': ${error instanceof Error ? error.message : String(error)}`,
      2,
    );
  }
}

export class CliError extends Error {
  constructor(
    message: string,
    public readonly exitCode = 1,
  ) {
    super(message);
  }
}

async function readCliVersion(): Promise<string> {
  for (const candidate of getPackageJsonCandidates()) {
    try {
      await access(candidate);
      // oxlint-disable-next-line security/detect-non-literal-fs-filename -- Candidates are fixed package.json paths relative to this CLI module.
      const content = await readFile(candidate, 'utf8');
      const parsed = JSON.parse(content) as { version?: string };

      if (parsed.version) {
        return parsed.version;
      }
    } catch {
      continue;
    }
  }

  throw new CliError('Unable to determine CLI version.', 1);
}

function getPackageJsonCandidates(): string[] {
  const cwdCandidate = resolve(process.cwd(), 'package.json');
  const argvPath = process.argv[1];

  if (!argvPath) {
    return [cwdCandidate];
  }

  const scriptDir = dirname(resolve(argvPath));

  return [
    resolve(scriptDir, '..', 'package.json'),
    resolve(scriptDir, 'package.json'),
    cwdCandidate,
  ];
}

export async function runProgram(argv: string[]): Promise<void> {
  if (argv[0] === 'env') {
    const { environment } = await import('../env/command.js');

    return environment(argv.slice(1));
  }

  if (argv[0] === 'lab') {
    try {
      const { lab } = await import('../lab/command.js');

      await lab(argv.slice(1));
    } catch (error) {
      if(argv.includes('--env') && argv.includes('--json')){
        const {redact}=await import('../env/process.js');

        printOutput({error:redact(error instanceof Error?error.message:'Lab failed')},true);
        process.exitCode=4;

        return;
      }

      throw new CliError(error instanceof Error ? error.message : String(error), 4);
    }

    return;
  }

  try {
    await runClientProgram(argv);
  } catch (error) {
    if (!argv.includes('--env') || !argv.includes('--json')) {
      throw error;
    }

    const { redact } = await import('../env/process.js');

    printOutput({ error: redact(error instanceof Error ? error.message : 'Environment command failed.') }, true);
    process.exitCode = error instanceof CliError ? error.exitCode : 1;
  }
}

async function runClientProgram(argv: string[]): Promise<void> {
  const parsed = parseArgs(argv);
  const [group, action, target] = parsed.positionals;
  const helpCommand = resolveHelpCommand(parsed.positionals);

  if (parsed.version) {
    console.log(await readCliVersion());

    return;
  }

  if (parsed.help) {
    printHelp(helpCommand);

    return;
  }

  if (group === 'help') {
    printHelp(resolveHelpCommand(parsed.positionals.slice(1)));

    return;
  }

  if (!group) {
    printHelp();

    return;
  }

  if (group.startsWith('-')) {
    throw new CliError(`Unknown option '${group}'. Use factena --help.`, 2);
  }

  if (group === 'test' && action !== 'compare') {
    return runSmokeTest(parsed);
  }

  if (group === 'trace') {
    return runTraceCommand(parsed);
  }

  const config = await loadConfig();

  if (group === 'ping') {
    validateOptions(parsed.positionals.slice(1), 'ping', [], ['--json']);
    const backend = await createBackendClient(config, config.defaultBackend);

    try {
      printOutput(await backend.ping(), parsed.json);

      return;
    } finally {
      await backend.dispose();
    }
  }

  if (group === 'bench' && action === 'report') {
    validateOptions(parsed.positionals.slice(2), 'bench report', [], ['--fast']);
    await runBenchmarkReport(
      parseBenchmarkOutputPath(parsed.positionals.slice(2)),
      parseBenchmarkMode(parsed.positionals),
    );

    return;
  }

  if (group === 'stream' && target && (await runStreamCommand(parsed, config, target))) {
    return;
  }

  if (group === 'test') {
    return runCompareCommand(parsed, config);
  }

  if (group === 'config' && action === 'show') {
    validateOptions(parsed.positionals.slice(2), 'config show', [], ['--json']);
    printOutput(await inspectConfig(), parsed.json);

    return;
  }

  if (group === 'tui') {
    validateOptions(parsed.positionals.slice(1), 'tui', ['--stream']);
    const stream = requireOption(parsed.positionals, '--stream');
    const backend = await createBackendClient(config, config.defaultBackend);

    await runTui(backend, stream);

    return;
  }

  throw new CliError(`Unsupported command: ${parsed.positionals.join(' ')}. Use factena --help.`, 2);
}

async function runStreamCommand(
  parsed: ParsedArgs,
  config: Awaited<ReturnType<typeof loadConfig>>,
  target: string,
): Promise<boolean> {
  const action = parsed.positionals[1];
  let stdinCache: string | undefined;

  const readStdinOnce = async (): Promise<string> => {
    if (stdinCache !== undefined) {
      return stdinCache;
    }

    const chunks: Buffer[] = [];

    for await (const chunk of process.stdin) {
      if (Buffer.isBuffer(chunk)) {
        chunks.push(chunk);
        continue;
      }

      chunks.push(Buffer.from(String(chunk)));
    }

    stdinCache = Buffer.concat(chunks).toString('utf8').trim();

    return stdinCache;
  };

  if (action === 'read') {
    validateOptions(
      parsed.positionals.slice(3),
      'stream read',
      ['--from', '--limit'],
      ['--json'],
    );
    const backend = await createBackendClient(config, config.defaultBackend);

    try {
      const events = await backend.readStream(target, {
        fromRevision: parseOptionalBigInt(parseOption(parsed.positionals, '--from')),
        limit: parseLimit(parseOption(parsed.positionals, '--limit')),
      });

      printOutput(events, parsed.json);

      return true;
    } finally {
      await backend.dispose();
    }
  }

  if (action === 'append') {
    validateOptions(
      parsed.positionals.slice(3),
      'stream append',
      ['--data', '--expected-revision', '--metadata', '--type'],
      ['--json'],
    );
    const backend = await createBackendClient(config, config.defaultBackend);

    try {
      const metadataValue = parseOption(parsed.positionals, '--metadata');
      const result = await backend.appendToStream(
        target,
        [
          {
            eventType: requireOption(parsed.positionals, '--type'),
            data: await parseJsonInput(
              requireOption(parsed.positionals, '--data'),
              readStdinOnce,
            ),
            metadata: metadataValue
              ? await parseJsonInput(metadataValue, readStdinOnce)
              : undefined,
          },
        ],
        parseExpectedRevision(parseOption(parsed.positionals, '--expected-revision')),
      );

      printOutput(result, parsed.json);

      return true;
    } finally {
      await backend.dispose();
    }
  }

  if (action === 'tail') {
    validateOptions(
      parsed.positionals.slice(3),
      'stream tail',
      ['--from'],
      ['--json'],
    );
    const backend = await createBackendClient(config, config.defaultBackend);

    try {
      for await (const event of backend.subscribeToStream(
        target,
        parseOptionalBigInt(parseOption(parsed.positionals, '--from')),
      )) {
        printOutput(event, parsed.json);
      }

      return true;
    } finally {
      await backend.dispose();
    }
  }

  return false;
}

async function runTraceCommand(parsed: ParsedArgs): Promise<void> {
  validateOptions(
    parsed.positionals.slice(1),
    'trace',
    [
      '--env',
      '--runtime',
      '--proxy-host',
      '--proxy-port',
      '--suppress-http-paths',
      '--suppress-http2-frame-types',
      '--upstream-host',
      '--upstream-port',
      '--verbose',
    ],
    [
      '--no-default-suppressions',
      '--suppress-http1-bodies',
      '--suppress-http1-headers',
    ],
  );
  const proxyHost = parseOption(parsed.positionals, '--proxy-host') ?? process.env.TRACE_PROXY_HOST;

  if (parsed.positionals.includes('--env')) {
    if (parsed.positionals.includes('--upstream-host') || parsed.positionals.includes('--upstream-port')) {
      throw new CliError('Cannot combine --env with explicit upstream options.', 2);
    }

    if (proxyHost !== undefined && !['127.0.0.1', '::1'].includes(proxyHost)) {
      throw new CliError('Environment trace requires a loopback proxy host.', 2);
    }
  }

  await runTraceProxy({
    json: parsed.json,
    endpoint: await environmentEndpoint(parsed.positionals),
    proxyHost,
    proxyPort: parseOption(parsed.positionals, '--proxy-port'),
    upstreamHost: parseOption(parsed.positionals, '--upstream-host'),
    upstreamPort: parseOption(parsed.positionals, '--upstream-port'),
    verbosity: parseOption(parsed.positionals, '--verbose'),
    suppressHttpPaths: parseOption(
      parsed.positionals,
      '--suppress-http-paths',
    ),
    suppressHttp2FrameTypes: parseOption(
      parsed.positionals,
      '--suppress-http2-frame-types',
    ),
    suppressHttp1Headers: parsed.positionals.includes(
      '--suppress-http1-headers',
    ),
    suppressHttp1Bodies: parsed.positionals.includes(
      '--suppress-http1-bodies',
    ),
    useDefaultSuppressions: parsed.positionals.includes(
      '--no-default-suppressions',
    )
      ? false
      : undefined,
  });
}

async function environmentEndpoint(args: string[]): Promise<string | undefined> {
  for (const option of ['--env', '--runtime']) {
    if (args.indexOf(option) !== args.lastIndexOf(option)) {
      throw new CliError(`Duplicate ${option}.`, 2);
    }
  }

  const name = parseOption(args, '--env');
  const runtime = parseOption(args, '--runtime');

  if (!name) {
    if (runtime) {
      throw new CliError('--runtime requires --env.', 2);
    }

    return undefined;
  }

  const endpoint = await import('../env/command.js').then(m => m.resolveEndpoint(name, runtime));

  if (!endpoint) {
    throw new CliError('Environment has no endpoint.');
  }

  return endpoint;
}

async function runSmokeTest({ positionals, json }: ParsedArgs): Promise<void> {
  const action = positionals[1]?.startsWith('-') ? undefined : positionals[1];

  if (action && !['append', 'read', 'subscribe'].includes(action)) {
    throw new CliError('Unknown test command. Use factena test --help.', 2);
  }

  const args = positionals.slice(action ? 2 : 1);

  validateOptions(args, 'test', ['--env', '--runtime']);

  if (args.some((arg, index) => index % 2 === 0 && !arg.startsWith('--'))) {
    throw new CliError('Unexpected test argument.', 2);
  }

  const endpoint = await environmentEndpoint(args);

  if (!action && !endpoint) {
    throw new CliError('Bare test requires --env.', 2);
  }

  const config: Awaited<ReturnType<typeof loadConfig>> = endpoint ? {
    defaultBackend: 'adapter',
    backends: { adapter: { kind: 'kurrent', connectionString: endpoint } },
  } : await loadConfig();

  try {
    const backend = await createBackendClient(config, config.defaultBackend);

    try {
      if (!action) {
        const { ok, latencyMs } = await backend.ping();

        if (!ok) {
          throw new Error('Ping failed');
        }

        printOutput({ ok, latencyMs }, json);
      } else {
        const probe = action === 'read' ? runReadTest : action === 'append' ? runAppendTest : runSubscribeTest;

        printOutput(await probe(backend), json);
      }
    } finally {
      await backend.dispose();
    }
  } catch (error) {
    if (!endpoint) {
      throw error;
    }

    throw new CliError(`Environment ${action ?? 'ping'} test failed.`);
  }
}

async function runCompareCommand(
  parsed: ParsedArgs,
  config: Awaited<ReturnType<typeof loadConfig>>,
): Promise<void> {
  const args = parsed.positionals.slice(2);

  validateOptions(args, 'test compare', ['--stream','--env','--runtime'], ['--json']);
  const endpoint = await environmentEndpoint(args);

  if (endpoint) {
    config.backends.adapter = { kind: 'kurrent', connectionString: endpoint };
  }

  const stream = requireOption(parsed.positionals, '--stream');
  const reference = await createBackendClient(config, 'reference');
  const adapter = await createBackendClient(config, 'adapter');

  try {
    printOutput(await runCompareTest(reference, adapter, stream), parsed.json);
  } finally {
    await reference.dispose();
    await adapter.dispose();
  }
}
