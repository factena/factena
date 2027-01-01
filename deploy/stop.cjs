// Preserve npm run stop -- dev for the separate legacy Nest workflow.
const { spawnSync } = require('node:child_process');
const json = process.argv.includes('--json');
const args = process.argv.slice(2).filter((arg) => arg !== '--json');
if (!json && args.length === 1 && args[0] === 'dev') {
  process.argv.splice(2, 0, 'stop');
  require('./run.cjs');
} else if (
  args.length <= 1 &&
  ['postgres', 'mongodb'].includes(args[0] ?? 'postgres')
) {
  const result = spawnSync(
    process.execPath,
    [
      process.env.npm_execpath,
      '--prefix',
      'cli',
      'run',
      '--silent',
      'dev',
      '--',
      'env',
      'down',
      args[0] ?? 'postgres',
      ...(json ? ['--json'] : []),
    ],
    { stdio: 'inherit' },
  );
  process.exitCode = result.status ?? 1;
} else {
  console.error('Expected npm run stop [-- dev|postgres|mongodb]');
  process.exitCode = 1;
}
